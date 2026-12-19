# Databricks notebook source
# MAGIC %md
# MAGIC # 01 合成データ生成（Week 1）
# MAGIC
# MAGIC - 外部からはダウンロードしない。Spark の関数（`range`、`xxhash64`）でノートブックの中で生成する
# MAGIC - 乱数は `hash_uniform`（`_config`）で取引IDから決定的に作る。何度実行しても同じデータになる
# MAGIC - 処理範囲（`run_date` と `n_days`）の各日を「到着バッチ」として書き出す。遅延到着と訂正は後日のバッチに入る
# MAGIC - すでにあるバッチのフォルダは書き直さない（Auto Loader が同じデータを二重に取り込まないようにするため）
# MAGIC - 元データには正解ラベル（どれが異常か）を入れない。ラベルは `silver.injected_anomalies` に分けて保存する
# MAGIC
# MAGIC | 出力 | 置き場所 |
# MAGIC |---|---|
# MAGIC | POS売上明細 | `{LANDING_PATH}/pos/batch_date=YYYY-MM-DD/`（Parquet） |
# MAGIC | 決済ベンダー明細 | `{LANDING_PATH}/vendor/batch_date=YYYY-MM-DD/` |
# MAGIC | 会計売上台帳 | `{LANDING_PATH}/ledger/batch_date=YYYY-MM-DD/` |
# MAGIC | 店舗マスタ、決済手段マスタ | `silver.store_master`、`silver.payment_method_master` |
# MAGIC | 正解ラベル（検証用） | `silver.injected_anomalies` |
# MAGIC
# MAGIC `batch_date` はデータが届いた日。業務日 `biz_date` とは、遅延到着と訂正のときだけ違う

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. パラメータ（ウィジェット）
# MAGIC このセルを先に実行し、Parameters パネルで `run_date`・`n_days`・`scale` を設定してから残りを実行する

# COMMAND ----------

from datetime import date, timedelta

dbutils.widgets.text("run_date", (date.today() - timedelta(days=1)).isoformat(), "対象日 (YYYY-MM-DD)")
dbutils.widgets.text("n_days", "1", "日数（run_date から遡る）")
dbutils.widgets.dropdown("scale", "small", ["small", "full"], "データ規模")

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. マスタ（店舗 300、決済手段 8）
# MAGIC 手数料率と精算日数は架空の値

# COMMAND ----------

REGIONS = ["北海道", "東北", "関東", "中部", "近畿", "中国", "四国", "九州"]

store_master = (
    spark.range(1, N_STORES + 1)
    .select(F.col("id").cast("int").alias("store_id"))
    .withColumn("store_name", F.format_string("店舗%03d", F.col("store_id")))
    .withColumn("region", F.element_at(F.array(*[F.lit(r) for r in REGIONS]),
                                       (hash_uniform(F.col("store_id"), 200) * len(REGIONS) + 1).cast("int")))
    .withColumn("open_date", F.date_sub(F.lit(START_DATE),
                                        (hash_uniform(F.col("store_id"), 201) * 3650).cast("int")))
)
store_master.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(tbl(SCHEMA_SILVER, "store_master"))

PAYMENT_METHODS = [
    # (payment_method_id, code, name, vendor_id, vendor_name, fee_rate, settle_lag_days)
    (1, "credit",    "クレジットカード", "V01", "カード決済代行A",   0.0325, 15),
    (2, "debit",     "デビットカード",   "V02", "カード決済代行B",   0.0250, 3),
    (3, "qr_pay",    "QRコード決済",     "V03", "QR決済事業者C",     0.0198, 7),
    (4, "ic_card",   "交通系IC",         "V04", "IC決済事業者D",     0.0300, 10),
    (5, "cash",      "現金",             "V00", "銀行入金",          0.0,    1),
    (6, "gift_card", "ギフトカード",     "V05", "ギフト発行会社E",   0.0150, 30),
    (7, "e_money",   "電子マネー",       "V06", "電子マネー事業者F", 0.0275, 10),
    (8, "bnpl",      "後払い",           "V07", "後払い事業者G",     0.0400, 20),
]
payment_method_master = spark.createDataFrame(
    PAYMENT_METHODS,
    "payment_method_id INT, payment_method_code STRING, name STRING, vendor_id STRING, "
    "vendor_name STRING, fee_rate DOUBLE, settle_lag_days INT",
)
payment_method_master.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    tbl(SCHEMA_SILVER, "payment_method_master"))

# ベンダー側の差異を入れる店舗（ちょうど ANOMALY_STORE_COUNT 店舗。ハッシュ順なので毎回同じ）
anomaly_stores = [
    r.store_id for r in
    store_master.orderBy(F.xxhash64(F.col("store_id"), F.lit(SEED + 100)))
    .limit(ANOMALY_STORE_COUNT).select("store_id").collect()
]
print(f"差異を入れる店舗：{len(anomaly_stores)}店舗")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. 取引の元データ（正しい金額と、注入する異常の印）
# MAGIC
# MAGIC 業務日 d の取引は、ID が `[d の通し番号 × ROWS_PER_DAY, (d+1) × ROWS_PER_DAY)` の範囲。
# MAGIC どの到着バッチから計算しても、同じ取引は同じ値になる。
# MAGIC 訂正は業務日の3日後に届くので、処理範囲の3日前の業務日から生成する。
# MAGIC
# MAGIC | パターン | 対象 | 実装 | Gold での見え方 |
# MAGIC |---|---|---|---|
# MAGIC | 金額の改変 | 差異店舗 | ベンダーの金額を1〜10%ずらす | AMOUNT_DIFF のまま残る |
# MAGIC | 桁誤り | 差異店舗 | ベンダーの金額を10倍にする | AMOUNT_DIFF。金額が大きいと10万円超 |
# MAGIC | ベンダー明細の欠落 | 差異店舗 | ベンダー側から除く | MISSING_VENDOR のまま残る |
# MAGIC | 重複送信 | 全店舗 | 同じバッチに同じ行を2回入れる | Silver で除く。Bronze を見て DUPLICATE |
# MAGIC | 遅延到着 | 全店舗 | 翌日のバッチに入れる | 当日は MISSING_POS、翌日の再実行で MATCH |
# MAGIC | 訂正データ | 全店舗 | 最初は1個多く打った金額、3日後に `is_correction=true` で正しい金額 | 訂正前は AMOUNT_DIFF、MERGE 後に MATCH |

# COMMAND ----------

gen_start = max(RUN_START - timedelta(days=CORRECTION_DELAY_DAYS), START_DATE)
first_id = (gen_start - START_DATE).days * ROWS_PER_DAY
last_id = ((RUN_END - START_DATE).days + 1) * ROWS_PER_DAY

r = INJECTION_RATES
store_ratio = ANOMALY_STORE_COUNT / N_STORES
# POS 側（全店舗）：rp の帯で決める。重ならない
b_dup = r["duplicate"]
b_late = b_dup + r["late_arrival"]
b_corr = b_late + r["correction"]
# ベンダー側（差異店舗だけ）：rv の帯で決める。全体の率になるよう店舗の割合で割る
b_miss = r["vendor_missing"] / store_ratio
b_tamp = b_miss + r["amount_tamper"] / store_ratio
b_digit = b_tamp + r["digit_error"] / store_ratio

def uid(salt):
    return hash_uniform(F.col("id"), salt)

txns = (
    spark.range(first_id, last_id)
    .withColumn("biz_date", F.date_add(F.lit(START_DATE), F.floor(F.col("id") / ROWS_PER_DAY).cast("int")))
    .withColumn("txn_id", F.concat(F.lit("T"), F.lpad(F.col("id").cast("string"), 10, "0")))
    .withColumn("store_id", (uid(1) * N_STORES + 1).cast("int"))
    .withColumn("payment_method_id", (uid(3) * N_PAYMENT_METHODS + 1).cast("int"))
    .withColumn("txn_ts", F.timestamp_seconds(  # 8時〜22時
        F.unix_timestamp(F.col("biz_date").cast("timestamp")) + (F.lit(8 * 3600) + uid(6) * 14 * 3600).cast("long")))
    .withColumn("quantity", (uid(4) * 5 + 1).cast("int"))
    .withColumn("unit_price", (uid(5) * 4800 + 200).cast("int"))
    .withColumn("amount", F.col("quantity") * F.col("unit_price"))  # 正しい金額
    .withColumn("rp", uid(0))
    .withColumn("rv", uid(20))
    .withColumn("is_duplicate", F.col("rp") < b_dup)
    .withColumn("is_late", (F.col("rp") >= b_dup) & (F.col("rp") < b_late))
    .withColumn("is_correction", (F.col("rp") >= b_late) & (F.col("rp") < b_corr))
    .withColumn("in_anomaly_store", F.col("store_id").isin(anomaly_stores))
    .withColumn("is_vendor_missing", F.col("in_anomaly_store") & (F.col("rv") < b_miss))
    .withColumn("is_amount_tamper", F.col("in_anomaly_store") & (F.col("rv") >= b_miss) & (F.col("rv") < b_tamp))
    .withColumn("is_digit_error", F.col("in_anomaly_store") & (F.col("rv") >= b_tamp) & (F.col("rv") < b_digit))
    # POS の最初の値：訂正の対象は1個多く打ってしまった値
    .withColumn("pos_quantity", F.when(F.col("is_correction"), F.col("quantity") + 1).otherwise(F.col("quantity")))
    .withColumn("pos_amount", F.col("pos_quantity") * F.col("unit_price"))
    # ベンダーの金額
    .withColumn("vendor_amount",
                F.when(F.col("is_amount_tamper"), (F.col("amount") * (1.01 + uid(21) * 0.09)).cast("int"))
                 .when(F.col("is_digit_error"), F.col("amount") * 10)
                 .otherwise(F.col("amount")))
    # 到着バッチ
    .withColumn("pos_batch_date", F.when(F.col("is_late"), F.date_add(F.col("biz_date"), LATE_DAYS))
                                   .otherwise(F.col("biz_date")))
    .withColumn("correction_batch_date", F.date_add(F.col("biz_date"), CORRECTION_DELAY_DAYS))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. 書き出し用のデータ（POS、ベンダー、台帳）
# MAGIC 元データの列だけにする。異常の印（is_amount_tamper など）は入れない

# COMMAND ----------

POS_KEY_COLS = ["txn_id", "store_id", "payment_method_id", "txn_ts", "biz_date"]

def pos_rows(df, quantity_col, is_correction, batch_col):
    return df.select(
        *POS_KEY_COLS,
        F.col(quantity_col).alias("quantity"),
        "unit_price",
        (F.col(quantity_col) * F.col("unit_price")).alias("amount"),
        F.lit(is_correction).alias("is_correction"),
        F.col(batch_col).alias("batch_date"),
    )

pos_out = (
    pos_rows(txns, "pos_quantity", False, "pos_batch_date")                                 # 通常（遅延分は翌日）
    .unionByName(pos_rows(txns.filter("is_duplicate"), "pos_quantity", False, "pos_batch_date"))  # 重複送信
    .unionByName(pos_rows(txns.filter("is_correction"), "quantity", True, "correction_batch_date"))  # 訂正
)

vendor_out = (
    txns.filter(~F.col("is_vendor_missing"))
    .join(F.broadcast(spark.table(tbl(SCHEMA_SILVER, "payment_method_master"))
                      .select("payment_method_id", "vendor_id", "fee_rate", "settle_lag_days")),
          "payment_method_id")
    .select(
        F.concat(F.lit("S"), F.lpad(F.col("id").cast("string"), 10, "0")).alias("settlement_id"),
        "txn_id", "vendor_id", "store_id", "payment_method_id", "biz_date",
        F.date_add(F.col("biz_date"), F.col("settle_lag_days")).alias("settled_date"),
        F.col("vendor_amount").alias("gross_amount"),
        F.round(F.col("vendor_amount") * F.col("fee_rate")).cast("int").alias("fee_amount"),
        F.col("biz_date").alias("batch_date"),
    )
    .withColumn("net_amount", F.col("gross_amount") - F.col("fee_amount"))
)

# 台帳：店舗日報からの計上なので、正しい金額・全取引・重複なしの合計（翌朝に計上されたものとして当日のバッチに入れる）
ledger_out = (
    txns.groupBy("store_id", "biz_date")
    .agg(F.sum("amount").cast("long").alias("booked_amount"))
    .withColumn("booked_at", F.col("biz_date").cast("timestamp") + F.expr("INTERVAL 33 HOURS"))  # 翌日9時
    .withColumn("batch_date", F.col("biz_date"))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Volume への書き出し（まだないバッチだけ）
# MAGIC 作り直したいときは、対象の `batch_date=...` フォルダを手で消してから実行する
# MAGIC （Bronze に取り込み済みなら、Bronze とチェックポイントも作り直しが必要）

# COMMAND ----------

def existing_batches(source: str) -> set:
    try:
        return {f.name.rstrip("/").split("=", 1)[1]
                for f in dbutils.fs.ls(f"{LANDING_PATH}/{source}") if f.name.startswith("batch_date=")}
    except Exception:  # フォルダがまだない
        return set()

for source, df in [("pos", pos_out), ("vendor", vendor_out), ("ledger", ledger_out)]:
    existing = existing_batches(source)
    targets = [d for d in RUN_DATES if d.isoformat() not in existing]
    skipped = [d.isoformat() for d in RUN_DATES if d.isoformat() in existing]
    if skipped:
        print(f"{source}: 既にあるので書かない {skipped}")
    if not targets:
        continue
    (df.filter(F.col("batch_date").isin(targets))
       .write.mode("append").partitionBy("batch_date").parquet(f"{LANDING_PATH}/{source}"))
    print(f"{source}: {len(targets)}日分を書き出した（{targets[0]}〜{targets[-1]}）")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. 正解ラベル → `silver.injected_anomalies`
# MAGIC 05 で検知率を確かめるために使う。パイプライン（02〜04）からは読まない。
# MAGIC `expected_status` は、遅延・訂正が届いて再実行した後に Gold で出るべき分類。
# MAGIC 1つの取引に POS 側とベンダー側の異常が重なることがある（例：遅延到着かつベンダー欠落）。
# MAGIC そのときは行が2つでき、Gold ではベンダー側の分類が残る

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {tbl(SCHEMA_SILVER, 'injected_anomalies')} (
  anomaly_type STRING COMMENT 'AMOUNT_TAMPER / DIGIT_ERROR / VENDOR_MISSING / DUPLICATE / LATE_ARRIVAL / CORRECTION',
  txn_id STRING,
  store_id INT,
  payment_method_id INT,
  biz_date DATE COMMENT '業務日',
  batch_date DATE COMMENT 'この異常が現れる到着バッチ',
  true_amount INT COMMENT '正しい金額',
  pos_amount INT COMMENT 'POS で最初に届いた金額',
  vendor_amount INT COMMENT 'ベンダーの金額（欠落なら NULL）',
  expected_status STRING COMMENT '再実行後に Gold で出るべき分類',
  expected_is_anomaly BOOLEAN COMMENT '差異の絶対値が10万円超になるべきか'
) COMMENT '合成データに注入した異常の正解ラベル（検証用）'
""")

LABEL_TYPES = [
    # (anomaly_type, 印の列, 現れるバッチの列, 再実行後の分類)
    ("AMOUNT_TAMPER",  "is_amount_tamper",  "biz_date",              "AMOUNT_DIFF"),
    ("DIGIT_ERROR",    "is_digit_error",    "biz_date",              "AMOUNT_DIFF"),
    ("VENDOR_MISSING", "is_vendor_missing", "biz_date",              "MISSING_VENDOR"),
    ("DUPLICATE",      "is_duplicate",      "pos_batch_date",        "DUPLICATE"),
    ("LATE_ARRIVAL",   "is_late",           "pos_batch_date",        "MATCH"),
    ("CORRECTION",     "is_correction",     "correction_batch_date", "MATCH"),
]
labels = None
for anomaly_type, flag_col, batch_col, status in LABEL_TYPES:
    part = txns.filter(F.col(flag_col)).select(
        F.lit(anomaly_type).alias("anomaly_type"),
        "txn_id", "store_id", "payment_method_id", "biz_date",
        F.col(batch_col).alias("batch_date"),
        F.col("amount").alias("true_amount"),
        "pos_amount",
        F.when(~F.col("is_vendor_missing"), F.col("vendor_amount")).alias("vendor_amount"),
        F.lit(status).alias("expected_status"),
        (F.abs(F.col("vendor_amount") - F.col("amount")) > ANOMALY_THRESHOLD_YEN
         if status == "AMOUNT_DIFF" else F.lit(False)).alias("expected_is_anomaly"),
    )
    labels = part if labels is None else labels.unionByName(part)

# 業務日が処理範囲に入るものは、到着がまだ先（遅延・訂正）でも入れておく。
# 入れないと、04 で「到着待ちの差異」がラベルのない差異（誤検知）に見える
(labels.filter(F.col("biz_date").between(F.lit(RUN_START), F.lit(RUN_END)) | F.col("batch_date").isin(RUN_DATES))
 .createOrReplaceTempView("new_labels"))
spark.sql(f"""
MERGE INTO {tbl(SCHEMA_SILVER, 'injected_anomalies')} t
USING new_labels s
ON t.anomaly_type = s.anomaly_type AND t.txn_id = s.txn_id
WHEN NOT MATCHED THEN INSERT *
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. 確認（件数、注入率）
# MAGIC 期待値（small、1日あたり約11,111件）：重複 約3件/日、遅延 約111件/日、訂正 約6件/日。
# MAGIC 差異店舗のベンダー異常は全体で 改変 0.1%・欠落 0.05%・桁誤り 0.005%

# COMMAND ----------

landed = (spark.read.parquet(f"{LANDING_PATH}/pos")
          .filter(F.col("batch_date").between(F.lit(RUN_START), F.lit(RUN_END))))
display(landed.groupBy("batch_date")
        .agg(F.count("*").alias("rows"),
             F.sum(F.col("is_correction").cast("int")).alias("corrections"),
             F.sum((F.col("biz_date") < F.col("batch_date")).cast("int")).alias("late_or_correction"))
        .orderBy("batch_date"))

display(spark.table(tbl(SCHEMA_SILVER, "injected_anomalies"))
        .filter(F.col("batch_date").between(F.lit(RUN_START), F.lit(RUN_END)))
        .groupBy("anomaly_type")
        .agg(F.count("*").alias("n"),
             F.countDistinct("store_id").alias("stores"),
             F.sum(F.col("expected_is_anomaly").cast("int")).alias("over_100k"))
        .orderBy("anomaly_type"))
