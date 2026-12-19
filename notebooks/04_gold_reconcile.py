# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Gold 3者突合（Week 2）
# MAGIC
# MAGIC | 出力 | 内容 |
# MAGIC |---|---|
# MAGIC | `gold.recon_result` | 取引ごとに MATCH / AMOUNT_DIFF / MISSING_VENDOR / MISSING_POS / DUPLICATE に分類し、`is_anomaly`（差異の絶対値が10万円超）を付ける |
# MAGIC | `gold.diff_summary` | 日次・店舗別の差異件数と差異金額。POS ↔ 会計台帳の差異もここに入れる |
# MAGIC | `gold.store_diff_report` | 店舗担当者向けのビュー（列を制限、差異のある取引だけ） |
# MAGIC
# MAGIC 突合方式は2通り実装し、性能を比べる（`results/performance.md` の検証1）
# MAGIC - 方式A（detail）：明細同士を txn_id で直接結合する
# MAGIC - 方式B（aggregate）：店舗 × 日付 × 決済手段で集計して比べ、合わないグループだけ明細を結合する
# MAGIC
# MAGIC 遅延と訂正は後から届くので、業務日 `RECON_START`（処理範囲の3日前）〜 `RUN_END` を毎回計算し直し、
# MAGIC `INSERT INTO ... REPLACE WHERE` でその範囲だけを置き換える（再実行しても結果が同じ）

# COMMAND ----------

# MAGIC %md
# MAGIC ## 0. パラメータ（ウィジェット）
# MAGIC このセルを先に実行し、Parameters パネルで `run_date`・`n_days`・`scale`・`recon_method` を設定してから残りを実行する

# COMMAND ----------

from datetime import date, timedelta

dbutils.widgets.text("run_date", (date.today() - timedelta(days=1)).isoformat(), "対象日 (YYYY-MM-DD)")
dbutils.widgets.text("n_days", "1", "日数（run_date から遡る）")
dbutils.widgets.dropdown("scale", "small", ["small", "full"], "データ規模")
dbutils.widgets.dropdown("recon_method", "aggregate", ["detail", "aggregate"], "突合方式")

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

import time

RECON_METHOD = dbutils.widgets.get("recon_method")
T_RESULT = tbl(SCHEMA_GOLD, "recon_result")
T_SUMMARY = tbl(SCHEMA_GOLD, "diff_summary")
V_REPORT = tbl(SCHEMA_GOLD, "store_diff_report")
GROUP_KEYS = ["store_id", "biz_date", "payment_method_id"]

def in_window(df):
    return df.filter(F.col("biz_date").between(F.lit(RECON_START), F.lit(RECON_END)))

pos = in_window(spark.table(tbl(SCHEMA_SILVER, "pos"))).select(
    "txn_id", *GROUP_KEYS, F.col("amount").alias("pos_amount"))
vendor = in_window(spark.table(tbl(SCHEMA_SILVER, "vendor"))).select(
    "txn_id", *GROUP_KEYS, F.col("gross_amount").alias("vendor_amount"))

print(f"突合方式={RECON_METHOD}  計算し直す業務日={RECON_START}〜{RECON_END}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. POS ↔ ベンダー（方式A：明細の直接結合）
# MAGIC full outer join で片側の欠落を見つける。ベンダーの金額は手数料を引く前の `gross_amount` で比べる

# COMMAND ----------

def detail_join(p, v):
    """明細同士を txn_id で結合し、差異と仮の分類（重複は後で付ける）を出す。"""
    return (
        p.alias("p").join(v.alias("v"), "txn_id", "full")
        .select(
            "txn_id",
            *[F.coalesce(F.col(f"p.{k}"), F.col(f"v.{k}")).alias(k) for k in GROUP_KEYS],
            F.col("p.pos_amount"), F.col("v.vendor_amount"),
        )
        .withColumn("diff_amount", F.coalesce(F.col("vendor_amount"), F.lit(0)) - F.coalesce(F.col("pos_amount"), F.lit(0)))
        .withColumn("base_status",
                    F.when(F.col("pos_amount").isNull(), "MISSING_POS")
                     .when(F.col("vendor_amount").isNull(), "MISSING_VENDOR")
                     .when(F.col("diff_amount") != 0, "AMOUNT_DIFF")
                     .otherwise("MATCH"))
    )

def recon_detail():
    return detail_join(pos, vendor)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. POS ↔ ベンダー（方式B：事前集計してから結合）
# MAGIC 1. 店舗 × 日付 × 決済手段で金額の合計と件数を出し、両側を比べる
# MAGIC 2. 合計と件数がどちらも一致したグループは、中の取引をすべて MATCH とみなす（ベンダーの金額は POS と同じとして埋める）
# MAGIC 3. 合わないグループだけ、明細を結合して原因の取引を特定する
# MAGIC
# MAGIC トレードオフ：同じグループの中で差異が打ち消し合うと（例：+500円と−500円）見逃す。合計と件数の両方を比べて起きにくくしている

# COMMAND ----------

def recon_aggregate():
    pos_g = pos.groupBy(*GROUP_KEYS).agg(F.sum("pos_amount").alias("p_sum"), F.count("*").alias("p_cnt"))
    ven_g = vendor.groupBy(*GROUP_KEYS).agg(F.sum("vendor_amount").alias("v_sum"), F.count("*").alias("v_cnt"))
    bad_groups = (
        pos_g.join(ven_g, GROUP_KEYS, "full")
        .filter(~(F.col("p_sum").eqNullSafe(F.col("v_sum")) & F.col("p_cnt").eqNullSafe(F.col("v_cnt"))))
        .select(*GROUP_KEYS)
    )
    matched = (
        pos.join(bad_groups, GROUP_KEYS, "left_anti")
        .select("txn_id", *GROUP_KEYS, "pos_amount", F.col("pos_amount").alias("vendor_amount"))
        .withColumn("diff_amount", F.lit(0))
        .withColumn("base_status", F.lit("MATCH"))
    )
    mismatched = detail_join(pos.join(bad_groups, GROUP_KEYS, "left_semi"),
                             vendor.join(bad_groups, GROUP_KEYS, "left_semi"))
    return matched.unionByName(mismatched)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. POS ↔ 会計台帳（店舗 × 日付）
# MAGIC 台帳には決済手段の内訳がないので、店舗 × 日付の合計で比べる。結果は 5 の `gold.diff_summary` に入れる

# COMMAND ----------

pos_store_day = pos.groupBy("store_id", "biz_date").agg(
    F.count("*").alias("pos_txn_count"), F.sum("pos_amount").cast("long").alias("pos_amount"))
ledger = in_window(spark.table(tbl(SCHEMA_SILVER, "ledger"))).select(
    "store_id", "biz_date", F.col("booked_amount").alias("ledger_amount"))
pos_vs_ledger = (
    pos_store_day.join(ledger, ["store_id", "biz_date"], "full")
    .withColumn("pos_ledger_diff",
                F.coalesce(F.col("ledger_amount"), F.lit(0)) - F.coalesce(F.col("pos_amount"), F.lit(0)))
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. 分類と異常フラグ → gold.recon_result
# MAGIC - 重複送信：Bronze で同じ txn_id の通常の行が2つ以上ある取引（Silver では1行にしてある）
# MAGIC - 分類の優先順位：MISSING_POS / MISSING_VENDOR / AMOUNT_DIFF（ベンダーとの差異）> DUPLICATE > MATCH
# MAGIC - `is_anomaly`：差異の絶対値が `ANOMALY_THRESHOLD_YEN`（10万円）を超える

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {T_RESULT} (
  biz_date DATE COMMENT '業務日',
  store_id INT COMMENT '店舗ID',
  payment_method_id INT COMMENT '決済手段ID',
  txn_id STRING COMMENT '取引ID',
  pos_amount INT COMMENT 'POS の金額（訂正後）',
  vendor_amount INT COMMENT 'ベンダーの金額（gross）。方式Bで一致したグループは POS と同じ値で埋める',
  diff_amount INT COMMENT 'ベンダー − POS（ない側は0とみなす）',
  status STRING COMMENT 'MATCH / AMOUNT_DIFF / MISSING_VENDOR / MISSING_POS / DUPLICATE',
  is_anomaly BOOLEAN COMMENT '差異の絶対値が10万円超',
  dup_count INT COMMENT 'Bronze に届いた通常の行の数（2以上なら重複送信）',
  recon_method STRING COMMENT '突合方式（detail / aggregate）',
  reconciled_at TIMESTAMP COMMENT '突合した日時'
) CLUSTER BY (biz_date, store_id)
COMMENT 'POS ↔ 決済ベンダーの突合結果（取引単位）'
""")

dups = (
    in_window(spark.table(tbl(SCHEMA_BRONZE, "pos_raw")).filter(~F.col("is_correction")))
    .groupBy("txn_id").agg(F.count("*").cast("int").alias("dup_count"))
)

base = recon_detail() if RECON_METHOD == "detail" else recon_aggregate()
result = (
    base.join(dups, "txn_id", "left")
    .withColumn("dup_count", F.coalesce(F.col("dup_count"), F.lit(0)))
    .withColumn("status", F.when((F.col("base_status") == "MATCH") & (F.col("dup_count") > 1), "DUPLICATE")
                           .otherwise(F.col("base_status")))
    .withColumn("is_anomaly", F.abs(F.col("diff_amount")) > ANOMALY_THRESHOLD_YEN)
    .select("biz_date", "store_id", "payment_method_id", "txn_id",
            F.col("pos_amount").cast("int"), F.col("vendor_amount").cast("int"), F.col("diff_amount").cast("int"),
            "status", "is_anomaly", "dup_count",
            F.lit(RECON_METHOD).alias("recon_method"), F.current_timestamp().alias("reconciled_at"))
)
result.createOrReplaceTempView("recon_new")

t0 = time.perf_counter()
spark.sql(f"""
INSERT INTO {T_RESULT}
REPLACE WHERE biz_date BETWEEN DATE'{RECON_START}' AND DATE'{RECON_END}'
SELECT * FROM recon_new
""")
elapsed = time.perf_counter() - t0
print(f"gold.recon_result を書き込んだ：{elapsed:.1f}秒（方式={RECON_METHOD}、scale={SCALE}）"
      " → results/performance.md の検証1に記録する")

display(spark.table(T_RESULT)
        .filter(F.col("biz_date").between(F.lit(RECON_START), F.lit(RECON_END)))
        .groupBy("status").agg(F.count("*").alias("n"), F.sum(F.col("is_anomaly").cast("int")).alias("anomalies"))
        .orderBy("status"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. gold.diff_summary と gold.store_diff_report

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {T_SUMMARY} (
  biz_date DATE COMMENT '業務日',
  store_id INT COMMENT '店舗ID',
  region STRING COMMENT '地域',
  pos_txn_count BIGINT COMMENT 'POS の取引件数',
  pos_amount BIGINT COMMENT 'POS の金額合計',
  vendor_amount BIGINT COMMENT 'ベンダーの金額合計（gross）',
  ledger_amount BIGINT COMMENT '会計台帳の計上金額',
  pos_vendor_diff BIGINT COMMENT 'ベンダー − POS',
  pos_ledger_diff BIGINT COMMENT '台帳 − POS',
  n_amount_diff BIGINT COMMENT '金額差異の件数',
  n_missing_vendor BIGINT COMMENT 'ベンダー欠落の件数',
  n_missing_pos BIGINT COMMENT 'POS 欠落の件数',
  n_duplicate BIGINT COMMENT '重複送信の件数',
  n_anomaly BIGINT COMMENT '10万円超の差異の件数',
  ledger_is_anomaly BOOLEAN COMMENT '台帳との差異の絶対値が10万円超',
  has_diff BOOLEAN COMMENT 'ベンダーまたは台帳との差異がある',
  updated_at TIMESTAMP COMMENT '更新日時'
) CLUSTER BY (biz_date, store_id)
COMMENT '日次・店舗別の差異サマリ'
""")

def n_status(s):
    return F.sum((F.col("status") == s).cast("long")).alias(f"n_{s.lower()}")

vendor_side = (
    spark.table(T_RESULT).filter(F.col("biz_date").between(F.lit(RECON_START), F.lit(RECON_END)))
    .groupBy("store_id", "biz_date")
    .agg(F.sum("vendor_amount").cast("long").alias("vendor_amount"),
         F.sum("diff_amount").cast("long").alias("pos_vendor_diff"),
         n_status("AMOUNT_DIFF"), n_status("MISSING_VENDOR"), n_status("MISSING_POS"), n_status("DUPLICATE"),
         F.sum(F.col("is_anomaly").cast("long")).alias("n_anomaly"))
)
summary = (
    pos_vs_ledger.join(vendor_side, ["store_id", "biz_date"], "full")
    .join(spark.table(tbl(SCHEMA_SILVER, "store_master")).select("store_id", "region"), "store_id", "left")
    .na.fill(0, ["pos_txn_count", "pos_amount", "vendor_amount", "pos_vendor_diff", "pos_ledger_diff",
                 "n_amount_diff", "n_missing_vendor", "n_missing_pos", "n_duplicate", "n_anomaly"])
    .withColumn("ledger_is_anomaly", F.abs(F.col("pos_ledger_diff")) > ANOMALY_THRESHOLD_YEN)
    .withColumn("has_diff", (F.col("n_amount_diff") + F.col("n_missing_vendor") + F.col("n_missing_pos")
                             + F.col("n_duplicate") > 0) | (F.col("pos_ledger_diff") != 0))
    .select("biz_date", "store_id", "region", "pos_txn_count", "pos_amount", "vendor_amount", "ledger_amount",
            "pos_vendor_diff", "pos_ledger_diff", "n_amount_diff", "n_missing_vendor", "n_missing_pos",
            "n_duplicate", "n_anomaly", "ledger_is_anomaly", "has_diff",
            F.current_timestamp().alias("updated_at"))
)
summary.createOrReplaceTempView("summary_new")
spark.sql(f"""
INSERT INTO {T_SUMMARY}
REPLACE WHERE biz_date BETWEEN DATE'{RECON_START}' AND DATE'{RECON_END}'
SELECT * FROM summary_new
""")

# 店舗担当者向け：差異のある取引だけ。手数料やベンダー名は見せない
spark.sql(f"""
CREATE OR REPLACE VIEW {V_REPORT}
COMMENT '店舗担当者向けの差異レポート（列を制限）'
AS
SELECT r.biz_date, r.store_id, s.store_name, s.region, r.txn_id, pm.name AS payment_method,
       r.status, r.pos_amount, r.vendor_amount, r.diff_amount, r.is_anomaly
FROM {T_RESULT} r
JOIN {tbl(SCHEMA_SILVER, 'store_master')} s ON r.store_id = s.store_id
LEFT JOIN {tbl(SCHEMA_SILVER, 'payment_method_master')} pm ON r.payment_method_id = pm.payment_method_id
WHERE r.status <> 'MATCH'
""")

display(spark.table(T_SUMMARY)
        .filter(F.col("biz_date").between(F.lit(RECON_START), F.lit(RECON_END)))
        .groupBy("biz_date")
        .agg(F.sum(F.col("has_diff").cast("int")).alias("stores_with_diff"),
             F.sum((F.col("pos_ledger_diff") != 0).cast("int")).alias("stores_ledger_diff"),
             F.sum("n_anomaly").alias("anomalies"))
        .orderBy("biz_date"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. 確認：注入した異常（`silver.injected_anomalies`）をすべて検知できたか
# MAGIC - 到着待ち（遅延・訂正が `run_date` より後に届く取引）は比べない
# MAGIC - 誤検知：差異や異常フラグがあるのに、正解ラベルのない取引
# MAGIC - 記録は 05 で `silver.quality_log` に残す

# COMMAND ----------

ev, false_positives = detection_eval()

display(ev.groupBy(F.concat_ws("+", "anomaly_types").alias("anomaly_types"), "expected_status", "actual_status")
        .agg(F.count("*").alias("n"), F.sum(F.col("detected").cast("int")).alias("detected"))
        .orderBy("anomaly_types", "actual_status"))

n_total = ev.count()
n_detected = ev.filter("detected").count()
n_fp = false_positives.count()
print(f"検知：{n_detected:,} / {n_total:,}  誤検知：{n_fp:,}")
if n_fp:
    display(false_positives.limit(20))
