# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Silver 整形（Week 1〜2）
# MAGIC
# MAGIC - 型付けと標準化（列コメント付きの CREATE TABLE）
# MAGIC - 重複排除（pos は txn_id、vendor は settlement_id、ledger は store_id × biz_date）
# MAGIC - 訂正データを MERGE で反映する（`is_correction = true` のレコードで金額を更新）
# MAGIC - Liquid Clustering：`CLUSTER BY (biz_date, store_id)`
# MAGIC - 処理するのは、到着日 `batch_date` が `run_date - n_days + 1` 〜 `run_date` の Bronze の行だけ
# MAGIC - 再実行しても結果が変わらない（MERGE の条件で、同じバッチをもう一度流しても更新しない）
# MAGIC - 品質チェックの結果を `silver.quality_log` に記録するのは 05。ここでは件数の確認だけをする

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

from pyspark.sql.window import Window

T_POS = tbl(SCHEMA_SILVER, "pos")
T_VENDOR = tbl(SCHEMA_SILVER, "vendor")
T_LEDGER = tbl(SCHEMA_SILVER, "ledger")

def bronze_in_run(name: str):
    return (spark.table(tbl(SCHEMA_BRONZE, name))
            .filter(F.col("batch_date").between(F.lit(RUN_START), F.lit(RUN_END))))

def latest_per_key(df, keys, order_cols):
    """キーごとに1行だけ残す（order_cols の降順で先頭）。"""
    w = Window.partitionBy(*keys).orderBy(*[F.col(c).desc() for c in order_cols])
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. テーブルの定義（初回のみ）

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {T_POS} (
  txn_id STRING NOT NULL COMMENT '取引ID（主キー）',
  store_id INT COMMENT '店舗ID',
  payment_method_id INT COMMENT '決済手段ID',
  txn_ts TIMESTAMP COMMENT '取引日時',
  biz_date DATE COMMENT '業務日',
  quantity INT COMMENT '数量（訂正後）',
  unit_price INT COMMENT '単価',
  amount INT COMMENT '金額（訂正後）',
  is_corrected BOOLEAN COMMENT '訂正データで更新したら true',
  source_batch_date DATE COMMENT '最後に反映したバッチの到着日',
  _ingested_at TIMESTAMP COMMENT 'Bronze に取り込んだ日時',
  _updated_at TIMESTAMP COMMENT 'Silver に書いた日時'
) CLUSTER BY (biz_date, store_id)
COMMENT 'POS売上明細（重複排除・訂正反映済み）'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {T_VENDOR} (
  settlement_id STRING NOT NULL COMMENT '精算ID（主キー）',
  txn_id STRING COMMENT '取引ID（POS と突合するキー）',
  vendor_id STRING COMMENT '決済ベンダーID',
  store_id INT COMMENT '店舗ID',
  payment_method_id INT COMMENT '決済手段ID',
  biz_date DATE COMMENT '業務日',
  settled_date DATE COMMENT '精算予定日',
  gross_amount INT COMMENT '手数料を引く前の金額（突合に使う）',
  fee_amount INT COMMENT '手数料',
  net_amount INT COMMENT '入金額',
  source_batch_date DATE COMMENT '最後に反映したバッチの到着日',
  _ingested_at TIMESTAMP COMMENT 'Bronze に取り込んだ日時',
  _updated_at TIMESTAMP COMMENT 'Silver に書いた日時'
) CLUSTER BY (biz_date, store_id)
COMMENT '決済ベンダー明細（重複排除済み）'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {T_LEDGER} (
  store_id INT NOT NULL COMMENT '店舗ID',
  biz_date DATE NOT NULL COMMENT '業務日',
  booked_amount BIGINT COMMENT '計上金額',
  booked_at TIMESTAMP COMMENT '計上日時',
  source_batch_date DATE COMMENT '最後に反映したバッチの到着日',
  _ingested_at TIMESTAMP COMMENT 'Bronze に取り込んだ日時',
  _updated_at TIMESTAMP COMMENT 'Silver に書いた日時'
) CLUSTER BY (biz_date, store_id)
COMMENT '会計売上台帳（店舗 × 業務日で最新を採用）'
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. silver.pos：重複排除と MERGE
# MAGIC 1. 通常の行：txn_id で重複排除し、まだない取引だけを追加する（後から同じ取引が届いても無視する）
# MAGIC 2. 訂正の行：txn_id ごとに最新の訂正を選び、金額を更新する
# MAGIC
# MAGIC 通常の行を先に流すので、同じ範囲に元の取引と訂正が両方あっても順番どおりに反映される

# COMMAND ----------

pos_bronze = bronze_in_run("pos_raw")

pos_new = latest_per_key(pos_bronze.filter(~F.col("is_correction")), ["txn_id"], ["batch_date", "_ingested_at"])
pos_new.createOrReplaceTempView("pos_new")
display(spark.sql(f"""
MERGE INTO {T_POS} t
USING pos_new s
ON t.txn_id = s.txn_id
WHEN NOT MATCHED THEN INSERT
  (txn_id, store_id, payment_method_id, txn_ts, biz_date, quantity, unit_price, amount,
   is_corrected, source_batch_date, _ingested_at, _updated_at)
VALUES
  (s.txn_id, s.store_id, s.payment_method_id, s.txn_ts, s.biz_date, s.quantity, s.unit_price, s.amount,
   false, s.batch_date, s._ingested_at, current_timestamp())
"""))

pos_fix = latest_per_key(pos_bronze.filter("is_correction"), ["txn_id"], ["batch_date", "_ingested_at"])
pos_fix.createOrReplaceTempView("pos_fix")
display(spark.sql(f"""
MERGE INTO {T_POS} t
USING pos_fix s
ON t.txn_id = s.txn_id
WHEN MATCHED AND s.batch_date >= t.source_batch_date
             AND (NOT t.is_corrected OR t.amount <> s.amount OR t.quantity <> s.quantity) THEN UPDATE SET
  t.quantity = s.quantity,
  t.amount = s.amount,
  t.is_corrected = true,
  t.source_batch_date = s.batch_date,
  t._ingested_at = s._ingested_at,
  t._updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT
  (txn_id, store_id, payment_method_id, txn_ts, biz_date, quantity, unit_price, amount,
   is_corrected, source_batch_date, _ingested_at, _updated_at)
VALUES
  (s.txn_id, s.store_id, s.payment_method_id, s.txn_ts, s.biz_date, s.quantity, s.unit_price, s.amount,
   true, s.batch_date, s._ingested_at, current_timestamp())
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. silver.vendor
# MAGIC settlement_id で重複排除。後のバッチで同じ精算IDが届いたら、その内容で置き換える

# COMMAND ----------

vendor_src = latest_per_key(bronze_in_run("vendor_raw"), ["settlement_id"], ["batch_date", "_ingested_at"])
vendor_src.createOrReplaceTempView("vendor_src")
display(spark.sql(f"""
MERGE INTO {T_VENDOR} t
USING vendor_src s
ON t.settlement_id = s.settlement_id
WHEN MATCHED AND s.batch_date > t.source_batch_date THEN UPDATE SET
  t.txn_id = s.txn_id, t.vendor_id = s.vendor_id, t.store_id = s.store_id,
  t.payment_method_id = s.payment_method_id, t.biz_date = s.biz_date, t.settled_date = s.settled_date,
  t.gross_amount = s.gross_amount, t.fee_amount = s.fee_amount, t.net_amount = s.net_amount,
  t.source_batch_date = s.batch_date, t._ingested_at = s._ingested_at, t._updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT
  (settlement_id, txn_id, vendor_id, store_id, payment_method_id, biz_date, settled_date,
   gross_amount, fee_amount, net_amount, source_batch_date, _ingested_at, _updated_at)
VALUES
  (s.settlement_id, s.txn_id, s.vendor_id, s.store_id, s.payment_method_id, s.biz_date, s.settled_date,
   s.gross_amount, s.fee_amount, s.net_amount, s.batch_date, s._ingested_at, current_timestamp())
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. silver.ledger
# MAGIC (store_id, biz_date) ごとに計上日時が最新のものを採用する

# COMMAND ----------

ledger_src = latest_per_key(bronze_in_run("ledger_raw"), ["store_id", "biz_date"], ["booked_at", "_ingested_at"])
ledger_src.createOrReplaceTempView("ledger_src")
display(spark.sql(f"""
MERGE INTO {T_LEDGER} t
USING ledger_src s
ON t.store_id = s.store_id AND t.biz_date = s.biz_date
WHEN MATCHED AND s.booked_at > t.booked_at THEN UPDATE SET
  t.booked_amount = s.booked_amount, t.booked_at = s.booked_at,
  t.source_batch_date = s.batch_date, t._ingested_at = s._ingested_at, t._updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT
  (store_id, biz_date, booked_amount, booked_at, source_batch_date, _ingested_at, _updated_at)
VALUES
  (s.store_id, s.biz_date, s.booked_amount, s.booked_at, s.batch_date, s._ingested_at, current_timestamp())
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. 確認：件数が想定と一致するか、訂正の前後（`DESCRIBE HISTORY`、`VERSION AS OF`）
# MAGIC
# MAGIC - silver.pos の業務日ごとの件数は、翌日のバッチ（遅延分）まで処理していれば `ROWS_PER_DAY` と一致する
# MAGIC - silver.ledger は業務日ごとに300件（店舗数）
# MAGIC - silver.pos の txn_id に重複がない

# COMMAND ----------

pos_by_day = {r.biz_date: r.n for r in
              spark.table(T_POS).filter(F.col("biz_date").between(F.lit(RUN_START), F.lit(RUN_END)))
              .groupBy("biz_date").agg(F.count("*").alias("n")).collect()}
ledger_by_day = {r.biz_date: r.n for r in
                 spark.table(T_LEDGER).filter(F.col("biz_date").between(F.lit(RUN_START), F.lit(RUN_END)))
                 .groupBy("biz_date").agg(F.count("*").alias("n")).collect()}
# 遅延分が届いているか（翌日のバッチが Bronze にあるか）
arrived = {r.batch_date for r in spark.table(tbl(SCHEMA_BRONZE, "pos_raw")).select("batch_date").distinct().collect()}

for d in RUN_DATES:
    n = pos_by_day.get(d, 0)
    late_arrived = (d + timedelta(days=LATE_DAYS)) in arrived
    if n == ROWS_PER_DAY:
        status = "OK"
    elif not late_arrived and n < ROWS_PER_DAY:
        status = "遅延分の到着待ち（翌日のバッチを処理すると一致する）"
    else:
        status = "NG — 要確認"
    print(f"{status} | {d} | silver.pos={n:,} / 期待 {ROWS_PER_DAY:,} | silver.ledger={ledger_by_day.get(d, 0)} / 期待 {N_STORES}")

dup = spark.sql(f"SELECT COUNT(*) - COUNT(DISTINCT txn_id) FROM {T_POS}").collect()[0][0]
print(f"{'OK' if dup == 0 else 'NG — 要確認'} | silver.pos の txn_id 重複 = {dup}")

removed = pos_bronze.filter(~F.col("is_correction")).count() - pos_new.count()
fixes = pos_fix.count()
corrected = spark.table(T_POS).filter(F.col("is_corrected") & F.col("source_batch_date").isin(RUN_DATES)).count()
print(f"重複として除いた行 = {removed:,}（Bronze の範囲内）")
print(f"{'OK' if fixes == corrected else 'NG — 要確認'} | 訂正の行 = {fixes:,}、silver.pos に反映済み = {corrected:,}")

# COMMAND ----------

# 訂正の前後：最後に訂正を反映した MERGE の1つ前のバージョンと比べる
display(spark.sql(f"DESCRIBE HISTORY {T_POS}").select("version", "timestamp", "operation", "operationMetrics"))

last_fix = (spark.sql(f"DESCRIBE HISTORY {T_POS}")
            .filter((F.col("operation") == "MERGE") &
                    (F.col("operationMetrics")["numTargetRowsUpdated"].cast("long") > 0))
            .orderBy(F.col("version").desc()).limit(1).collect())
if last_fix:
    v = last_fix[0]["version"]
    display(spark.sql(f"""
    SELECT after.txn_id, after.biz_date, before.quantity AS quantity_before, after.quantity AS quantity_after,
           before.amount AS amount_before, after.amount AS amount_after
    FROM {T_POS} AS after
    JOIN {T_POS} VERSION AS OF {v - 1} AS before ON after.txn_id = before.txn_id
    WHERE after.amount <> before.amount
    LIMIT 10
    """))
else:
    print("訂正を反映した MERGE はまだない（訂正は業務日の3日後のバッチに届く）")
