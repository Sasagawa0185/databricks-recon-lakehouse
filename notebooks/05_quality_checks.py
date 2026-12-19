# Databricks notebook source
# MAGIC %md
# MAGIC # 05 品質チェックと結果の記録（Week 2）
# MAGIC
# MAGIC チェックの結果を `silver.quality_log` に追記する。
# MAGIC 列：check_name, layer, table_name, run_date, metric, value, threshold, status (PASS / WARN / FAIL), checked_at
# MAGIC
# MAGIC | チェック | 内容 |
# MAGIC |---|---|
# MAGIC | 件数の整合 | Bronze の取引IDの種類数と silver.pos の件数が一致するか（差が重複排除した件数） |
# MAGIC | 主キーの一意性 | silver.pos の txn_id、silver.vendor の settlement_id に重複がないか |
# MAGIC | null | 必須列（store_id、biz_date、amount）に null がないか |
# MAGIC | 値の範囲 | amount が負でないか、biz_date が対象期間に入っているか |
# MAGIC | 参照の整合 | store_id と payment_method_id がマスタに存在するか |
# MAGIC | 検知率 | 注入した異常のうち何％を Gold で検知できたか、誤検知がないか |
# MAGIC | 台帳との一致 | 遅延・訂正が届き終わった業務日で、POS と台帳の差がないか |
# MAGIC | 鮮度 | 対象日のデータが到着しているか |
# MAGIC
# MAGIC 対象の業務日は 04 と同じ `RECON_START`〜`RUN_END`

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

T_LOG = tbl(SCHEMA_SILVER, "quality_log")
T_POS = tbl(SCHEMA_SILVER, "pos")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {T_LOG} (
  check_name STRING COMMENT 'チェック名',
  layer STRING COMMENT 'bronze / silver / gold',
  table_name STRING COMMENT '対象テーブル',
  run_date DATE COMMENT '処理範囲の最終日（run_date）',
  metric STRING COMMENT '測った値の説明',
  value DOUBLE COMMENT '測った値',
  threshold DOUBLE COMMENT '基準値',
  status STRING COMMENT 'PASS / WARN / FAIL',
  checked_at TIMESTAMP COMMENT 'チェックした日時'
) COMMENT 'データ品質チェックの結果'
""")

def in_window(df):
    return df.filter(F.col("biz_date").between(F.lit(RECON_START), F.lit(RECON_END)))

def scalar(df):
    return df.collect()[0][0]

results = []

def check(name, layer, table, metric, value, threshold, ok, severity="FAIL"):
    """チェックを1つ記録する。ok が False なら severity（FAIL / WARN）にする。"""
    status = "PASS" if ok else severity
    results.append((name, layer, table, RUN_END, metric, float(value), float(threshold), status))
    print(f"{status:4} | {name} | {metric} = {value:,} （基準 {threshold:,}）")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Silver のチェック（件数、主キー、null、値の範囲、参照の整合）

# COMMAND ----------

pos = spark.table(T_POS)
pos_w = in_window(pos)

# 件数の整合：Bronze に届いた取引IDの種類数 = silver.pos の件数
bronze_ids = scalar(spark.table(tbl(SCHEMA_BRONZE, "pos_raw"))
                    .filter(F.col("batch_date") <= F.lit(RUN_END)).agg(F.countDistinct("txn_id")))
silver_rows = pos.count()
check("件数の整合", "silver", T_POS, "silver.pos の件数（基準は Bronze の txn_id の種類数）",
      silver_rows, bronze_ids, silver_rows == bronze_ids)

# 主キーの一意性
dup_pos = scalar(pos.agg(F.count("*") - F.countDistinct("txn_id")))
check("主キーの一意性", "silver", T_POS, "txn_id の重複", dup_pos, 0, dup_pos == 0)
vendor = spark.table(tbl(SCHEMA_SILVER, "vendor"))
dup_ven = scalar(vendor.agg(F.count("*") - F.countDistinct("settlement_id")))
check("主キーの一意性", "silver", tbl(SCHEMA_SILVER, "vendor"), "settlement_id の重複", dup_ven, 0, dup_ven == 0)

# null
nulls = scalar(pos_w.filter(F.col("store_id").isNull() | F.col("biz_date").isNull() | F.col("amount").isNull())
               .agg(F.count("*")))
check("null", "silver", T_POS, "store_id / biz_date / amount が null の行", nulls, 0, nulls == 0)

# 値の範囲
negative = scalar(pos_w.filter(F.col("amount") < 0).agg(F.count("*")))
check("値の範囲", "silver", T_POS, "amount が負の行", negative, 0, negative == 0)
out_of_range = scalar(pos.filter(~F.col("biz_date").between(F.lit(START_DATE), F.lit(RUN_END))).agg(F.count("*")))
check("値の範囲", "silver", T_POS, f"biz_date が {START_DATE}〜{RUN_END} の外の行", out_of_range, 0, out_of_range == 0)

# 参照の整合
bad_store = pos_w.join(spark.table(tbl(SCHEMA_SILVER, "store_master")), "store_id", "left_anti").count()
check("参照の整合", "silver", T_POS, "store_master にない store_id の行", bad_store, 0, bad_store == 0)
bad_pm = pos_w.join(spark.table(tbl(SCHEMA_SILVER, "payment_method_master")), "payment_method_id", "left_anti").count()
check("参照の整合", "silver", T_POS, "payment_method_master にない payment_method_id の行", bad_pm, 0, bad_pm == 0)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Gold のチェック（検知率、誤検知、台帳との一致）
# MAGIC - 検知率：異常の種類ごとに、到着待ちでない取引のうち期待どおりに分類できた割合。100% 未満なら FAIL
# MAGIC - 台帳との一致：遅延と訂正が届き終わった業務日（`RUN_END - 3日` まで）は、POS と台帳の差がないはず

# COMMAND ----------

ev, false_positives = detection_eval()

rates = (ev.select(F.explode("anomaly_types").alias("anomaly_type"), "detected")
         .groupBy("anomaly_type")
         .agg(F.count("*").alias("n"), F.avg(F.col("detected").cast("double")).alias("rate"))
         .orderBy("anomaly_type").collect())
for r in rates:
    check("検知率", "gold", tbl(SCHEMA_GOLD, "recon_result"), f"{r.anomaly_type}（{r.n:,}件）の検知率",
          round(r.rate, 4), 1.0, r.rate == 1.0)
if not rates:
    check("検知率", "gold", tbl(SCHEMA_GOLD, "recon_result"), "比べられる異常の件数", 0, 1, False, "WARN")

n_fp = false_positives.count()
check("誤検知", "gold", tbl(SCHEMA_GOLD, "recon_result"), "正解ラベルのない差異・異常フラグ", n_fp, 0, n_fp == 0)

settled_end = RUN_END - timedelta(days=CORRECTION_DELAY_DAYS)
ledger_diff = scalar(spark.table(tbl(SCHEMA_GOLD, "diff_summary"))
                     .filter(F.col("biz_date").between(F.lit(RECON_START), F.lit(settled_end)))
                     .filter(F.col("pos_ledger_diff") != 0).agg(F.count("*")))
check("台帳との一致", "gold", tbl(SCHEMA_GOLD, "diff_summary"),
      f"{RECON_START}〜{settled_end} で POS と台帳が合わない店舗日", ledger_diff, 0, ledger_diff == 0)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. 鮮度（対象日のバッチが Bronze に届いているか）

# COMMAND ----------

for source in ["pos", "vendor", "ledger"]:
    t = tbl(SCHEMA_BRONZE, f"{source}_raw")
    n = spark.table(t).filter(F.col("batch_date") == F.lit(RUN_END)).count()
    check("鮮度", "bronze", t, f"batch_date = {RUN_END} の行", n, 1, n >= 1)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 結果の確認（FAIL があればジョブを失敗させる）

# COMMAND ----------

log_df = (spark.createDataFrame(
              results,
              "check_name STRING, layer STRING, table_name STRING, run_date DATE, metric STRING, "
              "value DOUBLE, threshold DOUBLE, status STRING")
          .withColumn("checked_at", F.current_timestamp()))
log_df.write.mode("append").saveAsTable(T_LOG)
display(log_df)

failed = [r for r in results if r[-1] == "FAIL"]
if failed:
    raise Exception(f"品質チェックで FAIL が {len(failed)} 件：" + " / ".join(f"{r[0]}：{r[4]}" for r in failed))
print(f"すべての品質チェックが FAIL なし（{len(results)}件）")
