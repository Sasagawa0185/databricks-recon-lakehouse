# Databricks notebook source
# MAGIC %md
# MAGIC # 04 Gold 3者突合（Week 2）
# MAGIC
# MAGIC | 出力 | 内容 |
# MAGIC |---|---|
# MAGIC | `gold.recon_result` | MATCH / AMOUNT_DIFF / MISSING_VENDOR / MISSING_POS / DUPLICATE に分類し、`is_anomaly`（差異の絶対値が10万円超）を付ける |
# MAGIC | `gold.diff_summary` | 日次・店舗別の差異件数と差異金額 |
# MAGIC | `gold.store_diff_report` | 店舗担当者向けのビュー（列を制限） |
# MAGIC
# MAGIC 突合方式は2通り実装し、性能を比べる（`results/performance.md` の検証1）
# MAGIC - 方式A：明細同士を直接結合する（txn_id）
# MAGIC - 方式B：店舗 × 日付 × 決済手段で集計してから結合する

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

dbutils.widgets.dropdown("recon_method", "aggregate", ["detail", "aggregate"], "突合方式")
RECON_METHOD = dbutils.widgets.get("recon_method")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. POS ↔ ベンダー（方式A：明細の直接結合）

# COMMAND ----------

# TODO: full outer join で片側の欠落を検出する

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. POS ↔ ベンダー（方式B：事前集計してから結合）

# COMMAND ----------

# TODO

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. POS ↔ 会計台帳（店舗 × 日付）

# COMMAND ----------

# TODO

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. 分類と異常フラグ → gold.recon_result（対象日の分を MERGE または replaceWhere で置き換える）

# COMMAND ----------

# TODO

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. gold.diff_summary と gold.store_diff_report

# COMMAND ----------

# TODO

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. 確認：注入した異常（`silver.injected_anomalies`）をすべて検知できたか

# COMMAND ----------

# TODO
