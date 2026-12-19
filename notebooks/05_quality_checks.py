# Databricks notebook source
# MAGIC %md
# MAGIC # 05 品質チェックと結果の記録（Week 2）
# MAGIC
# MAGIC チェックの結果を `silver.quality_log` に追記する。
# MAGIC 列：check_name, layer, table_name, run_date, metric, value, threshold, status (PASS / WARN / FAIL), checked_at
# MAGIC
# MAGIC | チェック | 内容 |
# MAGIC |---|---|
# MAGIC | 件数の整合 | Bronze → Silver の件数差が、重複排除した件数と一致するか |
# MAGIC | 主キーの一意性 | silver.pos の txn_id に重複がないか |
# MAGIC | null | 必須列（store_id、biz_date、amount）に null がないか |
# MAGIC | 値の範囲 | amount が負でないか、biz_date が対象期間に入っているか |
# MAGIC | 参照の整合 | store_id と payment_method_id がマスタに存在するか |
# MAGIC | 検知率 | 注入した異常のうち何％を Gold で検知できたか |
# MAGIC | 鮮度 | 対象日のデータが到着しているか |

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

# TODO: チェックを関数にし、結果を DataFrame にまとめて quality_log に追記する

# COMMAND ----------

# MAGIC %md
# MAGIC ## 結果の確認（FAIL があればジョブを失敗させる）

# COMMAND ----------

# TODO
