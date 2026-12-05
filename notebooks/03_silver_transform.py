# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Silver 整形（Week 1〜2）
# MAGIC
# MAGIC - 型付けと標準化
# MAGIC - 重複排除（pos は txn_id、vendor は settlement_id）
# MAGIC - 訂正データを MERGE で反映する（`is_correction = true` のレコードで金額を更新）
# MAGIC - Liquid Clustering：`CLUSTER BY (biz_date, store_id)`
# MAGIC - 品質チェックの結果を `silver.quality_log` に記録する（詳しいチェックは 05）
# MAGIC - `run_date` を指定すると、その日のデータだけを処理する（再実行しても結果が変わらないようにする）

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. テーブルの定義（初回のみ）

# COMMAND ----------

# TODO: CREATE TABLE IF NOT EXISTS ... CLUSTER BY (biz_date, store_id)、列コメントを付ける

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. silver.pos：重複排除と MERGE

# COMMAND ----------

# TODO

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. silver.vendor

# COMMAND ----------

# TODO

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. silver.ledger

# COMMAND ----------

# TODO

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. 確認：件数が想定と一致するか、訂正の前後（`DESCRIBE HISTORY`、`VERSION AS OF`）

# COMMAND ----------

# TODO
