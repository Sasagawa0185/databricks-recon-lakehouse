# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Bronze 取込（Week 1）
# MAGIC
# MAGIC - Volume の生成データを、そのまま Delta テーブルに追記する（加工しない）
# MAGIC - 取込日時 `_ingested_at` とソースファイル名 `_source_file`（`_metadata.file_path`）を付ける
# MAGIC - 増分取込：Auto Loader（`cloudFiles`、`trigger(availableNow=True)`）または `COPY INTO`
# MAGIC
# MAGIC | 出力テーブル | 入力 |
# MAGIC |---|---|
# MAGIC | `bronze.pos_raw` | `{LANDING_PATH}/pos/` |
# MAGIC | `bronze.vendor_raw` | `{LANDING_PATH}/vendor/` |
# MAGIC | `bronze.ledger_raw` | `{LANDING_PATH}/ledger/` |

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

# TODO: ソースごとに取込処理を書く（チェックポイントは Volume の下に置く）

# COMMAND ----------

# MAGIC %md
# MAGIC ## 確認：件数とソースファイルの数

# COMMAND ----------

# TODO
