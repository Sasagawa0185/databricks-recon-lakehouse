# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Bronze 取込（Week 1）
# MAGIC
# MAGIC - Volume の生成データを、そのまま Delta テーブルに追記する（加工しない）
# MAGIC - 取込日時 `_ingested_at` とソースファイル名 `_source_file`（`_metadata.file_path`）を付ける
# MAGIC - 到着日 `batch_date` はフォルダ名（`batch_date=YYYY-MM-DD`）から取る
# MAGIC - 増分取込：Auto Loader（`cloudFiles`、`trigger(availableNow=True)`）。取り込み済みのファイルはチェックポイントで覚えているので、
# MAGIC   何度実行しても新しいファイルだけが入る（`run_date` は使わない）
# MAGIC
# MAGIC | 出力テーブル | 入力 |
# MAGIC |---|---|
# MAGIC | `bronze.pos_raw` | `{LANDING_PATH}/pos/` |
# MAGIC | `bronze.vendor_raw` | `{LANDING_PATH}/vendor/` |
# MAGIC | `bronze.ledger_raw` | `{LANDING_PATH}/ledger/` |

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

from pyspark.sql.types import (StructType, StructField, StringType, IntegerType, LongType,
                               DateType, TimestampType, BooleanType)

# スキーマは 01 の書き出しと合わせる。batch_date はフォルダ名なのでファイルの中にはない
SCHEMAS = {
    "pos": StructType([
        StructField("txn_id", StringType()),
        StructField("store_id", IntegerType()),
        StructField("payment_method_id", IntegerType()),
        StructField("txn_ts", TimestampType()),
        StructField("biz_date", DateType()),
        StructField("quantity", IntegerType()),
        StructField("unit_price", IntegerType()),
        StructField("amount", IntegerType()),
        StructField("is_correction", BooleanType()),
    ]),
    "vendor": StructType([
        StructField("settlement_id", StringType()),
        StructField("txn_id", StringType()),
        StructField("vendor_id", StringType()),
        StructField("store_id", IntegerType()),
        StructField("payment_method_id", IntegerType()),
        StructField("biz_date", DateType()),
        StructField("settled_date", DateType()),
        StructField("gross_amount", IntegerType()),
        StructField("fee_amount", IntegerType()),
        StructField("net_amount", IntegerType()),
    ]),
    "ledger": StructType([
        StructField("store_id", IntegerType()),
        StructField("biz_date", DateType()),
        StructField("booked_amount", LongType()),
        StructField("booked_at", TimestampType()),
    ]),
}

def ingest(source: str):
    target = tbl(SCHEMA_BRONZE, f"{source}_raw")
    query = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .schema(SCHEMAS[source])
        .load(f"{LANDING_PATH}/{source}")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("batch_date",
                    F.regexp_extract(F.col("_source_file"), r"batch_date=(\d{4}-\d{2}-\d{2})", 1).cast("date"))
        .writeStream
        .option("checkpointLocation", f"{CHECKPOINT_PATH}/{source}")
        .trigger(availableNow=True)
        .toTable(target)
    )
    query.awaitTermination()
    print(f"{target}: 取込完了")

for source in SCHEMAS:
    ingest(source)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 確認：件数とソースファイルの数
# MAGIC 同じ batch_date が2回取り込まれていないか（rows が 01 の確認と同じか）を見る

# COMMAND ----------

for source in SCHEMAS:
    print(f"== bronze.{source}_raw")
    display(spark.table(tbl(SCHEMA_BRONZE, f"{source}_raw"))
            .groupBy("batch_date")
            .agg(F.count("*").alias("rows"),
                 F.countDistinct("_source_file").alias("files"),
                 F.max("_ingested_at").alias("last_ingested_at"))
            .orderBy("batch_date"))
