# Databricks notebook source
# MAGIC %md
# MAGIC # 00 セットアップ（Week 0）
# MAGIC カタログ `recon`、スキーマ（bronze / silver / gold）、Volume `landing` を作る。何度実行してもよい。

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG} COMMENT '売上リコンサイル個人検証（合成データのみ）'")
for schema, comment in [
    (SCHEMA_BRONZE, "取込レイヤー：生データをそのまま保持"),
    (SCHEMA_SILVER, "整形レイヤー：型付け・重複排除・訂正反映"),
    (SCHEMA_GOLD, "提供レイヤー：3者突合結果・差異サマリ"),
]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema} COMMENT '{comment}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA_BRONZE}.{VOLUME} COMMENT '合成データの置き場所'")

# COMMAND ----------

display(spark.sql(f"SHOW SCHEMAS IN {CATALOG}"))
display(spark.sql(f"SHOW VOLUMES IN {CATALOG}.{SCHEMA_BRONZE}"))
