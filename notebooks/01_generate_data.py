# Databricks notebook source
# MAGIC %md
# MAGIC # 01 合成データ生成（Week 1）
# MAGIC
# MAGIC - 外部からはダウンロードしない。Spark の関数（`range`、`rand(seed)` など）でノートブックの中で生成する
# MAGIC - 再現性のため、シードを固定する（`SEED`）
# MAGIC - Free Edition のクォータ対策として、フル規模は日付ごとのバッチに分けて生成する
# MAGIC
# MAGIC | 出力 | 置き場所 |
# MAGIC |---|---|
# MAGIC | POS売上明細 | `{LANDING_PATH}/pos/biz_date=YYYY-MM-DD/` |
# MAGIC | 決済ベンダー明細 | `{LANDING_PATH}/vendor/...` |
# MAGIC | 会計売上台帳 | `{LANDING_PATH}/ledger/...` |
# MAGIC | 店舗マスタ、決済手段マスタ | `silver.store_master`、`silver.payment_method_master` |

# COMMAND ----------

# MAGIC %run ./_config

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. マスタ（店舗 300、決済手段 8）

# COMMAND ----------

# TODO: store_master（store_id, store_name, region, open_date）
# TODO: payment_method_master（payment_method_id, name, vendor_id）

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. POS売上明細（正常データ）
# MAGIC 店舗 × 決済手段 × 取引単位。列：txn_id, store_id, payment_method_id, txn_ts, biz_date, amount, is_correction

# COMMAND ----------

# TODO: spark.range(n) を元に、rand(SEED) で店舗・決済手段・時刻・金額を割り当てる

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. 決済ベンダー明細
# MAGIC POS から作る。手数料を付け、精算日をずらす

# COMMAND ----------

# TODO: gross_amount = amount、fee_amount = 決済手段ごとの手数料率、settled_date = biz_date + n日

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. 会計売上台帳
# MAGIC POS を店舗 × 日付で集計して作る（300店舗 × 90日 = 27,000件）

# COMMAND ----------

# TODO

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. 異常の注入（`INJECTION_RATES`）
# MAGIC
# MAGIC | パターン | 注入率 | 実装方針 |
# MAGIC |---|---|---|
# MAGIC | 金額の改変 | 0.1% | ベンダー側の金額をずらす |
# MAGIC | ベンダー明細の欠落 | 0.05% | ベンダー側からレコードを除く |
# MAGIC | 重複送信 | 0.03% | POS 側でレコードを複製する |
# MAGIC | 遅延到着 | 1% | 翌日以降のバッチに入れる |
# MAGIC | 訂正データ | 0.05% | 後日のバッチに is_correction=true で金額を変えたレコードを入れる |
# MAGIC
# MAGIC 検証用に、注入した内容を正解ラベルとして `silver.injected_anomalies` に保存する（検知率を確かめるため）

# COMMAND ----------

# TODO

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Volume への書き出し
# MAGIC `run_date` のバッチを Parquet（または JSON）で書き出す

# COMMAND ----------

# TODO

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. 確認（件数、注入率）

# COMMAND ----------

# TODO
