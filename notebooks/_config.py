# Databricks notebook source
# MAGIC %md
# MAGIC # 共通設定
# MAGIC 各ノートブックの先頭で `%run ./_config` を実行して読み込む。

# COMMAND ----------

from datetime import date, timedelta

CATALOG = "recon"
SCHEMA_BRONZE = "bronze"
SCHEMA_SILVER = "silver"
SCHEMA_GOLD = "gold"
VOLUME = "landing"
LANDING_PATH = f"/Volumes/{CATALOG}/{SCHEMA_BRONZE}/{VOLUME}"

# 業務ルール
N_STORES = 300
N_PAYMENT_METHODS = 8
N_DAYS = 90
ANOMALY_THRESHOLD_YEN = 100_000  # 10万円超の差異は異常フラグ
SEED = 42  # 再現性のためにシードを固定する

# 異常の注入率
INJECTION_RATES = {
    "amount_tamper": 0.001,      # 金額の改変
    "vendor_missing": 0.0005,    # ベンダー明細の欠落
    "duplicate": 0.0003,         # 重複送信
    "late_arrival": 0.01,        # 遅延到着（翌日以降に届く）
    "correction": 0.0005,        # 後日の金額訂正
}

# データ規模（scale ウィジェットで切り替える）
SCALE_ROWS = {
    "small": 1_000_000,    # 開発中の反復用
    "full": 27_000_000,    # 90日分のフル規模（目標）
}

# COMMAND ----------

dbutils.widgets.text("run_date", (date.today() - timedelta(days=1)).isoformat(), "対象日 (YYYY-MM-DD)")
dbutils.widgets.dropdown("scale", "small", list(SCALE_ROWS.keys()), "データ規模")

RUN_DATE = dbutils.widgets.get("run_date")
SCALE = dbutils.widgets.get("scale")

def tbl(schema: str, name: str) -> str:
    """3階層のテーブル名を返す。"""
    return f"{CATALOG}.{schema}.{name}"

print(f"CATALOG={CATALOG}  RUN_DATE={RUN_DATE}  SCALE={SCALE} ({SCALE_ROWS[SCALE]:,} rows)")
