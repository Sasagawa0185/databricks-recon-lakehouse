# Databricks notebook source
# MAGIC %md
# MAGIC # 共通設定
# MAGIC 各ノートブックの先頭で `%run ./_config` を実行して読み込む。
# MAGIC 処理範囲を使うノートブック（01、03、04、05）は、その前のセルでウィジェットを作る。
# MAGIC
# MAGIC 処理する範囲は「バッチの到着日」で決める：`run_date - n_days + 1` 〜 `run_date`
# MAGIC - 日次実行：`n_days = 1`（`run_date` の既定は前日）
# MAGIC - 初回の一括実行：例 `run_date = 2026-10-10`、`n_days = 10`（small なら約11万件）
# MAGIC - フル期間：`run_date = 2026-12-29`、`n_days = 90`（small で約100万件、full で約2,700万件）

# COMMAND ----------

from datetime import date, timedelta
from pyspark.sql import functions as F

CATALOG = "recon"
SCHEMA_BRONZE = "bronze"
SCHEMA_SILVER = "silver"
SCHEMA_GOLD = "gold"
VOLUME = "landing"
LANDING_PATH = f"/Volumes/{CATALOG}/{SCHEMA_BRONZE}/{VOLUME}"
CHECKPOINT_PATH = f"{LANDING_PATH}/_checkpoints"  # Auto Loader のチェックポイント

# 業務ルール
N_STORES = 300
N_PAYMENT_METHODS = 8
N_DAYS = 90
START_DATE = date(2026, 10, 1)  # 合成データの業務日の初日。ここから N_DAYS 日分をフル規模とする
ANOMALY_THRESHOLD_YEN = 100_000  # 10万円超の差異は異常フラグ
SEED = 42  # 再現性のためにシードを固定する

# 異常の注入
# - ベンダー側の差異（改変・桁誤り・欠落）は ANOMALY_STORE_COUNT 店舗だけに入れる（「月30店舗くらいに差異」の想定）
#   注入率は全体での率。対象店舗の中では 率 ÷ (30/300) で入れる
# - POS 側の運用上の異常（重複・遅延・訂正）は全店舗に入れる。パイプラインで解消されるもの
ANOMALY_STORE_COUNT = 30
LATE_DAYS = 1               # 遅延到着は業務日の翌日のバッチに入る
CORRECTION_DELAY_DAYS = 3   # 訂正データは業務日の3日後のバッチに入る
INJECTION_RATES = {
    "amount_tamper": 0.001,      # 金額の改変（ベンダー側の金額が1〜10%ずれる）
    "digit_error": 0.00005,      # 桁誤り（ベンダー側の金額が10倍）。10万円超の差異はおもにこれで出る
    "vendor_missing": 0.0005,    # ベンダー明細の欠落
    "duplicate": 0.0003,         # 重複送信（POS 側で同じ行が2回届く）
    "late_arrival": 0.01,        # 遅延到着（翌日のバッチに届く）
    "correction": 0.0005,        # 後日の金額訂正（POS の入力ミスを、後日のバッチで正しい金額に直す）
}

# データ規模（scale ウィジェットで切り替える）。N_DAYS 日分の合計件数
SCALE_ROWS = {
    "small": 1_000_000,    # 開発中の反復用
    "full": 27_000_000,    # 90日分のフル規模（目標）
}

# COMMAND ----------

# ウィジェット（run_date / n_days / scale）は、各ノートブックの先頭のセルで作る。
# %run で読み込んだ先で作ると、新しいノートブック画面の Parameters パネルに出ないため。
# ここでは値を読むだけにし、ウィジェットがないノートブック（00、02）では既定値を使う。
_missing_params = []  # ウィジェットがなく既定値を使ったパラメータ

def get_param(name: str, default: str) -> str:
    try:
        return dbutils.widgets.get(name)
    except Exception:  # ウィジェットがない
        _missing_params.append(name)
        return default

RUN_DATE = get_param("run_date", (date.today() - timedelta(days=1)).isoformat())
N_RUN_DAYS = int(get_param("n_days", "1"))
SCALE = get_param("scale", "small")

RUN_END = date.fromisoformat(RUN_DATE)
RUN_START = RUN_END - timedelta(days=N_RUN_DAYS - 1)
RUN_DATES = [RUN_START + timedelta(days=i) for i in range(N_RUN_DAYS)]
ROWS_PER_DAY = SCALE_ROWS[SCALE] // N_DAYS

assert N_RUN_DAYS >= 1, "n_days は1以上にする"
assert RUN_START >= START_DATE, f"処理範囲の初日 {RUN_START} が START_DATE {START_DATE} より前になっている"

def tbl(schema: str, name: str) -> str:
    """3階層のテーブル名を返す。"""
    return f"{CATALOG}.{schema}.{name}"

def hash_uniform(col, salt: int):
    """列の値から決定的に [0,1) の一様乱数を作る。

    F.rand(seed) はパーティション構成や行の順番で値が変わる。生成した DataFrame は
    キャッシュせず、POS・ベンダー・台帳・正解ラベルの書き出しで何度も計算し直すので、
    同じ取引で金額や店舗が食い違わないように xxhash64(値, seed) で作る。
    """
    return F.pmod(F.xxhash64(col, F.lit(SEED + salt)), F.lit(1_000_000)) / 1_000_000.0

if _missing_params:
    # 00、02 など処理範囲を使わないノートブック。既定値の範囲を表示すると紛らわしいので出さない
    print(f"CATALOG={CATALOG}  （ウィジェットなし：このノートブックは処理範囲を使わない）")
else:
    print(f"CATALOG={CATALOG}  RUN={RUN_START}〜{RUN_END}（{N_RUN_DAYS}日）  "
          f"SCALE={SCALE}（{SCALE_ROWS[SCALE]:,}件 / {N_DAYS}日 = {ROWS_PER_DAY:,}件/日）")
