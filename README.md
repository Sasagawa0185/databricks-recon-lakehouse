# databricks-recon-lakehouse

売上リコンサイル（3者突合）データパイプラインを、Databricks Lakehouse 上で再構築する **個人検証プロジェクト** です。

> **正直ラベル**：データはすべて合成データです。実在の顧客データや業務データは一切使っていません。
> このプロジェクトは学習と検証が目的で、Databricks の実務経験ではありません。

## 概要

全国300店舗の小売チェーン（架空）を想定し、次の3つのデータが一致しているかを日次で突合します。差異を検知し、経理担当向けにレポートします。

- **POS売上明細**：店舗 × 決済手段（8種）× 取引単位
- **決済ベンダー明細**：精算ベース。手数料・遅延・欠落を含む
- **会計売上台帳**：本社計上ベース。日次・店舗別

10万円を超える差異には異常フラグを付けます。遅延到着や後日の訂正データは、再実行（バックフィル）とMERGEで解消します。

## 構成図

```
 [01 合成データ生成] ──> Volume (/Volumes/recon/bronze/landing)
            │
            ▼
 Bronze  bronze.pos_raw / vendor_raw / ledger_raw      取込日時とファイル名を付与し、加工しない
            │
            ▼
 Silver  silver.pos / vendor / ledger                  型付け・重複排除・訂正のMERGE・Liquid Clustering
         silver.quality_log                            品質チェックの結果
            │
            ▼
 Gold    gold.recon_result                             一致／金額差異／片側欠落／重複に分類し、10万円超にフラグ
         gold.diff_summary                             日次・店舗別の差異サマリ
         gold.store_diff_report (VIEW)                 店舗担当者向け（列を制限）
            │
            ▼
 Databricks SQL ダッシュボード（差異件数の推移、店舗別ランキング、異常値一覧）
```

オーケストレーション：Lakeflow Jobs で `生成・取込 → Silver → Gold → 品質レポート` を日次パラメータ付きで連結します。

## リポジトリ構成

| パス | 内容 |
|---|---|
| `docs/architecture.md` | 設計判断とトレードオフ |
| `docs/demo-script.md` | 15分デモの台本 |
| `notebooks/_config.py` | 共通設定（カタログ名、スキーマ名、パラメータ） |
| `notebooks/00_setup.py` | カタログ、スキーマ、Volume の作成 |
| `notebooks/01_generate_data.py` | 合成データの生成（異常の注入を含む） |
| `notebooks/02_bronze_ingest.py` | 取込 |
| `notebooks/03_silver_transform.py` | 整形、重複排除、MERGE |
| `notebooks/04_gold_reconcile.py` | 3者突合、異常フラグ |
| `notebooks/05_quality_checks.py` | 品質チェックと結果の記録 |
| `sql/dashboard_queries.sql` | ダッシュボード用のクエリ |
| `results/performance.md` | 性能検証の測定結果 |

## 実行環境

- Databricks Free Edition（サーバーレスのみ。Python と SQL）
- Unity Catalog：カタログ `recon`

## 実行手順

1. ワークスペースの Git フォルダとして、このリポジトリを取り込む
2. `notebooks/00_setup.py` を実行する
3. `01` から `05` を順に実行する。ウィジェットの `run_date` と `n_days` で処理する到着日の範囲（`run_date` から `n_days` 日遡る）、`scale` でデータ規模を指定する
   - 初回の例：`run_date = 2026-10-10`、`n_days = 10`、`scale = small`（約11万件）
   - フル期間：`run_date = 2026-12-29`、`n_days = 90`（small で約100万件、full で約2,700万件）
4. Lakeflow Jobs に登録して日次実行する（手順は `docs/architecture.md` に書く）

## 検証結果サマリ

> Week 3 に測定してから記入する。詳細は [results/performance.md](results/performance.md) を参照。

| 検証 | Before | After | 改善率 |
|---|---|---|---|
| 突合方式（明細直接結合 → 事前集計してから結合） | - | - | - |
| Liquid Clustering（なし → あり） | - | - | - |
| マスタ結合（通常 → ブロードキャスト） | - | - | - |

## デモ手順

[docs/demo-script.md](docs/demo-script.md) を参照。
