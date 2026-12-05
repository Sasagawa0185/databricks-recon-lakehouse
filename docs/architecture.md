# アーキテクチャと設計判断

## 1. 業務シナリオ（架空）

全国300店舗の小売チェーンで、POS売上・決済ベンダー明細・会計売上台帳の3つが一致しているかを日次で突合し、差異を経理担当にレポートする。

運用ルール（実務の運用パターンを再現したもの）：
- 月次でおよそ30店舗に差異が出る想定
- **10万円を超える差異は、レポートを出す前に原因を調査する** → 異常フラグを付ける

## 2. データモデル

### Bronze（取込：加工しない）
| テーブル | 主な列 |
|---|---|
| `bronze.pos_raw` | txn_id, store_id, payment_method_id, txn_ts, biz_date, amount, is_correction, _ingested_at, _source_file |
| `bronze.vendor_raw` | settlement_id, txn_id, vendor_id, store_id, payment_method_id, biz_date, settled_date, gross_amount, fee_amount, net_amount, _ingested_at, _source_file |
| `bronze.ledger_raw` | store_id, biz_date, booked_amount, booked_at, _ingested_at, _source_file |

### Silver（整形）
| テーブル | 処理 | クラスタリング |
|---|---|---|
| `silver.pos` | 型付け、txn_id での重複排除、訂正データの MERGE | biz_date, store_id |
| `silver.vendor` | 型付け、settlement_id での重複排除 | biz_date, store_id |
| `silver.ledger` | 型付け、(store_id, biz_date) で最新を採用 | biz_date, store_id |
| `silver.quality_log` | 品質チェックの結果（チェック名、対象日、件数、結果） | - |

### Gold（突合・提供）
| テーブル | 内容 |
|---|---|
| `gold.recon_result` | 突合結果。分類は MATCH / AMOUNT_DIFF / MISSING_VENDOR / MISSING_POS / DUPLICATE。`is_anomaly`（差異の絶対値が10万円超） |
| `gold.diff_summary` | 日次・店舗別の差異件数と差異金額 |
| `gold.store_diff_report` | 店舗担当者向けのビュー（列を制限） |

### マスタ
| テーブル | 内容 |
|---|---|
| `silver.store_master` | 300店舗：store_id, store_name, region, open_date |
| `silver.payment_method_master` | 8種：payment_method_id, name, vendor_id |

## 3. 突合の粒度

- **POS ↔ ベンダー**：明細レベル（txn_id）、または「店舗 × 日付 × 決済手段」の集計レベル
- **POS ↔ 台帳**：「店舗 × 日付」の集計レベル（台帳には決済手段の内訳がないため）
- ベンダー側の金額は `gross_amount`（手数料を引く前）で比べる。手数料は別の列で確認する

> TODO：手数料をどう扱うかを最終決定し、理由を書く

## 4. 設計判断とトレードオフ

| 論点 | 採用 | 代替案 | 理由とトレードオフ |
|---|---|---|---|
| 突合方式 | TODO（性能検証の結果で決める） | 明細の直接結合 / 事前集計してから結合 | 集計すると速いが、どの明細がずれたかは追加で調べる必要がある。精度と性能の比較は `results/performance.md` |
| 重複排除 | Silver で実施 | Bronze で実施 | Bronze は生データを残し、監査と再処理に使う |
| 訂正の反映 | MERGE と Time Travel | 上書き | 訂正前後の追跡ができ、監査の証跡になる |
| データ配置 | Liquid Clustering（biz_date, store_id） | パーティション | 小〜中規模でファイルが細かく分かれすぎない。キーを後から変えられる |
| 再実行 | run_date パラメータで対象日を指定 | 全件を再処理 | 遅延・訂正データの到着に対応できる。冪等性を確保する |

## 5. ガバナンス（Unity Catalog）

- テーブルと列にコメントを付ける。タグ（例：`pii=false`、`layer=gold`）を付ける
- リネージで Bronze → Gold の流れを確認する
- `gold.store_diff_report` は店舗担当者のグループにだけ SELECT を付与する。原価や手数料の列は見せない

> TODO：Free Edition でグループや権限をどこまで試せたかを記録する

## 6. オーケストレーション（Lakeflow Jobs）

```
generate_and_ingest ─> silver_transform ─> gold_reconcile ─> quality_checks
```
- ジョブパラメータ：`run_date`（既定は前日）、`scale`
- バックフィル：`run_date` を指定して再実行する
- Free Edition の制約（同時タスクは最大5つ）に合わせ、タスクは直列にする

## 7. Free Edition と本番の違い

| 観点 | Free Edition（今回） | 本番で追加すべきこと |
|---|---|---|
| コンピュート | サーバーレスのみ。日次クォータあり | ワークロード別のサイジング、クラスタポリシー |
| ネットワーク | 外部アクセスに制限あり | PrivateLink、VPC 設計 |
| 認証 | 個人アカウント | SSO、SCIM、サービスプリンシパル |
| デプロイ | 手動、Git フォルダ | Asset Bundles と CI/CD、環境の分離（dev/stg/prod） |
| 監視 | 手動確認 | ジョブ失敗時の通知、データ品質アラート、システムテーブルでのコスト監視 |

## 8. Phase 2（任意）

差異の特徴量（金額、時刻、決済手段、店舗）から、scikit-learn で異常検知スコアを付け、ルールベースのフラグと比べる。実験は MLflow に記録する。
