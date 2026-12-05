-- ダッシュボード用のクエリ（Databricks SQL、SQL ウェアハウス 2X-Small を想定）
-- 経理担当が見る画面を想定する

-- 1. 差異件数の推移（日次）
-- TODO
-- SELECT biz_date, SUM(diff_count) AS diff_count, SUM(diff_amount) AS diff_amount
-- FROM recon.gold.diff_summary
-- GROUP BY biz_date ORDER BY biz_date;

-- 2. 店舗別の差異ランキング（期間を指定）
-- TODO

-- 3. 異常値（10万円超）の一覧
-- TODO
-- SELECT * FROM recon.gold.recon_result WHERE is_anomaly ORDER BY ABS(diff_amount) DESC;

-- 4. 分類別の件数（MATCH / AMOUNT_DIFF / MISSING_VENDOR / MISSING_POS / DUPLICATE）
-- TODO

-- 5. 品質チェックの結果（直近の実行）
-- TODO
