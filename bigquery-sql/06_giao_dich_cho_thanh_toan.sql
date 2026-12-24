-- Purchases that Google Play reported to GA4 although the buyer had not paid yet ("pending": cash or slow payment methods).
-- GA4 logs them as in_app_purchase, so they count as revenue until they are taken out. Own table, own schedule:
-- nothing in the existing nightly refresh reads or waits for this.
-- Rule: the app reported PENDING for the same user and product within 10 minutes, and no SUCCESS before the next purchase event.
-- Checked 2026-12-24: buyers matched by this rule went on seeing many ads (about 12 per session), other buyers almost none.
-- Second table, bi_pending_orders: EVERY order still waiting for payment, for watching only. Most of them never reach
-- in_app_purchase, and the app does not record their price, so that part is estimated from the product's average price.
CREATE OR REPLACE PROCEDURE `tube-hub-video-downloader`.vm_analytics.sp_iap_pending_v1(p_days INT64)
OPTIONS(strict_mode=false)
BEGIN
  DECLARE d0 DATE DEFAULT DATE_SUB(CURRENT_DATE('Asia/Ho_Chi_Minh'), INTERVAL p_days DAY);
  CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.bi_iap_pending` (
    report_date DATE, product_id STRING, is_subscription BOOL, purchases INT64, amount_usd FLOAT64, updated_at TIMESTAMP);
  CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.bi_pending_orders` (
    report_date DATE, product_id STRING, orders INT64, amount_usd FLOAT64, estimated_usd FLOAT64, orders_without_price INT64, updated_at TIMESTAMP);
  IF NOT EXISTS (SELECT 1 FROM `tube-hub-video-downloader.analytics_563743979.__TABLES__` WHERE REGEXP_CONTAINS(table_id, r'^events_[0-9]{8}$')) THEN
    SELECT 'WAITING_GA4_TABLE' AS status;
    RETURN;
  END IF;

  IF NOT EXISTS (SELECT 1 FROM `tube-hub-video-downloader.vm_analytics.INFORMATION_SCHEMA.TABLES` WHERE table_name = 'bi_iap_day') THEN
    SELECT 'WAITING_FIRST_NIGHTLY_REFRESH' AS status;
    RETURN;
  END IF;

  CREATE TEMP TABLE iap_ev AS
  SELECT user_pseudo_id AS uid, event_timestamp AS ts, event_name, event_value_in_usd AS usd,
    (SELECT value.string_value FROM UNNEST(event_params) WHERE key = 'product_id') AS product_id,
    UPPER((SELECT value.string_value FROM UNNEST(event_params) WHERE key = 'result')) AS result,
    COALESCE((SELECT value.int_value FROM UNNEST(event_params) WHERE key = 'subscription'), 0) = 1 AS is_sub
  FROM `tube-hub-video-downloader.analytics_563743979.events_*`
  WHERE REGEXP_CONTAINS(_TABLE_SUFFIX, r'^[0-9]{8}$')
    AND _TABLE_SUFFIX >= FORMAT_DATE('%Y%m%d', DATE_SUB(d0, INTERVAL 8 DAY))   -- 7 days more, to recognise repeated attempts
    AND event_name IN ('in_app_purchase', 'purchase_result');

  CREATE TEMP TABLE iap_unpaid AS
  WITH p AS (
    SELECT *, LEAD(ts) OVER (PARTITION BY uid, product_id ORDER BY ts) AS next_ts
    FROM iap_ev WHERE event_name = 'in_app_purchase')
  SELECT p.uid, p.ts, p.product_id, ANY_VALUE(p.is_sub) AS is_sub, ANY_VALUE(p.usd) AS usd
  FROM p JOIN iap_ev r
    ON r.uid = p.uid AND r.product_id = p.product_id AND r.event_name = 'purchase_result'
  GROUP BY p.uid, p.ts, p.product_id
  HAVING COUNTIF(r.result = 'PENDING' AND ABS(r.ts - p.ts) <= 600000000) > 0
     AND COUNTIF(r.result = 'SUCCESS' AND r.ts >= p.ts - 600000000 AND (p.next_ts IS NULL OR r.ts < p.next_ts - 600000000)) = 0;

  CREATE TEMP TABLE waiting AS
  WITH price AS (
    SELECT product_id, SAFE_DIVIDE(SUM(iap_revenue_usd), SUM(iap_events)) AS usd
    FROM `tube-hub-video-downloader.vm_analytics.bi_iap_day` WHERE iap_events > 0 GROUP BY 1),
  attempts AS (   -- one row per moment the buyer was told "pending"; the priced GA4 event wins over the app's own report
    SELECT uid, product_id, ts, usd FROM iap_unpaid
    UNION ALL
    SELECT r.uid, r.product_id, r.ts, NULL FROM iap_ev r
    LEFT JOIN iap_ev x ON x.uid = r.uid AND x.product_id = r.product_id AND x.event_name = 'in_app_purchase' AND ABS(x.ts - r.ts) <= 600000000
    WHERE r.event_name = 'purchase_result' AND r.result = 'PENDING' AND x.uid IS NULL),
  paid AS (
    SELECT x.uid, x.product_id, x.ts FROM iap_ev x
    LEFT JOIN iap_unpaid u ON u.uid = x.uid AND u.product_id = x.product_id AND u.ts = x.ts AND x.event_name = 'in_app_purchase'
    WHERE x.result = 'SUCCESS' OR (x.event_name = 'in_app_purchase' AND u.uid IS NULL)),
  still_open AS (   -- paid afterwards (SUCCESS, or a purchase event that is not itself unpaid): not waiting any more
    SELECT a.uid, a.product_id, a.ts, ANY_VALUE(a.usd) AS usd
    FROM attempts a
    LEFT JOIN paid x ON x.uid = a.uid AND x.product_id = a.product_id AND x.ts > a.ts - 600000000
    GROUP BY 1, 2, 3 HAVING COUNT(x.uid) = 0),
  first_only AS (   -- the same buyer trying the same product again within 7 days is one order
    SELECT *, LAG(ts) OVER (PARTITION BY uid, product_id ORDER BY ts) AS previous_ts FROM still_open)
  SELECT DATE(TIMESTAMP_MICROS(f.ts), 'Asia/Ho_Chi_Minh') AS report_date, f.product_id, f.usd, IF(f.usd IS NULL, p.usd, NULL) AS guess
  FROM first_only f LEFT JOIN price p USING (product_id)
  WHERE f.usd IS NOT NULL OR f.previous_ts IS NULL OR f.ts - f.previous_ts > 7 * 86400000000;

  BEGIN TRANSACTION;
  DELETE FROM `tube-hub-video-downloader.vm_analytics.bi_pending_orders` WHERE report_date >= d0;
  INSERT INTO `tube-hub-video-downloader.vm_analytics.bi_pending_orders`
  SELECT report_date, product_id, COUNT(*), SUM(COALESCE(usd, guess, 0)), SUM(COALESCE(guess, 0)), COUNTIF(usd IS NULL AND guess IS NULL), CURRENT_TIMESTAMP()
  FROM waiting WHERE report_date >= d0 GROUP BY 1, 2;
  DELETE FROM `tube-hub-video-downloader.vm_analytics.bi_iap_pending` WHERE report_date >= d0;
  INSERT INTO `tube-hub-video-downloader.vm_analytics.bi_iap_pending`
  SELECT DATE(TIMESTAMP_MICROS(ts), 'Asia/Ho_Chi_Minh'), product_id, is_sub, COUNT(*), SUM(usd), CURRENT_TIMESTAMP()
  FROM iap_unpaid WHERE DATE(TIMESTAMP_MICROS(ts), 'Asia/Ho_Chi_Minh') >= d0 GROUP BY 1, 2, 3;
  COMMIT TRANSACTION;
  SELECT 'OK' AS status, COUNT(*) AS rows_total, SUM(purchases) AS purchases, ROUND(SUM(amount_usd), 2) AS usd,
    (SELECT AS STRUCT SUM(orders) AS orders, ROUND(SUM(amount_usd), 2) AS usd, ROUND(SUM(estimated_usd), 2) AS estimated, SUM(orders_without_price) AS no_price
     FROM `tube-hub-video-downloader.vm_analytics.bi_pending_orders`) AS all_waiting
  FROM `tube-hub-video-downloader.vm_analytics.bi_iap_pending`;
END;
