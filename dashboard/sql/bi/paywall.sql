-- Paywall & Checkout funnel materialized table (read-only).
SELECT * EXCEPT(generated_at, sku_impressions, entry_clicks, impression_users, click_users),
  COALESCE(sku_impressions, 0) AS sku_impressions,
  COALESCE(entry_clicks, 0) AS entry_clicks,
  COALESCE(impression_users, 0) AS impression_users,
  COALESCE(click_users, 0) AS click_users
FROM `tube-hub-video-downloader.vm_analytics.bi_paywall_funnel_day`
WHERE activity_date >= GREATEST(DATE '2026-12-13', DATE_SUB(CURRENT_DATE('Asia/Ho_Chi_Minh'), INTERVAL 180 DAY))
ORDER BY activity_date DESC, impressions DESC, sku_impressions DESC, purchase_starts DESC
