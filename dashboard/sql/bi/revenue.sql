-- Revenue reconciliation 2026-11-25: revenue source table, both date bases.
SELECT ga4_date, ict_date, event_name, revenue_type, ad_format, ad_unit, product_id, is_subscription, SUM(events) events, SUM(revenue_usd) revenue_usd FROM `tube-hub-video-downloader.vm_analytics.bi_revenue_day` WHERE ga4_date >= DATE_SUB(CURRENT_DATE('Asia/Ho_Chi_Minh'), INTERVAL 180 DAY) GROUP BY 1,2,3,4,5,6,7,8
