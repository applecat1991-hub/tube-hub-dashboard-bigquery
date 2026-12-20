-- VM R4 / LOCKED-V1.1 / Daily Overview + Ad Exposure — TAKEOVER 2026-11-25
-- Reads the materialized BI layer (vm_analytics.bi_daily_kpi, built by sp_bi_refresh_v1).
-- Field-for-field parity verified against the previous SQL (v_event_semantic scan, ~12.85 GiB):
-- 35 dates x 17 fields, 0 mismatches (evidence/phase4). Same DAU/extract/download/install/ad semantics.
-- New: data_status distinguishes FINALIZED (<= last GA4 table - 3 days) from PROVISIONAL.
WITH k AS (
  SELECT *
  FROM `tube-hub-video-downloader.vm_analytics.bi_daily_kpi`
  WHERE report_date BETWEEN DATE_SUB(ga4_last_table_date, INTERVAL 179 DAY) AND ga4_last_table_date
)
SELECT
  report_date,
  ga4_last_table_date AS data_through,
  finalized_through,
  new_users, dau, extract_success, download_success,
  download_attempts AS normalized_download_result_events,
  download_success_rate AS normalized_download_success_rate,
  ad_impressions, ad_viewers, active_ad_viewers,
  sessions AS session_start_markers,
  ad_impressions_without_active_marker,
  SAFE_DIVIDE(ad_impressions, dau) AS ads_per_dau,
  SAFE_DIVIDE(ad_impressions, ad_viewers) AS ads_per_ad_viewer,
  SAFE_DIVIDE(ad_impressions, sessions) AS ads_per_session_marker,
  SAFE_DIVIDE(active_ad_viewers, dau) AS ad_viewer_rate,
  ad_bucket_0, ad_bucket_1_5, ad_bucket_6_10, ad_bucket_11_20, ad_bucket_21_30, ad_bucket_31_50, ad_bucket_50_plus,
  'AD_REVENUE_PAID_PRIMARY__FALLBACK_AD_IMPRESSION' AS ad_measurement_contract,
  'SESSION_START_EVENT_COUNT__NOT_DISTINCT_SESSION_ID' AS ad_session_contract,
  data_status,
  instrumentation_note,
  ROUND(AVG(dau) OVER (ORDER BY report_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS dau_moving_7_observed_dates,
  LAG(dau, 7) OVER (ORDER BY report_date) AS dau_7_observed_dates_prior
FROM k
ORDER BY report_date DESC;
