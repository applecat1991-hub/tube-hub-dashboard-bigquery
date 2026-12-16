-- CR-2026-10-26-03 / LOCKED-V1.1
-- R4 DATA SOURCE: first-three-day cumulative funnel from existing D3 feature snapshots.
-- Counts are nested reachability stages, not proven event ordering.
-- This is extract-success (not browser-open reach) followed by download-success.
-- No raw event rescan required; D3 cohort must be within GA4 watermark.
WITH watermark AS (
  SELECT finalized_through_date AS data_through
  FROM (
  SELECT finalized_through_date
  FROM (
    SELECT finalized_through_date, status
    FROM `tube-hub-video-downloader.vm_analytics.data_quality_audit`
    ORDER BY audited_at DESC, finalized_through_date DESC
    LIMIT 1
  ) latest_audit
  WHERE status = 'PASS' AND finalized_through_date IS NOT NULL
)
),
features AS (
  SELECT
    f.logical_user_id, f.install_date,
    COALESCE(f.first_open_events_to_date, 0) > 0 AS opened,
    COALESCE(f.sessions_to_date, 0) > 0 AS session,
    COALESCE(f.extracts_to_date, 0) > 0 AS extracted,
    COALESCE(f.downloads_to_date, 0) > 0 AS downloaded
  FROM `tube-hub-video-downloader.vm_analytics.user_feature_snapshots` f
  CROSS JOIN watermark w
  WHERE f.snapshot_age_day = 3
    AND f.snapshot_date = DATE_ADD(f.install_date, INTERVAL 3 DAY)
    AND f.install_date >= DATE '2026-12-13'
    AND f.snapshot_date <= w.data_through
),
cohorts AS (
  SELECT
    install_date,
    COUNT(DISTINCT logical_user_id) AS cohort_users_d3_mature,
    COUNTIF(opened) AS step_first_open,
    COUNTIF(opened AND session) AS step_foreground_session,
    COUNTIF(opened AND session AND extracted) AS step_extract_success,
    COUNTIF(opened AND session AND extracted AND downloaded) AS step_download_success
  FROM features
  GROUP BY install_date
)
SELECT *,
  SAFE_DIVIDE(step_download_success, step_first_open) AS download_per_first_open,
  'D0_TO_D3_SNAPSHOT / NESTED / NO_SEQUENCE_PROOF' AS funnel_scope
FROM cohorts
ORDER BY install_date DESC;
