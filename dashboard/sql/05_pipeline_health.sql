-- CR-2026-10-26-03 / LOCKED-V1.1
-- R4 DATA SOURCE: technical pipeline health (private technical tab).
-- Live read-only summary for last 14 calendar days; per-run GA4 audit timestamp where available.
WITH jobs AS (
  SELECT
    run_day_ict, job_id, start_time, end_time, state, job_error, row_no
  FROM `tube-hub-video-downloader.vm_analytics.bi_pipeline_jobs_14d`
),
audit AS (
  SELECT
    DATE(audited_at, 'Asia/Ho_Chi_Minh') AS run_day_ict,
    audited_at, finalized_through_date, measurement_valid_through,
    data_lag_days, status, error_count,
    ROW_NUMBER() OVER (
      PARTITION BY DATE(audited_at, 'Asia/Ho_Chi_Minh')
      ORDER BY audited_at DESC
    ) AS row_no
  FROM `tube-hub-video-downloader.vm_analytics.data_quality_audit`
  WHERE audited_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 14 DAY)
),
score_batches AS (
  SELECT
    DATE(scored_at, 'Asia/Ho_Chi_Minh') AS run_day_ict,
    COUNT(*) AS new_shadow_scores,
    COUNTIF(DATE(scored_at, 'Asia/Ho_Chi_Minh') >= d7_date) AS retrospective_scores,
    COUNTIF(retention_score IS NULL OR IS_NAN(retention_score)
            OR retention_score < 0 OR retention_score > 1) AS invalid_scores
  FROM `tube-hub-video-downloader.vm_analytics.d7_shadow_predictions_v1`
  WHERE scored_at >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 14 DAY)
  GROUP BY run_day_ict
)
SELECT
  j.run_day_ict, j.job_id,
  j.state AS job_state, j.job_error,
  j.start_time, j.end_time,
  a.audited_at, a.finalized_through_date AS ga4_data_through,
  a.measurement_valid_through, a.data_lag_days,
  a.status AS data_quality_status, a.error_count AS data_quality_errors,
  s.new_shadow_scores, s.retrospective_scores, s.invalid_scores,
  'D7_CLOSED / DAILY_SHADOW_SCORING_STOPPED_2026-11-25' AS ml_operating_status,
  'ANDROID_EXPOSURE_NOT_VERIFIED' AS android_runtime_status,
  CASE
    WHEN j.state != 'DONE' OR j.job_error IS NOT NULL THEN 'JOB_FAILED'
    WHEN a.audited_at IS NULL THEN 'AUDIT_NOT_RETAINED'
    WHEN a.status != 'PASS' OR a.error_count > 0 THEN 'DATA_QUALITY_FAILED'
    WHEN s.invalid_scores > 0 THEN 'INVALID_SCORES'
    ELSE 'TECHNICAL_PASS_NOT_ML_APPROVAL'
  END AS technical_status
FROM jobs j
LEFT JOIN audit a ON a.run_day_ict = j.run_day_ict AND a.row_no = 1
LEFT JOIN score_batches s ON s.run_day_ict = j.run_day_ict
WHERE j.row_no = 1
ORDER BY j.run_day_ict DESC;
