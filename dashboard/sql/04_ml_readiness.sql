-- CR-2026-10-26-03 / LOCKED-V1.1
-- R4 DATA SOURCE: approved gate snapshot, AS OF 2026-10-26, NOT live model registry.
-- No ML.PREDICT. NULL numeric forecast values intentional. 0/5 READY_SHADOW.
WITH targets AS (
 SELECT 'Retention' AS target, 'HOLD' AS readiness,
        'd7_retention_logreg_v1; retention_d1_d0_logreg_v2_c01; retention_d1_d0_first_action_logreg_v2_c02' AS known_models,
        'D7 calibration inferior to baseline; D1 models HOLD' AS rationale
 UNION ALL SELECT 'Churn', 'NOT_READY', 'd7_retention_logreg_v1 (proxy target only)',
        'Churn is nonreturn at defined horizon, NOT uninstall; D7 HOLD'
 UNION ALL SELECT 'Purchase', 'MODEL_NOT_AVAILABLE', CAST(NULL AS STRING),
        'No qualified purchase model; positive labels too sparse/stale for forecast'
 UNION ALL SELECT 'Engagement', 'NOT_READY', 'download_next_day_logreg_v1 (download, not full engagement)',
        'Download Next Day temporal TEST performance PASS but inference-as-of workflow remains HOLD'
 UNION ALL SELECT 'LTV', 'MODEL_NOT_AVAILABLE', CAST(NULL AS STRING),
        'Validated ad+IAP revenue label and LTV model unavailable'
)
SELECT
  DATE '2026-10-26' AS decision_asof_date,
  target, readiness, known_models, rationale,
  CAST(NULL AS FLOAT64) AS forecast_probability,
  CAST(NULL AS FLOAT64) AS forecast_ltv_usd,
  FALSE AS forecast_approved,
  'NO_LIVE_FORECAST / R3_BLOCKED' AS visibility_policy
FROM targets;
