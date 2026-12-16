-- CR-2026-10-26-03 / LOCKED-V1.1
-- R4 DATA SOURCE: Exact cohort retention, NOT cumulative.
-- Uses per-user maturity+observability from the existing cohort contract.
-- Denominator 0 means NULL/NOT_MATURE, NEVER 0%.
WITH r AS (
  SELECT c.*
  FROM `tube-hub-video-downloader.vm_analytics.user_retention_cohort` AS c
  CROSS JOIN (
  SELECT finalized_through_date
  FROM (
    SELECT finalized_through_date, status
    FROM `tube-hub-video-downloader.vm_analytics.data_quality_audit`
    ORDER BY audited_at DESC, finalized_through_date DESC
    LIMIT 1
  ) latest_audit
  WHERE status = 'PASS' AND finalized_through_date IS NOT NULL
) AS w
  WHERE c.install_date >= DATE '2026-12-13'
    -- A cohort date in the future or beyond finalized GA4 is not eligible
    -- for dashboard reporting; keep original rows untouched for DQ audit.
    AND c.install_date <= CURRENT_DATE('Asia/Ho_Chi_Minh')
    AND c.install_date <= w.finalized_through_date
),
cohort AS (
  SELECT
    install_date,
    COUNT(DISTINCT logical_user_id) AS cohort_users,
    COUNTIF(mature_d1 AND observable_d1) AS d1_eligible,
    COUNTIF(mature_d1 AND observable_d1 AND app_retained_d1 = 1) AS d1_returned_exact,
    COUNTIF(mature_d2 AND observable_d2) AS d2_eligible,
    COUNTIF(mature_d2 AND observable_d2 AND app_retained_d2 = 1) AS d2_returned_exact,
    COUNTIF(mature_d3 AND observable_d3) AS d3_eligible,
    COUNTIF(mature_d3 AND observable_d3 AND app_retained_d3 = 1) AS d3_returned_exact,
    COUNTIF(mature_d7 AND observable_d7) AS d7_eligible,
    COUNTIF(mature_d7 AND observable_d7 AND app_retained_d7 = 1) AS d7_returned_exact,
    COUNTIF(mature_d10 AND observable_d10) AS d10_eligible,
    COUNTIF(mature_d10 AND observable_d10 AND app_retained_d10 = 1) AS d10_returned_exact,
    COUNTIF(mature_d20 AND observable_d20) AS d20_eligible,
    COUNTIF(mature_d20 AND observable_d20 AND app_retained_d20 = 1) AS d20_returned_exact,
    COUNTIF(mature_d30 AND observable_d30) AS d30_eligible,
    COUNTIF(mature_d30 AND observable_d30 AND app_retained_d30 = 1) AS d30_returned_exact
  FROM r
  GROUP BY install_date
),
long_form AS (
  SELECT
    c.install_date, c.cohort_users, h.horizon_day,
    h.eligible_users, h.returned_exact,
    SAFE_DIVIDE(h.returned_exact, h.eligible_users) AS exact_retention_rate,
    IF(h.eligible_users = 0, 'NOT_MATURE', 'FINALIZED_OBSERVABLE') AS maturity_status
  FROM cohort c
  CROSS JOIN UNNEST([
    STRUCT(1 AS horizon_day, c.d1_eligible AS eligible_users, c.d1_returned_exact AS returned_exact),
    STRUCT(2 AS horizon_day, c.d2_eligible AS eligible_users, c.d2_returned_exact AS returned_exact),
    STRUCT(3 AS horizon_day, c.d3_eligible AS eligible_users, c.d3_returned_exact AS returned_exact),
    STRUCT(7 AS horizon_day, c.d7_eligible AS eligible_users, c.d7_returned_exact AS returned_exact),
    STRUCT(10 AS horizon_day, c.d10_eligible AS eligible_users, c.d10_returned_exact AS returned_exact),
    STRUCT(20 AS horizon_day, c.d20_eligible AS eligible_users, c.d20_returned_exact AS returned_exact),
    STRUCT(30 AS horizon_day, c.d30_eligible AS eligible_users, c.d30_returned_exact AS returned_exact)
  ]) h
)
SELECT l.*, w.finalized_through_date AS ga4_data_through
FROM long_form l
CROSS JOIN (
  SELECT finalized_through_date
  FROM (
    SELECT finalized_through_date, status
    FROM `tube-hub-video-downloader.vm_analytics.data_quality_audit`
    ORDER BY audited_at DESC, finalized_through_date DESC
    LIMIT 1
  ) latest_audit
  WHERE status = 'PASS' AND finalized_through_date IS NOT NULL
) w
ORDER BY install_date DESC, horizon_day;
