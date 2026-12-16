-- LOCKED-V1.1 / R2 WEEKLY LEARNING / 2026-11-20
-- READ ONLY. Existing materialized sources ONLY. No GA4 raw or ML scoring.
-- 2x7D KPI uses SAME 14 calendar dates, GA4-finalized only.
-- D1/D3/D7 use separate latest mature cohort anchors; PROVISIONAL never FINALIZED.
WITH kpi_days AS (
  -- TAKEOVER 2026-11-25: r4_daily_overview_cache_v1 was frozen since 16/11 (schedule disabled).
  -- Source switched to the daily-refreshed BI layer; FINALIZED here means <= last GA4 table - 3 days.
  SELECT report_date, finalized_through AS data_through,
         IF(data_status = 'FINALIZED', 'FINALIZED_GA4', data_status) AS data_status,
         new_users, dau, download_success, extract_success
  FROM `tube-hub-video-downloader.vm_analytics.bi_daily_kpi`
  WHERE report_date BETWEEN DATE_SUB(CURRENT_DATE('Asia/Ho_Chi_Minh'), INTERVAL 45 DAY)
                        AND DATE_SUB(CURRENT_DATE('Asia/Ho_Chi_Minh'), INTERVAL 1 DAY)
),
kpi_cutoff AS (
  SELECT MAX(IF(data_status = 'FINALIZED_GA4' AND report_date <= data_through,
                report_date, NULL)) AS latest_day
  FROM kpi_days
),
kpi_long AS (
  SELECT b.report_date, b.data_status, b.data_through, x.metric, x.value,
    IF(b.report_date >= DATE_SUB(c.latest_day, INTERVAL 6 DAY), 'CURRENT', 'PREVIOUS') AS period
  FROM kpi_days b CROSS JOIN kpi_cutoff c
  CROSS JOIN UNNEST([
    STRUCT('DAU' AS metric, CAST(b.dau AS FLOAT64) AS value),
    STRUCT('NEW_USERS' AS metric, CAST(b.new_users AS FLOAT64) AS value),
    STRUCT('DOWNLOAD_SUCCESS' AS metric, CAST(b.download_success AS FLOAT64) AS value),
    STRUCT('EXTRACT_SUCCESS' AS metric, CAST(b.extract_success AS FLOAT64) AS value)
  ]) AS x
  WHERE b.report_date BETWEEN DATE_SUB(c.latest_day, INTERVAL 13 DAY) AND c.latest_day
),
kpi_agg AS (
  SELECT metric,
    COUNTIF(period='PREVIOUS' AND value IS NOT NULL) AS previous_days,
    COUNTIF(period='CURRENT' AND value IS NOT NULL) AS current_days,
    COUNTIF(period='PREVIOUS' AND value IS NOT NULL AND data_status='FINALIZED_GA4'
            AND report_date <= data_through) AS previous_finalized_days,
    COUNTIF(period='CURRENT' AND value IS NOT NULL AND data_status='FINALIZED_GA4'
            AND report_date <= data_through) AS current_finalized_days,
    SUM(IF(period='PREVIOUS', value, 0)) AS previous_sum,
    SUM(IF(period='CURRENT', value, 0)) AS current_sum,
    MAX(report_date) AS latest_day,
    STRING_AGG(DISTINCT COALESCE(data_status,'NULL'), ', ' ORDER BY COALESCE(data_status,'NULL')) AS source_statuses
  FROM kpi_long GROUP BY metric
),
kpi_output AS (
  SELECT 'KPI' AS category, metric, a.latest_day AS source_day,
    DATE_SUB(a.latest_day, INTERVAL 13 DAY) AS previous_start,
    DATE_SUB(a.latest_day, INTERVAL 7 DAY) AS previous_end,
    DATE_SUB(a.latest_day, INTERVAL 6 DAY) AS current_start,
    a.latest_day AS current_end,
    COALESCE(a.previous_days, 0) AS previous_days,
    COALESCE(a.current_days, 0) AS current_days,
    CAST(NULL AS INT64) AS previous_eligible, CAST(NULL AS INT64) AS current_eligible,
    IF(COALESCE(a.previous_days, 0)=7 AND COALESCE(a.current_days, 0)=7 AND COALESCE(a.previous_finalized_days, 0)=7 AND COALESCE(a.current_finalized_days, 0)=7,
       ROUND(IF(metric='DAU', SAFE_DIVIDE(a.previous_sum,7), a.previous_sum), 4),NULL) AS previous_value,
    IF(COALESCE(a.previous_days, 0)=7 AND COALESCE(a.current_days, 0)=7 AND COALESCE(a.previous_finalized_days, 0)=7 AND COALESCE(a.current_finalized_days, 0)=7,
       ROUND(IF(metric='DAU', SAFE_DIVIDE(a.current_sum,7), a.current_sum), 4),NULL) AS current_value,
    IF(COALESCE(a.previous_days, 0)=7 AND COALESCE(a.current_days, 0)=7 AND COALESCE(a.previous_finalized_days, 0)=7 AND COALESCE(a.current_finalized_days, 0)=7,
       ROUND(100 * SAFE_DIVIDE(a.current_sum-a.previous_sum, a.previous_sum), 4),NULL) AS change_value,
    'PERCENT_CHANGE' AS change_unit,
    IF(COALESCE(a.previous_days, 0)=7 AND COALESCE(a.current_days, 0)=7 AND COALESCE(a.previous_finalized_days, 0)=7 AND COALESCE(a.current_finalized_days, 0)=7,
       'FINALIZED','HOLD_INCOMPLETE_OR_UNFINALIZED') AS readiness,
    COALESCE(a.source_statuses, 'PROVISIONAL') AS source_statuses
  FROM UNNEST(['DAU', 'NEW_USERS', 'DOWNLOAD_SUCCESS', 'EXTRACT_SUCCESS']) AS metric
  LEFT JOIN kpi_agg a USING (metric)
),
ret_base AS (
  SELECT install_date, horizon_day, eligible_users, returned_exact_day,
         mature, observation_end, data_status
  FROM `tube-hub-video-downloader.vm_analytics.user_retention_daily_v2`
  WHERE horizon_day IN (1,3,7)
    AND install_date >= DATE '2026-12-13'
    AND install_date <= CURRENT_DATE('Asia/Ho_Chi_Minh')
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY install_date, horizon_day ORDER BY observation_end DESC
  ) = 1
),
ret_check AS (
  SELECT *, COALESCE(
    mature=TRUE AND observation_end >= DATE_ADD(install_date, INTERVAL horizon_day DAY)
    AND eligible_users>0 AND returned_exact_day BETWEEN 0 AND eligible_users,
    FALSE) AS valid_row
  FROM ret_base
),
ret_cutoff AS (
  SELECT horizon_day, MAX(IF(valid_row,install_date,NULL)) AS latest_day
  FROM ret_check GROUP BY horizon_day
),
ret_weeks AS (
  SELECT r.* , c.latest_day,
    IF(r.install_date>=DATE_SUB(c.latest_day,INTERVAL 6 DAY),'CURRENT','PREVIOUS') AS period
  FROM ret_check r JOIN ret_cutoff c USING(horizon_day)
  WHERE r.install_date BETWEEN DATE_SUB(c.latest_day,INTERVAL 13 DAY) AND c.latest_day
),
ret_agg AS (
  SELECT horizon_day, MAX(latest_day) AS latest_day,
    COUNTIF(period='PREVIOUS' AND valid_row) AS previous_days,
    COUNTIF(period='CURRENT' AND valid_row) AS current_days,
    COUNTIF(period='PREVIOUS' AND valid_row AND data_status IN ('FINALIZED','FINALIZED_OBSERVABLE')) AS previous_finalized_days,
    COUNTIF(period='CURRENT' AND valid_row AND data_status IN ('FINALIZED','FINALIZED_OBSERVABLE')) AS current_finalized_days,
    SUM(IF(period='PREVIOUS' AND valid_row,eligible_users,0)) AS previous_eligible,
    SUM(IF(period='CURRENT' AND valid_row,eligible_users,0)) AS current_eligible,
    SUM(IF(period='PREVIOUS' AND valid_row,returned_exact_day,0)) AS previous_returned,
    SUM(IF(period='CURRENT' AND valid_row,returned_exact_day,0)) AS current_returned,
    STRING_AGG(DISTINCT COALESCE(data_status,'NULL'), ', ' ORDER BY COALESCE(data_status,'NULL')) AS source_statuses
  FROM ret_weeks GROUP BY horizon_day
),
ret_output AS (
  SELECT 'RETENTION' AS category, CONCAT('D',CAST(horizon_day AS STRING)) AS metric,
    a.latest_day AS source_day,
    DATE_SUB(a.latest_day,INTERVAL 13 DAY) AS previous_start,
    DATE_SUB(a.latest_day,INTERVAL 7 DAY) AS previous_end,
    DATE_SUB(a.latest_day,INTERVAL 6 DAY) AS current_start,
    a.latest_day AS current_end,
    COALESCE(a.previous_days, 0) AS previous_days,
    COALESCE(a.current_days, 0) AS current_days,
    COALESCE(a.previous_eligible, 0) AS previous_eligible,
    COALESCE(a.current_eligible, 0) AS current_eligible,
    IF(COALESCE(a.previous_days, 0)=7 AND COALESCE(a.current_days, 0)=7,
       ROUND(100*SAFE_DIVIDE(a.previous_returned,a.previous_eligible),4),NULL) AS previous_value,
    IF(COALESCE(a.previous_days, 0)=7 AND COALESCE(a.current_days, 0)=7,
       ROUND(100*SAFE_DIVIDE(a.current_returned,a.current_eligible),4),NULL) AS current_value,
    IF(COALESCE(a.previous_days, 0)=7 AND COALESCE(a.current_days, 0)=7,
       ROUND(100*SAFE_DIVIDE(a.current_returned,a.current_eligible)
            -100*SAFE_DIVIDE(a.previous_returned,a.previous_eligible),4),NULL) AS change_value,
    'PERCENTAGE_POINTS' AS change_unit,
    CASE WHEN COALESCE(a.previous_days, 0)!=7 OR COALESCE(a.current_days, 0)!=7 THEN 'HOLD_INCOMPLETE_COHORT'
         WHEN a.previous_finalized_days=7 AND a.current_finalized_days=7 THEN 'FINALIZED'
         ELSE 'PROVISIONAL' END AS readiness,
    COALESCE(a.source_statuses, 'NOT_MATURE') AS source_statuses
  FROM UNNEST([1, 3, 7]) AS horizon_day
  LEFT JOIN ret_agg a USING (horizon_day)
)
SELECT * FROM kpi_output
UNION ALL
SELECT * FROM ret_output
ORDER BY category,metric;
