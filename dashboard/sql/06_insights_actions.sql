-- CR-2026-10-26-03 / LOCKED-V1.1
-- R4 DATA SOURCE: three evidence-based, observation-only operational insights.
-- No causal attribution. Does not assert live KPI direction absent an observed result.
WITH wm AS (
 SELECT finalized_through_date AS finalized_through_date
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
recent_quality AS (
 SELECT status, error_count, audited_at
 FROM `tube-hub-video-downloader.vm_analytics.data_quality_audit`
 QUALIFY ROW_NUMBER() OVER (ORDER BY audited_at DESC) = 1
),
shadow AS (
 SELECT
   COUNT(*) AS scored_total,
   COUNTIF(DATE(scored_at, 'Asia/Ho_Chi_Minh') >= d7_date) AS scored_on_or_after_d7,
   COUNTIF(retention_score IS NULL OR IS_NAN(retention_score)) AS invalid_probabilities
 FROM `tube-hub-video-downloader.vm_analytics.d7_shadow_predictions_v1`
)
SELECT 1 AS priority, 'Theo dõi độ trễ GA4' AS insight,
       CONCAT('Finalized through: ', CAST(w.finalized_through_date AS STRING)) AS evidence,
       'Đối chiếu biến động KPI trên ngày đã chốt; không coi ngày chưa chốt là 0' AS action,
       'finalized_through_date, data_lag_days' AS verification_kpi,
       'OBSERVATIONAL / SOURCE_WATERMARK' AS certainty
FROM wm w
UNION ALL
SELECT 2, 'Shadow D7 chứa score hồi cứu',
       CONCAT('On/after-D7: ', CAST(s.scored_on_or_after_d7 AS STRING),
              ' / ', CAST(s.scored_total AS STRING)),
       'Loại cohort hồi cứu khỏi KPI dự báo trước outcome; giữ nguyên record để kiểm toán',
       'prospective_score_share, retrospective_scores',
       'OBSERVATIONAL / NO_CAUSAL_CLAIM'
FROM shadow s
UNION ALL
SELECT 3, 'Chưa được công bố dự báo ML',
       CONCAT('Latest data-quality audit: ', COALESCE(q.status, 'UNKNOWN')),
       'Chỉ xem Analytics/Retention; ML các mục tiêu hiển thị NOT_READY và không kích hoạt runtime',
       'R2 model readiness; R3 acceptance; job health',
       'POLICY_GATE / NOT_MODEL_FORECAST'
FROM recent_quality q
ORDER BY priority;
