-- CR-2026-10-26-03: single read-only R4 acceptance sample, choose last 3 finalized dates.
-- Compares 01 source output per date to recompute first-party user/install/returns counts.
WITH d AS (
 SELECT day AS report_date
 FROM `tube-hub-video-downloader.vm_analytics.v_data_watermark` w,
 UNNEST(GENERATE_DATE_ARRAY(DATE_SUB(w.finalized_through_date, INTERVAL 2 DAY),
                            w.finalized_through_date)) AS day
),
e AS (
 SELECT activity_date AS report_date,
        COUNT(DISTINCT IF(is_app_active, logical_user_id, NULL)) AS dau,
        COUNTIF(is_download_success) AS download_success,
        COUNTIF(is_extract_success) AS extract_success
 FROM `tube-hub-video-downloader.vm_analytics.v_event_semantic`
 WHERE activity_date IN (SELECT report_date FROM d)
 GROUP BY report_date
),
i AS (
 SELECT install_date AS report_date, COUNT(DISTINCT logical_user_id) AS new_users
 FROM `tube-hub-video-downloader.vm_analytics.user_install_base`
 WHERE install_date IN (SELECT report_date FROM d)
 GROUP BY report_date
)
SELECT d.report_date, e.dau, e.download_success, e.extract_success,
       i.new_users,
       IF(e.report_date IS NULL, 'SOURCE_DATE_MISSING', 'SOURCE_DATE_PRESENT') AS source_status
FROM d
LEFT JOIN e USING(report_date)
LEFT JOIN i USING(report_date)
ORDER BY d.report_date DESC;
