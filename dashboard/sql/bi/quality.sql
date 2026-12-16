-- TAKEOVER 2026-11-25: read-only, materialized BI table only.
SELECT activity_date, stage, source, result, error_type, events, users FROM `tube-hub-video-downloader.vm_analytics.bi_download_quality_day` WHERE activity_date >= DATE_SUB(CURRENT_DATE('Asia/Ho_Chi_Minh'), INTERVAL 180 DAY) ORDER BY activity_date
