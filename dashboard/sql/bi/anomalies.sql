-- TAKEOVER 2026-11-25: read-only, materialized BI table only.
SELECT * FROM `tube-hub-video-downloader.vm_analytics.bi_anomalies` ORDER BY report_date DESC, metric
