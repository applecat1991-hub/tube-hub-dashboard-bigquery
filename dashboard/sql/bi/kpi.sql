-- TAKEOVER 2026-11-25: read-only, materialized BI table only.
SELECT * EXCEPT(generated_at) FROM `tube-hub-video-downloader.vm_analytics.bi_daily_kpi` ORDER BY report_date
