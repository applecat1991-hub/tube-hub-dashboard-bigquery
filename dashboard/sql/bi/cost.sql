-- TAKEOVER 2026-11-25: read-only, materialized BI table only.
SELECT * EXCEPT(generated_at) FROM `tube-hub-video-downloader.vm_analytics.bi_cost_daily` ORDER BY run_date, workload
