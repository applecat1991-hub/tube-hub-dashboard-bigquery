-- TAKEOVER 2026-11-25: read-only, materialized BI table only.
SELECT * EXCEPT(generated_at) FROM `tube-hub-video-downloader.vm_analytics.bi_retention_drivers` ORDER BY feature, bucket
