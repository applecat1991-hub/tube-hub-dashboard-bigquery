-- V2 2026-11-25: read-only, materialized table only.
SELECT * EXCEPT(generated_at) FROM `tube-hub-video-downloader.vm_analytics.bi_driver_stability`
