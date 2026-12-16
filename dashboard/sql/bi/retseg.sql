-- V2 2026-11-25: read-only, materialized table only.
SELECT * EXCEPT(generated_at, windows), windows.last_d1_cohort, windows.last_d7_cohort FROM `tube-hub-video-downloader.vm_analytics.bi_retention_segments`
