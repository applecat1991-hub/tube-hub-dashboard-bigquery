-- V2 2026-11-25: read-only, materialized table only.
SELECT * FROM `tube-hub-video-downloader.vm_analytics.bi_ml_eval` ORDER BY dim, n DESC
