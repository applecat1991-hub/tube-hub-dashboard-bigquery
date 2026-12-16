-- TAKEOVER 2026-11-25: read-only, materialized BI table only.
SELECT * FROM `tube-hub-video-downloader.vm_analytics.bi_ml_shadow_monitor` ORDER BY level DESC, snapshot_age_day, score_band
