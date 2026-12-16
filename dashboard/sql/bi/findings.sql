-- V2 2026-11-25: read-only, materialized table only.
SELECT * FROM `tube-hub-video-downloader.vm_analytics.bi_findings` ORDER BY lifecycle_status = 'ĐÃ TRỞ VỀ BÌNH THƯỜNG', priority_score DESC
