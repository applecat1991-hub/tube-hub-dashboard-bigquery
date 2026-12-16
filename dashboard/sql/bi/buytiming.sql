-- Time-to-Purchase distribution (first_open -> in_app_purchase: Day 0, Day 1, Day 2...), read-only.
SELECT * EXCEPT(generated_at)
FROM `tube-hub-video-downloader.vm_analytics.bi_purchase_timing`
WHERE purchase_date >= DATE '2026-12-13'
ORDER BY purchase_date DESC, day_bucket_order, purchase_day
