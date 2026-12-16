# Tube Hub - Video Downloader Analytics (BigQuery + Admin Dashboard)

Hạ tầng phân tích BigQuery + Admin Dashboard read-only (Cloud Run, Firebase Google Sign-in) cho dự án **Tube Hub Video Downloader**.

## Thông số dự án
- **GCP / Firebase Project ID:** `tube-hub-video-downloader` (Project Number: `16139232573`)
- **Android Package:** `com.tube.hub.video.downloader`
- **GA4 Property / Dataset:** `563743979` → `analytics_563743979`
- **Vùng mặc định:** `asia-southeast1` (Singapore)
- **Mạng quảng cáo:** AdMob (`ad_impression`)
- **Cloud Run Service:** `tubehub-analytics-dashboard` (`asia-southeast1`, read-only SA `tubehub-dashboard-ro`)

## Cấu trúc thư mục
- `bigquery-sql/`: 5 script khởi tạo dataset, 4 Stored Procedures, 7 Views GA4 và 2 Scheduled Queries (`01:30 VN` & `02:15 VN`, Retention V2 tối ưu đọc `bi_user_day`).
- `dashboard/`: Ứng dụng Flask read-only (9 tab báo cáo: Tổng quan, Tải & chất lượng, Quảng cáo AdMob, Paywall & IAP, Phân khúc, Giữ chân, ML, Nhận định, Hệ thống) kèm cache `/api/health` 5 phút và cache BI 60 phút.
- `run_phase_b_after_ga4.ps1`: Script chạy 1 lệnh sau khi GA4 xuất bảng `events_YYYYMMDD` đầu tiên để tạo Views + backfill + 2 Scheduled Queries (tự động đồng bộ vùng nếu GA4 nằm ở vùng khác).

## Bảo mật & khóa trần chi phí
- Tắt Compute Engine (`compute.googleapis.com`) & GKE (`container.googleapis.com`).
- Trần cứng BigQuery: `QueryUsagePerDay = 100 GiB/ngày`, `QueryUsagePerUserPerDay = 50 GiB/ngày/user`.
- Cloud Run: `min-instances=0`, `max-instances=2`, `1 vCPU`, `512Mi`, `concurrency=12`, `timeout=300s`, `MAX_BYTES_BILLED=20 GiB/query`.
- Service Account Dashboard chỉ đọc (`bigquery.jobUser` + `bigquery.dataViewer`), không dùng JSON key.
- Budget Alert riêng dự án `tube-hub-video-downloader`: `300.000đ/tháng` (mốc 50% / 90% / 100% Actual & 100% Forecasted).
