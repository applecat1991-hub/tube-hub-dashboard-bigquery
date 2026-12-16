-- =====================================================
-- SCHEDULED QUERY #1: Tube Hub Analytics Daily Refresh
-- Lịch chạy đề xuất: every day 18:30 (UTC) = 01:30 giờ Việt Nam
-- Region: asia-southeast1
-- Lưu ý: Chạy thủ công lần đầu tiên đổi FALSE thành TRUE ở dòng CALL sp_bi_refresh_v1(TRUE);
--        sau đó khi lưu lịch tự động thì để lại FALSE như bên dưới.
-- =====================================================

CALL `tube-hub-video-downloader.vm_analytics.sp_daily_refresh_v2`();

CALL `tube-hub-video-downloader.vm_analytics.sp_bi_refresh_v1`(FALSE);

CALL `tube-hub-video-downloader.vm_analytics.sp_bi_intel_v1`();
