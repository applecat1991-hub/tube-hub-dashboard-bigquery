-- =====================================================
-- BƯỚC 1: KHỞI TẠO DATASET, BẢNG CẤU HÌNH & BẢNG NỀN
-- Dự án mới: tube-hub-video-downloader
-- Vùng: asia-southeast1 (Singapore)
-- Chạy được NGAY BÂY GIỜ (không cần đợi bảng events_*)
-- =====================================================

CREATE SCHEMA IF NOT EXISTS `tube-hub-video-downloader.vm_analytics`
OPTIONS(
  location = 'asia-southeast1'
);

-- Bảng: pipeline_settings
CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.pipeline_settings`
(
  config_id STRING,
  analytics_timezone STRING,
  measurement_valid_from DATE,
  enabled BOOL,
  updated_at TIMESTAMP
);

-- Bảng: retention_horizon_config
CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.retention_horizon_config`
(
  horizon_id STRING,
  horizon_type STRING,
  start_day INT64,
  end_day INT64,
  enabled BOOL,
  sort_order INT64,
  updated_at TIMESTAMP
);

-- Bảng: event_semantic_map
CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.event_semantic_map`
(
  event_name STRING,
  is_app_active BOOL,
  is_action BOOL,
  is_extract_success BOOL,
  is_download_success BOOL,
  is_session BOOL,
  is_screen_view BOOL,
  enabled BOOL,
  valid_from DATE,
  valid_to DATE,
  updated_at TIMESTAMP
);

-- Bảng: data_quality_audit
CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.data_quality_audit`
(
  audit_key STRING,
  measurement_valid_through DATE,
  finalized_through_date DATE,
  measurement_valid_from DATE,
  measurement_valid_days INT64,
  canonical_users INT64,
  install_rows INT64,
  install_users INT64,
  duplicate_install_rows INT64,
  missing_install_dates INT64,
  retention_users INT64,
  snapshot_rows INT64,
  snapshot_users INT64,
  invalid_snapshot_dates INT64,
  future_snapshot_rows INT64,
  invalid_snapshot_age_mapping INT64,
  ml_rows INT64,
  ml_users INT64,
  labeled_rows INT64,
  unlabeled_rows INT64,
  invalid_unobservable_labels INT64,
  missing_observable_labels INT64,
  snapshot_ml_row_diff INT64,
  canonical_install_user_diff INT64,
  install_retention_user_diff INT64,
  unmapped_event_types INT64,
  unmapped_event_count INT64,
  data_lag_days INT64,
  error_count INT64,
  warning_count INT64,
  errors ARRAY<STRING>,
  warnings ARRAY<STRING>,
  status STRING,
  audited_at TIMESTAMP
)
PARTITION BY measurement_valid_through
CLUSTER BY status;

-- Bảng: d7_shadow_predictions_v1
CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.d7_shadow_predictions_v1`
(
  logical_user_id STRING,
  install_date DATE,
  snapshot_date DATE,
  snapshot_age_day INT64,
  d7_date DATE,
  install_app_version STRING,
  install_country STRING,
  install_platform STRING,
  device_category STRING,
  model_version STRING,
  operating_threshold FLOAT64,
  retention_score FLOAT64,
  high_retention_score BOOL,
  score_band STRING,
  model_default_prediction INT64,
  scored_at TIMESTAMP
)
CLUSTER BY logical_user_id;

-- Bảng: user_retention_daily_v2
CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.user_retention_daily_v2`
(
  install_date DATE,
  horizon_id STRING,
  horizon_day INT64,
  cohort_users INT64,
  eligible_users INT64,
  returned_exact_day INT64,
  exact_retention_pct FLOAT64,
  returned_by_day INT64,
  cumulative_retention_pct FLOAT64,
  not_returned_by_day INT64,
  first_return_on_day INT64,
  mature BOOL,
  data_status STRING,
  observation_end DATE,
  generated_at TIMESTAMP
)
PARTITION BY install_date
CLUSTER BY horizon_day;

-- Nạp dữ liệu cấu hình: pipeline_settings
-- (Đã đồng bộ theo ngày đầu tiên GA4 export đầy đủ 24/24h sau khi bật link BigQuery: 2026-12-17)
DELETE FROM `tube-hub-video-downloader.vm_analytics.pipeline_settings` WHERE config_id = 'default';
INSERT INTO `tube-hub-video-downloader.vm_analytics.pipeline_settings`
  (config_id, analytics_timezone, measurement_valid_from, enabled, updated_at)
VALUES
  ('default', 'Asia/Ho_Chi_Minh', DATE '2026-12-17', TRUE, CURRENT_TIMESTAMP());

-- Nạp dữ liệu cấu hình: retention_horizon_config
TRUNCATE TABLE `tube-hub-video-downloader.vm_analytics.retention_horizon_config`;
INSERT INTO `tube-hub-video-downloader.vm_analytics.retention_horizon_config`
  (horizon_id, horizon_type, start_day, end_day, enabled, sort_order, updated_at)
VALUES
  ('D0', 'EXACT', 0, 0, TRUE, 10, CURRENT_TIMESTAMP()),
  ('D1', 'EXACT', 1, 1, TRUE, 20, CURRENT_TIMESTAMP()),
  ('D2', 'EXACT', 2, 2, TRUE, 30, CURRENT_TIMESTAMP()),
  ('D3', 'EXACT', 3, 3, TRUE, 40, CURRENT_TIMESTAMP()),
  ('D7', 'EXACT', 7, 7, TRUE, 50, CURRENT_TIMESTAMP()),
  ('D14', 'EXACT', 14, 14, TRUE, 60, CURRENT_TIMESTAMP()),
  ('D30', 'EXACT', 30, 30, TRUE, 70, CURRENT_TIMESTAMP()),
  ('D31_60', 'WINDOW', 31, 60, TRUE, 80, CURRENT_TIMESTAMP()),
  ('D61_90', 'WINDOW', 61, 90, TRUE, 90, CURRENT_TIMESTAMP()),
  ('D91_180', 'WINDOW', 91, 180, TRUE, 100, CURRENT_TIMESTAMP());

-- Nạp dữ liệu cấu hình: event_semantic_map
TRUNCATE TABLE `tube-hub-video-downloader.vm_analytics.event_semantic_map`;
INSERT INTO `tube-hub-video-downloader.vm_analytics.event_semantic_map`
  (event_name, is_app_active, is_action, is_extract_success, is_download_success, is_session, is_screen_view, enabled, valid_from, valid_to, updated_at)
VALUES
  ('download_success', TRUE, TRUE, FALSE, TRUE, FALSE, FALSE, TRUE, NULL, NULL, CURRENT_TIMESTAMP()),
  ('extract_success', TRUE, TRUE, TRUE, FALSE, FALSE, FALSE, TRUE, NULL, NULL, CURRENT_TIMESTAMP()),
  ('first_open', TRUE, FALSE, FALSE, FALSE, FALSE, FALSE, TRUE, NULL, NULL, CURRENT_TIMESTAMP()),
  ('screen_view', TRUE, FALSE, FALSE, FALSE, FALSE, TRUE, TRUE, NULL, NULL, CURRENT_TIMESTAMP()),
  ('session_start', TRUE, FALSE, FALSE, FALSE, TRUE, FALSE, TRUE, NULL, NULL, CURRENT_TIMESTAMP()),
  ('user_engagement', TRUE, FALSE, FALSE, FALSE, FALSE, FALSE, TRUE, NULL, NULL, CURRENT_TIMESTAMP());

-- View: v_data_quality_latest (chỉ phụ thuộc data_quality_audit)
CREATE OR REPLACE VIEW `tube-hub-video-downloader.vm_analytics.v_data_quality_latest`
AS SELECT *
FROM `tube-hub-video-downloader.vm_analytics.data_quality_audit`

QUALIFY
  ROW_NUMBER() OVER (
    ORDER BY
      measurement_valid_through DESC,
      audited_at DESC
  ) = 1;
