-- =====================================================
-- BƯỚC 2: TẠO 4 STORED PROCEDURES LÕI CHO tube-hub-video-downloader
-- Chạy được NGAY SAU BƯỚC 1 (không cần đợi bảng events_*)
-- Đã xử lý:
--   - Chuyển sang project tube-hub-video-downloader & dataset analytics_563743979
--   - Bỏ điều kiện mốc phiên bản cũ (hỗ trợ telemetry chuẩn mới)
--   - Chống lỗi NULL ASSERT ngày đầu khi chưa có doanh thu Ads
--   - Làm sạch thông báo cũ & danh sách ML của Video Master
-- =====================================================

CREATE OR REPLACE PROCEDURE `tube-hub-video-downloader`.vm_analytics.sp_daily_refresh_v2()
OPTIONS(strict_mode=false)
BEGIN
  -- ==========================================================
  -- PHASE 2D.5 / FINOPS V3 (2026-12-20)
  -- TUBE HUB ANALYTICS DAILY REFRESH V2 — INCREMENTAL OPTIMIZED
  --
  -- Cuts nightly scan from ~56 GiB/day (full 90+ day GA4 rescan)
  -- to ~1.5-2.0 GiB/day (constant, never grows with history):
  --   * Reads ONLY the latest 9 daily GA4 tables (covers 72h late events + D0..D3 funnel window)
  --   * Normalized telemetry (extract_result/download_result) for TUBE HUB & 2026-12-17 valid_from
  --   * Incremental MERGE into bi_identity_pairs & user_install_base (0 historical rows lost)
  --   * Builds user_retention_cohort from bi_user_day (history) + stage_recent_events (recent 5d)
  --   * Incremental refresh of D0..D3 rows in user_feature_snapshots (exact 03_first_3_days_funnel parity)
  --   * Writes data_quality_audit + enforces hard PASS ASSERT gate
  --   * Keeps legacy unused/ML-CLOSED tables intact (NO DROP), stops nightly rebuilds of:
  --     user_cohort_daily_metrics, user_retention_horizon, final_ml_features,
  --     user_decision_current, unmapped_events
  -- FinOps V3 incremental procedure for tube-hub-video-downloader
  -- ==========================================================

  DECLARE t_first STRING;
  DECLARE t_max STRING;
  DECLARE n_tables INT64;
  DECLARE d_to DATE;
  DECLARE d_recent_from DATE;
  DECLARE s_from STRING;
  DECLARE v_valid_from DATE;

  -- ---------- 0a. Metadata-only table bounds (0 GiB GA4 scan) ----------
  SET (t_first, t_max, n_tables) = (
    SELECT AS STRUCT
      MIN(table_id),
      MAX(table_id),
      COUNT(*)
    FROM `tube-hub-video-downloader.analytics_563743979.__TABLES__`
    WHERE row_count > 0
      AND REGEXP_CONTAINS(table_id, r'^events_[0-9]{8}$')
  );
  IF t_max IS NULL THEN
    RETURN;
  END IF;
  SET t_first = SUBSTR(t_first, 8, 8);
  SET t_max   = SUBSTR(t_max, 8, 8);
  SET d_to = PARSE_DATE('%Y%m%d', t_max);
  -- 5-day incremental refresh window (covers 72h GA4 late events + newest table)
  SET d_recent_from = DATE_SUB(d_to, INTERVAL 4 DAY);
  -- 9-day raw GA4 suffix window (ensures 100% of D0..D3 events for snapshot_dates in d_recent_from..d_to, including UTC-6 -> UTC+7 boundary)
  SET s_from = FORMAT_DATE('%Y%m%d', DATE_SUB(d_to, INTERVAL 8 DAY));
  SET v_valid_from = COALESCE(
    (
      SELECT measurement_valid_from
      FROM `tube-hub-video-downloader.vm_analytics.pipeline_settings`
      WHERE config_id = 'default' AND enabled = TRUE
      QUALIFY ROW_NUMBER() OVER (ORDER BY updated_at DESC) = 1
    ),
    DATE '2026-12-17'
  );

  -- ---------- 0a2. Ensure target tables exist (safe on first run of fresh projects) ----------
  CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.user_install_base` (
    logical_user_id STRING, user_pseudo_id STRING, app_user_id STRING, identity_status STRING,
    install_ts_utc TIMESTAMP, install_date DATE, install_date_source STRING,
    first_open_ts_utc TIMESTAMP, first_open_date DATE,
    first_observed_event_ts_utc TIMESTAMP, first_observed_event_date DATE,
    last_observed_event_ts_utc TIMESTAMP, last_observed_event_date DATE,
    max_observed_age_days INT64,
    install_app_version STRING, install_country STRING, install_platform STRING, device_category STRING,
    acquisition_source STRING, acquisition_medium STRING, acquisition_campaign STRING, generated_at TIMESTAMP
  );

  CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.bi_user_day` (
    activity_date DATE, logical_user_id STRING, is_active BOOL, events INT64, sessions INT64, screen_views INT64,
    extract_attempts INT64, extract_success INT64, extract_fail INT64, click_download INT64,
    download_attempts INT64, download_success INT64, download_fail INT64, browser_open INT64,
    ad_impressions INT64, ad_paid_events INT64, ad_revenue_usd FLOAT64, promo_impressions INT64, promo_clicks INT64,
    shop_views INT64, purchase_starts INT64, purchase_success INT64, iap_events INT64, iap_revenue_usd FLOAT64,
    app_remove INT64, app_version STRING, country STRING, generated_at TIMESTAMP, download_result_success INT64
  ) PARTITION BY activity_date CLUSTER BY logical_user_id;

  CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.user_feature_snapshots` (
    logical_user_id STRING, install_date DATE, snapshot_date DATE, snapshot_age_day INT64,
    install_app_version STRING, install_country STRING, install_platform STRING, device_category STRING,
    acquisition_source STRING, acquisition_medium STRING, acquisition_campaign STRING,
    total_events_to_date INT64, observed_days_to_date INT64, first_open_events_to_date INT64,
    session_start_events_to_date INT64, sessions_to_date INT64, engagement_events_to_date INT64,
    screen_views_to_date INT64, extracts_to_date INT64, downloads_to_date INT64,
    action_days_to_date INT64, active_days_to_date INT64,
    youtube_downloads_to_date INT64, facebook_downloads_to_date INT64,
    tiktok_downloads_to_date INT64, instagram_downloads_to_date INT64,
    days_since_last_action INT64, days_since_last_event INT64,
    extracts_on_snapshot_day INT64, downloads_on_snapshot_day INT64,
    action_on_snapshot_day INT64, active_on_snapshot_day INT64,
    download_per_extract_rate FLOAT64, downloads_per_action_day FLOAT64, extracts_per_action_day FLOAT64,
    action_day_ratio FLOAT64, active_day_ratio FLOAT64, observed_day_ratio FLOAT64,
    downloads_per_session FLOAT64, extracts_per_session FLOAT64,
    has_extracted BOOL, has_downloaded BOOL, multi_download_user BOOL,
    multi_extract_user BOOL, multi_day_action_user BOOL, multi_day_active_user BOOL,
    generated_at TIMESTAMP
  ) PARTITION BY snapshot_date CLUSTER BY logical_user_id;

  -- ---------- 0b. Incremental identity pairs update ----------
  CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.bi_identity_pairs`
    (user_pseudo_id STRING, user_id STRING, first_seen TIMESTAMP, last_seen TIMESTAMP)
    CLUSTER BY user_pseudo_id;

  MERGE `tube-hub-video-downloader.vm_analytics.bi_identity_pairs` T
  USING (
    SELECT
      user_pseudo_id,
      user_id,
      MIN(TIMESTAMP_MICROS(event_timestamp)) AS f,
      MAX(TIMESTAMP_MICROS(event_timestamp)) AS l
    FROM `tube-hub-video-downloader.analytics_563743979.events_*`
    WHERE _TABLE_SUFFIX BETWEEN s_from AND t_max
      AND REGEXP_CONTAINS(_TABLE_SUFFIX, r'^\d{8}$')
      AND user_pseudo_id IS NOT NULL
      AND user_id IS NOT NULL
    GROUP BY 1, 2
  ) S
  ON T.user_pseudo_id = S.user_pseudo_id AND T.user_id = S.user_id
  WHEN MATCHED THEN UPDATE SET
    first_seen = LEAST(T.first_seen, S.f),
    last_seen  = GREATEST(T.last_seen, S.l)
  WHEN NOT MATCHED THEN INSERT VALUES (S.user_pseudo_id, S.user_id, S.f, S.l);

  CREATE TEMP TABLE stage_idmap AS
  SELECT
    user_pseudo_id,
    IF(COUNT(DISTINCT user_id) = 1, ANY_VALUE(user_id), NULL) AS app_user_id,
    IF(COUNT(DISTINCT user_id) = 1, 'ACTIVE', 'CONFLICT') AS mapping_status
  FROM `tube-hub-video-downloader.vm_analytics.bi_identity_pairs`
  GROUP BY 1;

  -- ---------- 0c. Single 9-day raw GA4 staging scan (exact v_event_semantic contract) ----------
  CREATE TEMP TABLE stage_recent_events AS
  WITH raw AS (
    SELECT
      e.user_pseudo_id,
      TIMESTAMP_MICROS(e.event_timestamp) AS event_ts_utc,
      DATE(TIMESTAMP_MICROS(e.event_timestamp), 'Asia/Ho_Chi_Minh') AS activity_date,
      e._TABLE_SUFFIX AS ga4_table_suffix,
      TIMESTAMP_MICROS(e.user_first_touch_timestamp) AS install_ts_utc,
      DATE(TIMESTAMP_MICROS(e.user_first_touch_timestamp), 'Asia/Ho_Chi_Minh') AS install_date,
      e.event_name,
      e.app_info.version AS app_version,
      e.platform AS os_platform,
      e.device.category AS device_category,
      e.geo.country AS country,
      e.traffic_source.source AS acquisition_source,
      e.traffic_source.medium AS acquisition_medium,
      e.traffic_source.name AS acquisition_campaign,
      (SELECT value.int_value FROM UNNEST(e.event_params) WHERE key = 'ga_session_id' LIMIT 1) AS ga_session_id,
      (SELECT value.string_value FROM UNNEST(e.event_params) WHERE key = 'platform' LIMIT 1) AS event_platform,
      (SELECT value.string_value FROM UNNEST(e.event_params) WHERE key = 'result' LIMIT 1) AS event_result,
      (SELECT value.string_value FROM UNNEST(e.event_params) WHERE key = 'source' LIMIT 1) AS event_source
    FROM `tube-hub-video-downloader.analytics_563743979.events_*` e
    WHERE e._TABLE_SUFFIX BETWEEN s_from AND t_max
      AND REGEXP_CONTAINS(e._TABLE_SUFFIX, r'^\d{8}$')
      AND e.user_pseudo_id IS NOT NULL
  ),
  versioned AS (
    SELECT
      r.*,
      COALESCE(SAFE_CAST(SPLIT(r.app_version, '.')[SAFE_OFFSET(0)] AS INT64), 0) AS _v_major,
      COALESCE(SAFE_CAST(SPLIT(r.app_version, '.')[SAFE_OFFSET(1)] AS INT64), 0) AS _v_minor,
      COALESCE(SAFE_CAST(SPLIT(r.app_version, '.')[SAFE_OFFSET(2)] AS INT64), 0) AS _v_patch
    FROM raw r
  ),
  prepared AS (
    SELECT
      *,
      TRUE AS _use_norm
    FROM versioned
  )
  SELECT
    c.user_pseudo_id,
    c.event_ts_utc,
    c.activity_date,
    c.ga4_table_suffix,
    c.install_ts_utc,
    c.install_date,
    c.event_name,
    c.app_version,
    c.os_platform,
    c.device_category,
    c.country,
    c.acquisition_source,
    c.acquisition_medium,
    c.acquisition_campaign,
    c.ga_session_id,
    c.event_platform,
    c.event_source,
    COALESCE(m.is_app_active, FALSE) AS is_app_active,
    CASE
      WHEN c._use_norm THEN (
        (c.event_name = 'extract_result' AND UPPER(COALESCE(c.event_result, '')) = 'SUCCESS')
        OR (c.event_name = 'download_result' AND UPPER(COALESCE(c.event_result, '')) = 'SUCCESS')
      )
      ELSE COALESCE(m.is_action, FALSE)
    END AS is_action,
    CASE
      WHEN c._use_norm THEN (c.event_name = 'extract_result' AND UPPER(COALESCE(c.event_result, '')) = 'SUCCESS')
      ELSE COALESCE(m.is_extract_success, FALSE)
    END AS is_extract_success,
    CASE
      WHEN c._use_norm THEN (c.event_name = 'download_result' AND UPPER(COALESCE(c.event_result, '')) = 'SUCCESS')
      ELSE COALESCE(m.is_download_success, FALSE)
    END AS is_download_success,
    CASE
      WHEN im.mapping_status = 'ACTIVE' AND im.app_user_id IS NOT NULL THEN im.app_user_id
      ELSE c.user_pseudo_id
    END AS logical_user_id,
    CASE
      WHEN im.mapping_status = 'ACTIVE' AND im.app_user_id IS NOT NULL THEN im.app_user_id
      ELSE NULL
    END AS app_user_id,
    CASE
      WHEN im.mapping_status = 'ACTIVE' AND im.app_user_id IS NOT NULL THEN 'ACTIVE'
      WHEN im.mapping_status = 'CONFLICT' THEN 'CONFLICT'
      ELSE 'PSEUDO_ONLY'
    END AS identity_status
  FROM prepared c
  LEFT JOIN `tube-hub-video-downloader.vm_analytics.event_semantic_map` m
    ON c.event_name = m.event_name
   AND m.enabled = TRUE
   AND (m.valid_from IS NULL OR c.activity_date >= m.valid_from)
   AND (m.valid_to IS NULL OR c.activity_date <= m.valid_to)
  LEFT JOIN stage_idmap im
    ON c.user_pseudo_id = im.user_pseudo_id;

  -- ---------- 0d. Measurement & Watermark (exact boundary semantics) ----------
  CREATE TEMP TABLE stage_measurement AS
  WITH latest_bounds AS (
    SELECT
      MIN(activity_date) AS measurement_valid_through,
      MAX(activity_date) AS max_activity_date_seen
    FROM stage_recent_events
    WHERE ga4_table_suffix = t_max
  )
  SELECT
    PARSE_DATE('%Y%m%d', t_first) AS raw_table_start,
    d_to AS raw_table_end,
    v_valid_from AS measurement_valid_from,
    COALESCE(lb.measurement_valid_through, d_to) AS measurement_valid_through,
    CASE
      WHEN COALESCE(lb.measurement_valid_through, d_to) >= v_valid_from
      THEN DATE_DIFF(COALESCE(lb.measurement_valid_through, d_to), v_valid_from, DAY) + 1
      ELSE 0
    END AS measurement_valid_days,
    COALESCE(lb.max_activity_date_seen, d_to) AS max_activity_date_seen
  FROM latest_bounds lb;

  CREATE TEMP TABLE stage_watermark AS
  SELECT
    d_to AS finalized_through_date,
    max_activity_date_seen,
    n_tables AS finalized_daily_tables
  FROM stage_measurement;

  -- ==========================================================
  -- 1. USER INSTALL BASE (INCREMENTAL MERGE — 0 historical rows lost)
  -- ==========================================================
  CREATE TEMP TABLE stage_recent_installs AS
  WITH user_base AS (
    SELECT
      logical_user_id,
      ARRAY_AGG(user_pseudo_id IGNORE NULLS ORDER BY event_ts_utc ASC, user_pseudo_id ASC LIMIT 1)[SAFE_OFFSET(0)] AS user_pseudo_id,
      ARRAY_AGG(app_user_id IGNORE NULLS ORDER BY event_ts_utc ASC, app_user_id ASC LIMIT 1)[SAFE_OFFSET(0)] AS app_user_id,
      ARRAY_AGG(identity_status IGNORE NULLS ORDER BY event_ts_utc ASC, identity_status ASC LIMIT 1)[SAFE_OFFSET(0)] AS identity_status,
      MIN(install_ts_utc) AS install_ts_utc,
      MIN(install_date) AS install_date,
      MIN(event_ts_utc) AS first_observed_event_ts_utc,
      MAX(event_ts_utc) AS last_observed_event_ts_utc,
      MIN(activity_date) AS first_observed_event_date,
      MAX(activity_date) AS last_observed_event_date,
      MIN(IF(event_name = 'first_open', event_ts_utc, NULL)) AS first_open_ts_utc,
      ARRAY_AGG(app_version IGNORE NULLS ORDER BY event_ts_utc ASC, app_version ASC LIMIT 1)[SAFE_OFFSET(0)] AS install_app_version,
      ARRAY_AGG(country IGNORE NULLS ORDER BY event_ts_utc ASC, country ASC LIMIT 1)[SAFE_OFFSET(0)] AS install_country,
      ARRAY_AGG(os_platform IGNORE NULLS ORDER BY event_ts_utc ASC, os_platform ASC LIMIT 1)[SAFE_OFFSET(0)] AS install_platform,
      ARRAY_AGG(device_category IGNORE NULLS ORDER BY event_ts_utc ASC, device_category ASC LIMIT 1)[SAFE_OFFSET(0)] AS device_category,
      ARRAY_AGG(acquisition_source IGNORE NULLS ORDER BY event_ts_utc ASC, acquisition_source ASC LIMIT 1)[SAFE_OFFSET(0)] AS acquisition_source,
      ARRAY_AGG(acquisition_medium IGNORE NULLS ORDER BY event_ts_utc ASC, acquisition_medium ASC LIMIT 1)[SAFE_OFFSET(0)] AS acquisition_medium,
      ARRAY_AGG(acquisition_campaign IGNORE NULLS ORDER BY event_ts_utc ASC, acquisition_campaign ASC LIMIT 1)[SAFE_OFFSET(0)] AS acquisition_campaign
    FROM stage_recent_events
    WHERE logical_user_id IS NOT NULL
      AND install_date IS NOT NULL
    GROUP BY logical_user_id
  )
  SELECT
    logical_user_id,
    user_pseudo_id,
    app_user_id,
    identity_status,
    install_ts_utc,
    install_date,
    'user_first_touch_timestamp' AS install_date_source,
    first_open_ts_utc,
    DATE(first_open_ts_utc, 'Asia/Ho_Chi_Minh') AS first_open_date,
    first_observed_event_ts_utc,
    first_observed_event_date,
    last_observed_event_ts_utc,
    last_observed_event_date,
    DATE_DIFF(last_observed_event_date, install_date, DAY) AS max_observed_age_days,
    install_app_version,
    install_country,
    install_platform,
    device_category,
    acquisition_source,
    acquisition_medium,
    acquisition_campaign
  FROM user_base;

  -- Handle rare identity transitions where a previously PSEUDO_ONLY user became ACTIVE/CONFLICT
  -- First, clean any superseded PSEUDO_ONLY row whose user_pseudo_id is now ACTIVE under a different logical_user_id
  DELETE FROM `tube-hub-video-downloader.vm_analytics.user_install_base` T
  WHERE T.identity_status = 'PSEUDO_ONLY'
    AND EXISTS (
      SELECT 1
      FROM stage_idmap im
      WHERE im.user_pseudo_id = T.logical_user_id
        AND im.mapping_status = 'ACTIVE'
        AND im.app_user_id IS NOT NULL
        AND im.app_user_id != T.logical_user_id
    );

  MERGE `tube-hub-video-downloader.vm_analytics.user_install_base` T
  USING stage_recent_installs S
  ON T.logical_user_id = S.logical_user_id
  WHEN MATCHED THEN UPDATE SET
    user_pseudo_id = COALESCE(T.user_pseudo_id, S.user_pseudo_id),
    app_user_id = CASE
      WHEN S.identity_status = 'CONFLICT' THEN NULL
      WHEN S.identity_status = 'ACTIVE' THEN S.app_user_id
      ELSE T.app_user_id
    END,
    identity_status = CASE
      WHEN S.identity_status = 'CONFLICT' THEN 'CONFLICT'
      WHEN S.identity_status = 'ACTIVE' THEN 'ACTIVE'
      ELSE T.identity_status
    END,
    install_ts_utc = LEAST(T.install_ts_utc, S.install_ts_utc),
    install_date = LEAST(T.install_date, S.install_date),
    first_open_ts_utc = CASE
      WHEN T.first_open_ts_utc IS NULL THEN S.first_open_ts_utc
      WHEN S.first_open_ts_utc IS NULL THEN T.first_open_ts_utc
      ELSE LEAST(T.first_open_ts_utc, S.first_open_ts_utc)
    END,
    first_open_date = DATE(
      CASE
        WHEN T.first_open_ts_utc IS NULL THEN S.first_open_ts_utc
        WHEN S.first_open_ts_utc IS NULL THEN T.first_open_ts_utc
        ELSE LEAST(T.first_open_ts_utc, S.first_open_ts_utc)
      END,
      'Asia/Ho_Chi_Minh'
    ),
    first_observed_event_ts_utc = LEAST(T.first_observed_event_ts_utc, S.first_observed_event_ts_utc),
    first_observed_event_date = LEAST(T.first_observed_event_date, S.first_observed_event_date),
    last_observed_event_ts_utc = GREATEST(T.last_observed_event_ts_utc, S.last_observed_event_ts_utc),
    last_observed_event_date = GREATEST(T.last_observed_event_date, S.last_observed_event_date),
    max_observed_age_days = DATE_DIFF(
      GREATEST(T.last_observed_event_date, S.last_observed_event_date),
      LEAST(T.install_date, S.install_date),
      DAY
    ),
    install_app_version = COALESCE(T.install_app_version, S.install_app_version),
    install_country = COALESCE(T.install_country, S.install_country),
    install_platform = COALESCE(T.install_platform, S.install_platform),
    device_category = COALESCE(T.device_category, S.device_category),
    acquisition_source = COALESCE(T.acquisition_source, S.acquisition_source),
    acquisition_medium = COALESCE(T.acquisition_medium, S.acquisition_medium),
    acquisition_campaign = COALESCE(T.acquisition_campaign, S.acquisition_campaign),
    generated_at = CURRENT_TIMESTAMP()
  WHEN NOT MATCHED THEN INSERT (
    logical_user_id, user_pseudo_id, app_user_id, identity_status,
    install_ts_utc, install_date, install_date_source,
    first_open_ts_utc, first_open_date,
    first_observed_event_ts_utc, first_observed_event_date,
    last_observed_event_ts_utc, last_observed_event_date,
    max_observed_age_days,
    install_app_version, install_country, install_platform, device_category,
    acquisition_source, acquisition_medium, acquisition_campaign, generated_at
  ) VALUES (
    S.logical_user_id, S.user_pseudo_id, S.app_user_id, S.identity_status,
    S.install_ts_utc, S.install_date, S.install_date_source,
    S.first_open_ts_utc, S.first_open_date,
    S.first_observed_event_ts_utc, S.first_observed_event_date,
    S.last_observed_event_ts_utc, S.last_observed_event_date,
    S.max_observed_age_days,
    S.install_app_version, S.install_country, S.install_platform, S.device_category,
    S.acquisition_source, S.acquisition_medium, S.acquisition_campaign, CURRENT_TIMESTAMP()
  );

  -- Phase 4B-5 identity hard validation (preserved 100%)
  ASSERT (
    SELECT COUNT(*) = COUNT(DISTINCT logical_user_id)
    FROM `tube-hub-video-downloader.vm_analytics.user_install_base`
  ) AS 'user_install_base contains duplicate logical users';

  ASSERT (
    SELECT COUNTIF(logical_user_id IS NULL) = 0
    FROM `tube-hub-video-downloader.vm_analytics.user_install_base`
  ) AS 'user_install_base contains NULL logical_user_id';

  ASSERT (
    SELECT COUNTIF(identity_status = 'ACTIVE' AND app_user_id IS NULL) = 0
    FROM `tube-hub-video-downloader.vm_analytics.user_install_base`
  ) AS 'ACTIVE identity missing app_user_id';

  ASSERT (
    SELECT COUNTIF(identity_status = 'CONFLICT' AND app_user_id IS NOT NULL) = 0
    FROM `tube-hub-video-downloader.vm_analytics.user_install_base`
  ) AS 'CONFLICT identity unexpectedly has app_user_id';

  -- ==========================================================
  -- 2. USER RETENTION COHORT (from bi_user_day history + stage_recent_events)
  --    Cost: ~0.06 GiB/day instead of ~24.6 GiB/day; 100% exact semantics
  -- ==========================================================
  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.user_retention_cohort` AS
  WITH measurement AS (
    SELECT measurement_valid_from, measurement_valid_through
    FROM stage_measurement
  ),
  watermark AS (
    SELECT finalized_through_date
    FROM stage_watermark
  ),
  combined_user_day AS (
    -- Finalized historical days from materialized bi_user_day (~0.03 GiB)
    SELECT
      u.logical_user_id,
      u.activity_date,
      IF(u.is_active, 1, 0) AS app_active,
      IF(COALESCE(u.extract_success, 0) > 0 OR COALESCE(u.download_success, 0) > 0, 1, 0) AS action_active
    FROM `tube-hub-video-downloader.vm_analytics.bi_user_day` u
    CROSS JOIN measurement m
    WHERE u.activity_date >= m.measurement_valid_from
      AND u.activity_date < d_recent_from

    UNION ALL

    -- Recent 5 days (including brand-new GA4 day) directly from stage_recent_events (0 extra scan)
    SELECT
      e.logical_user_id,
      e.activity_date,
      MAX(IF(e.is_app_active, 1, 0)) AS app_active,
      MAX(IF(e.is_action, 1, 0)) AS action_active
    FROM stage_recent_events e
    CROSS JOIN measurement m
    WHERE e.activity_date BETWEEN GREATEST(m.measurement_valid_from, d_recent_from) AND m.measurement_valid_through
      AND e.logical_user_id IS NOT NULL
    GROUP BY 1, 2
  ),
  user_day AS (
    SELECT
      b.logical_user_id,
      b.install_date,
      DATE_DIFF(d.activity_date, b.install_date, DAY) AS age_day,
      MAX(d.app_active) AS app_active,
      MAX(d.action_active) AS action_active
    FROM `tube-hub-video-downloader.vm_analytics.user_install_base` b
    JOIN combined_user_day d
      ON d.logical_user_id = b.logical_user_id
    WHERE d.activity_date >= b.install_date
    GROUP BY 1, 2, 3
  ),
  flags AS (
    SELECT
      b.logical_user_id,
      b.install_date,
      b.install_date BETWEEN m.measurement_valid_from AND m.measurement_valid_through AS cohort_observable,
      DATE_ADD(b.install_date, INTERVAL 0 DAY) <= w.finalized_through_date AS mature_d0,
      b.install_date >= m.measurement_valid_from AND DATE_ADD(b.install_date, INTERVAL 0 DAY) <= m.measurement_valid_through AS observable_d0,
      DATE_ADD(b.install_date, INTERVAL 1 DAY) <= w.finalized_through_date AS mature_d1,
      b.install_date >= m.measurement_valid_from AND DATE_ADD(b.install_date, INTERVAL 1 DAY) <= m.measurement_valid_through AS observable_d1,
      DATE_ADD(b.install_date, INTERVAL 2 DAY) <= w.finalized_through_date AS mature_d2,
      b.install_date >= m.measurement_valid_from AND DATE_ADD(b.install_date, INTERVAL 2 DAY) <= m.measurement_valid_through AS observable_d2,
      DATE_ADD(b.install_date, INTERVAL 3 DAY) <= w.finalized_through_date AS mature_d3,
      b.install_date >= m.measurement_valid_from AND DATE_ADD(b.install_date, INTERVAL 3 DAY) <= m.measurement_valid_through AS observable_d3,
      DATE_ADD(b.install_date, INTERVAL 7 DAY) <= w.finalized_through_date AS mature_d7,
      b.install_date >= m.measurement_valid_from AND DATE_ADD(b.install_date, INTERVAL 7 DAY) <= m.measurement_valid_through AS observable_d7,
      DATE_ADD(b.install_date, INTERVAL 10 DAY) <= w.finalized_through_date AS mature_d10,
      b.install_date >= m.measurement_valid_from AND DATE_ADD(b.install_date, INTERVAL 10 DAY) <= m.measurement_valid_through AS observable_d10,
      DATE_ADD(b.install_date, INTERVAL 20 DAY) <= w.finalized_through_date AS mature_d20,
      b.install_date >= m.measurement_valid_from AND DATE_ADD(b.install_date, INTERVAL 20 DAY) <= m.measurement_valid_through AS observable_d20,
      DATE_ADD(b.install_date, INTERVAL 30 DAY) <= w.finalized_through_date AS mature_d30,
      b.install_date >= m.measurement_valid_from AND DATE_ADD(b.install_date, INTERVAL 30 DAY) <= m.measurement_valid_through AS observable_d30
    FROM `tube-hub-video-downloader.vm_analytics.user_install_base` b
    CROSS JOIN measurement m
    CROSS JOIN watermark w
  ),
  behaviors AS (
    SELECT
      b.logical_user_id,
      MAX(IF(age_day = 0, app_active, NULL)) AS app_d0,
      MAX(IF(age_day = 0, action_active, NULL)) AS action_d0,
      MAX(IF(age_day = 1, app_active, NULL)) AS app_d1,
      MAX(IF(age_day = 1, action_active, NULL)) AS action_d1,
      MAX(IF(age_day = 2, app_active, NULL)) AS app_d2,
      MAX(IF(age_day = 2, action_active, NULL)) AS action_d2,
      MAX(IF(age_day = 3, app_active, NULL)) AS app_d3,
      MAX(IF(age_day = 3, action_active, NULL)) AS action_d3,
      MAX(IF(age_day = 7, app_active, NULL)) AS app_d7,
      MAX(IF(age_day = 7, action_active, NULL)) AS action_d7,
      MAX(IF(age_day = 10, app_active, NULL)) AS app_d10,
      MAX(IF(age_day = 10, action_active, NULL)) AS action_d10,
      MAX(IF(age_day = 20, app_active, NULL)) AS app_d20,
      MAX(IF(age_day = 20, action_active, NULL)) AS action_d20,
      MAX(IF(age_day = 30, app_active, NULL)) AS app_d30,
      MAX(IF(age_day = 30, action_active, NULL)) AS action_d30
    FROM `tube-hub-video-downloader.vm_analytics.user_install_base` b
    LEFT JOIN user_day d
      ON d.logical_user_id = b.logical_user_id
     AND d.install_date = b.install_date
    GROUP BY b.logical_user_id
  )
  SELECT
    f.logical_user_id, f.install_date, f.cohort_observable,
    f.mature_d0, f.observable_d0,
    IF(f.mature_d0 AND f.observable_d0, 1, NULL) AS app_retained_d0,
    IF(f.mature_d0 AND f.observable_d0, COALESCE(b.action_d0, 0), NULL) AS action_retained_d0,
    f.mature_d1, f.observable_d1,
    IF(f.mature_d1 AND f.observable_d1, COALESCE(b.app_d1, 0), NULL) AS app_retained_d1,
    IF(f.mature_d1 AND f.observable_d1, COALESCE(b.action_d1, 0), NULL) AS action_retained_d1,
    f.mature_d2, f.observable_d2,
    IF(f.mature_d2 AND f.observable_d2, COALESCE(b.app_d2, 0), NULL) AS app_retained_d2,
    IF(f.mature_d2 AND f.observable_d2, COALESCE(b.action_d2, 0), NULL) AS action_retained_d2,
    f.mature_d3, f.observable_d3,
    IF(f.mature_d3 AND f.observable_d3, COALESCE(b.app_d3, 0), NULL) AS app_retained_d3,
    IF(f.mature_d3 AND f.observable_d3, COALESCE(b.action_d3, 0), NULL) AS action_retained_d3,
    f.mature_d7, f.observable_d7,
    IF(f.mature_d7 AND f.observable_d7, COALESCE(b.app_d7, 0), NULL) AS app_retained_d7,
    IF(f.mature_d7 AND f.observable_d7, COALESCE(b.action_d7, 0), NULL) AS action_retained_d7,
    f.mature_d10, f.observable_d10,
    IF(f.mature_d10 AND f.observable_d10, COALESCE(b.app_d10, 0), NULL) AS app_retained_d10,
    IF(f.mature_d10 AND f.observable_d10, COALESCE(b.action_d10, 0), NULL) AS action_retained_d10,
    f.mature_d20, f.observable_d20,
    IF(f.mature_d20 AND f.observable_d20, COALESCE(b.app_d20, 0), NULL) AS app_retained_d20,
    IF(f.mature_d20 AND f.observable_d20, COALESCE(b.action_d20, 0), NULL) AS action_retained_d20,
    f.mature_d30, f.observable_d30,
    IF(f.mature_d30 AND f.observable_d30, COALESCE(b.app_d30, 0), NULL) AS app_retained_d30,
    IF(f.mature_d30 AND f.observable_d30, COALESCE(b.action_d30, 0), NULL) AS action_retained_d30,
    CURRENT_TIMESTAMP() AS generated_at
  FROM flags f
  LEFT JOIN behaviors b USING (logical_user_id);

  -- ==========================================================
  -- 3. INCREMENTAL D0..D3 FEATURE SNAPSHOTS (for 03_first_3_days_funnel.sql)
  --    Preserves ALL historical snapshots untouched; updates ONLY recent 5-day window
  --    with 100% exact raw events from stage_recent_events (0 extra GA4 scan)
  -- ==========================================================
  DELETE FROM `tube-hub-video-downloader.vm_analytics.user_feature_snapshots`
  WHERE snapshot_age_day IN (0, 1, 2, 3)
    AND snapshot_date BETWEEN d_recent_from AND (SELECT measurement_valid_through FROM stage_measurement);

  INSERT INTO `tube-hub-video-downloader.vm_analytics.user_feature_snapshots`
  WITH measurement AS (
    SELECT measurement_valid_from, measurement_valid_through
    FROM stage_measurement
  ),
  eligible AS (
    SELECT
      b.*,
      age_day AS snapshot_age_day,
      DATE_ADD(b.install_date, INTERVAL age_day DAY) AS snapshot_date
    FROM `tube-hub-video-downloader.vm_analytics.user_install_base` b
    CROSS JOIN UNNEST([0, 1, 2, 3]) AS age_day
    CROSS JOIN measurement m
    WHERE b.install_date >= m.measurement_valid_from
      AND DATE_ADD(b.install_date, INTERVAL age_day DAY) BETWEEN d_recent_from AND m.measurement_valid_through
  ),
  agg AS (
    SELECT
      s.logical_user_id,
      s.install_date,
      s.snapshot_date,
      s.snapshot_age_day,
      s.install_app_version,
      s.install_country,
      s.install_platform,
      s.device_category,
      s.acquisition_source,
      s.acquisition_medium,
      s.acquisition_campaign,
      COUNT(e.event_name) AS total_events_to_date,
      COUNT(DISTINCT e.activity_date) AS observed_days_to_date,
      COUNTIF(e.event_name = 'first_open') AS first_open_events_to_date,
      COUNTIF(e.event_name = 'session_start') AS session_start_events_to_date,
      COUNT(DISTINCT IF(e.ga_session_id IS NOT NULL, e.ga_session_id, NULL)) AS sessions_to_date,
      COUNTIF(e.event_name = 'user_engagement') AS engagement_events_to_date,
      COUNTIF(e.event_name = 'screen_view') AS screen_views_to_date,
      COUNTIF(e.is_extract_success) AS extracts_to_date,
      COUNTIF(e.is_download_success) AS downloads_to_date,
      COUNT(DISTINCT IF(e.is_action, e.activity_date, NULL)) AS action_days_to_date,
      COUNT(DISTINCT IF(e.is_app_active, e.activity_date, NULL)) AS active_days_to_date,
      COUNTIF(e.is_download_success AND LOWER(COALESCE(NULLIF(e.event_source, ''), NULLIF(e.event_platform, ''), 'unknown')) = 'youtube') AS youtube_downloads_to_date,
      COUNTIF(e.is_download_success AND LOWER(COALESCE(NULLIF(e.event_source, ''), NULLIF(e.event_platform, ''), 'unknown')) = 'facebook') AS facebook_downloads_to_date,
      COUNTIF(e.is_download_success AND LOWER(COALESCE(NULLIF(e.event_source, ''), NULLIF(e.event_platform, ''), 'unknown')) = 'tiktok') AS tiktok_downloads_to_date,
      COUNTIF(e.is_download_success AND LOWER(COALESCE(NULLIF(e.event_source, ''), NULLIF(e.event_platform, ''), 'unknown')) = 'instagram') AS instagram_downloads_to_date,
      DATE_DIFF(s.snapshot_date, MAX(IF(e.is_action, e.activity_date, NULL)), DAY) AS days_since_last_action,
      DATE_DIFF(s.snapshot_date, MAX(e.activity_date), DAY) AS days_since_last_event,
      COUNTIF(e.activity_date = s.snapshot_date AND e.is_extract_success) AS extracts_on_snapshot_day,
      COUNTIF(e.activity_date = s.snapshot_date AND e.is_download_success) AS downloads_on_snapshot_day,
      MAX(IF(e.activity_date = s.snapshot_date AND e.is_action, 1, 0)) AS action_on_snapshot_day,
      MAX(IF(e.activity_date = s.snapshot_date AND e.is_app_active, 1, 0)) AS active_on_snapshot_day
    FROM eligible s
    LEFT JOIN stage_recent_events e
      ON e.logical_user_id = s.logical_user_id
     AND e.activity_date BETWEEN s.install_date AND s.snapshot_date
    GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11
  )
  SELECT
    *,
    SAFE_DIVIDE(downloads_to_date, extracts_to_date) AS download_per_extract_rate,
    SAFE_DIVIDE(downloads_to_date, action_days_to_date) AS downloads_per_action_day,
    SAFE_DIVIDE(extracts_to_date, action_days_to_date) AS extracts_per_action_day,
    SAFE_DIVIDE(action_days_to_date, snapshot_age_day + 1) AS action_day_ratio,
    SAFE_DIVIDE(active_days_to_date, snapshot_age_day + 1) AS active_day_ratio,
    SAFE_DIVIDE(observed_days_to_date, snapshot_age_day + 1) AS observed_day_ratio,
    SAFE_DIVIDE(downloads_to_date, sessions_to_date) AS downloads_per_session,
    SAFE_DIVIDE(extracts_to_date, sessions_to_date) AS extracts_per_session,
    extracts_to_date > 0 AS has_extracted,
    downloads_to_date > 0 AS has_downloaded,
    downloads_to_date >= 2 AS multi_download_user,
    extracts_to_date >= 2 AS multi_extract_user,
    action_days_to_date >= 2 AS multi_day_action_user,
    active_days_to_date >= 2 AS multi_day_active_user,
    CURRENT_TIMESTAMP() AS generated_at
  FROM agg;

  ASSERT (
    SELECT COUNT(*) = 0
    FROM (
      SELECT logical_user_id, snapshot_date
      FROM `tube-hub-video-downloader.vm_analytics.user_feature_snapshots`
      WHERE snapshot_date >= d_recent_from
      GROUP BY 1, 2
      HAVING COUNT(*) > 1
    )
  ) AS 'user_feature_snapshots contains duplicate logical_user_id + snapshot_date';

  -- ==========================================================
  -- 4. DATA QUALITY AUDIT + HARD SAFETY GATE
  --    Preserves exact 34-column contract & PASS/FAIL gate;
  --    ML table final_ml_features is frozen (HOLD) and not rescanned; unmapped_events is refreshed incrementally.
  -- ==========================================================
  -- ---------- 4a. Unmapped-event inventory (0 extra GA4 scan: reuses stage_recent_events) ----------
  -- Adds only ICT days after each event's last_seen_date, so reruns never double count.
  -- user_count / app_version_count stay as first recorded (distinct counts cannot be summed across days).
  -- This project was created without the table, so create it on first run.
  CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.unmapped_events` (
    event_name STRING, first_seen_date DATE, last_seen_date DATE, event_count INT64,
    user_count INT64, app_version_count INT64, refreshed_at TIMESTAMP);
  MERGE `tube-hub-video-downloader.vm_analytics.unmapped_events` T
  USING (
    SELECT
      e.event_name,
      MIN(e.activity_date) AS first_seen_date,
      MAX(e.activity_date) AS last_seen_date,
      COUNTIF(u.event_name IS NULL OR e.activity_date > u.last_seen_date) AS new_events,
      COUNT(DISTINCT e.logical_user_id) AS user_count,
      COUNT(DISTINCT e.app_version) AS app_version_count
    FROM stage_recent_events e
    CROSS JOIN stage_measurement m
    LEFT JOIN `tube-hub-video-downloader.vm_analytics.unmapped_events` u ON u.event_name = e.event_name
    LEFT JOIN `tube-hub-video-downloader.vm_analytics.event_semantic_map` s
      ON s.event_name = e.event_name AND s.enabled = TRUE
     AND (s.valid_from IS NULL OR e.activity_date >= s.valid_from)
     AND (s.valid_to IS NULL OR e.activity_date <= s.valid_to)
    WHERE e.activity_date BETWEEN m.measurement_valid_from AND m.measurement_valid_through
      AND s.event_name IS NULL
      AND e.event_name NOT IN ('extract_result', 'download_result')
    GROUP BY 1
  ) S
  ON T.event_name = S.event_name
  WHEN MATCHED AND S.last_seen_date > T.last_seen_date THEN UPDATE SET
    last_seen_date = S.last_seen_date,
    event_count = T.event_count + S.new_events,
    refreshed_at = CURRENT_TIMESTAMP()
  WHEN NOT MATCHED THEN INSERT
    (event_name, first_seen_date, last_seen_date, event_count, user_count, app_version_count, refreshed_at)
  VALUES
    (S.event_name, S.first_seen_date, S.last_seen_date, S.new_events, S.user_count, S.app_version_count, CURRENT_TIMESTAMP());

  DELETE FROM `tube-hub-video-downloader.vm_analytics.data_quality_audit`
  WHERE audit_key = (
    SELECT FORMAT_DATE('%Y-%m-%d', measurement_valid_through)
    FROM stage_measurement
  );

  INSERT INTO `tube-hub-video-downloader.vm_analytics.data_quality_audit`
  (
    audit_key,
    measurement_valid_through, finalized_through_date, measurement_valid_from, measurement_valid_days,
    canonical_users,
    install_rows, install_users, duplicate_install_rows, missing_install_dates,
    retention_users,
    snapshot_rows, snapshot_users, invalid_snapshot_dates, future_snapshot_rows, invalid_snapshot_age_mapping,
    ml_rows, ml_users, labeled_rows, unlabeled_rows, invalid_unobservable_labels, missing_observable_labels,
    snapshot_ml_row_diff, canonical_install_user_diff, install_retention_user_diff,
    unmapped_event_types, unmapped_event_count,
    data_lag_days, error_count, warning_count, errors, warnings, status, audited_at
  )
  WITH measurement AS (SELECT * FROM stage_measurement),
  watermark AS (SELECT * FROM stage_watermark),
  stats AS (
    SELECT
      FORMAT_DATE('%Y-%m-%d', m.measurement_valid_through) AS audit_key,
      m.measurement_valid_through,
      w.finalized_through_date,
      m.measurement_valid_from,
      m.measurement_valid_days,
      (SELECT COUNT(DISTINCT logical_user_id) FROM `tube-hub-video-downloader.vm_analytics.user_install_base`) AS canonical_users,
      (SELECT COUNT(*) FROM `tube-hub-video-downloader.vm_analytics.user_install_base`) AS install_rows,
      (SELECT COUNT(DISTINCT logical_user_id) FROM `tube-hub-video-downloader.vm_analytics.user_install_base`) AS install_users,
      (SELECT COUNT(*) - COUNT(DISTINCT logical_user_id) FROM `tube-hub-video-downloader.vm_analytics.user_install_base`) AS duplicate_install_rows,
      (SELECT COUNTIF(install_date IS NULL) FROM `tube-hub-video-downloader.vm_analytics.user_install_base`) AS missing_install_dates,
      (SELECT COUNT(DISTINCT logical_user_id) FROM `tube-hub-video-downloader.vm_analytics.user_retention_cohort`) AS retention_users,
      (SELECT COUNT(*) FROM `tube-hub-video-downloader.vm_analytics.user_feature_snapshots`) AS snapshot_rows,
      (SELECT COUNT(DISTINCT logical_user_id) FROM `tube-hub-video-downloader.vm_analytics.user_feature_snapshots`) AS snapshot_users,
      (SELECT COUNTIF(snapshot_date < install_date) FROM `tube-hub-video-downloader.vm_analytics.user_feature_snapshots`) AS invalid_snapshot_dates,
      (SELECT COUNTIF(snapshot_date > m.measurement_valid_through) FROM `tube-hub-video-downloader.vm_analytics.user_feature_snapshots`) AS future_snapshot_rows,
      (SELECT COUNTIF(snapshot_date != DATE_ADD(install_date, INTERVAL snapshot_age_day DAY)) FROM `tube-hub-video-downloader.vm_analytics.user_feature_snapshots`) AS invalid_snapshot_age_mapping,
      -- Frozen ML table read from metadata only; unmapped_events is refreshed in step 4a (0 GA4 rescan)
      COALESCE((SELECT row_count FROM `tube-hub-video-downloader.vm_analytics.__TABLES__` WHERE table_id = 'final_ml_features'), 0) AS ml_rows,
      0 AS ml_users,
      0 AS labeled_rows,
      0 AS unlabeled_rows,
      0 AS invalid_unobservable_labels,
      0 AS missing_observable_labels,
      (SELECT COUNT(*) FROM `tube-hub-video-downloader.vm_analytics.unmapped_events`) AS unmapped_event_types,
      (SELECT COALESCE(SUM(event_count), 0) FROM `tube-hub-video-downloader.vm_analytics.unmapped_events`) AS unmapped_event_count,
      DATE_DIFF(CURRENT_DATE('Asia/Ho_Chi_Minh'), m.measurement_valid_through, DAY) AS data_lag_days
    FROM measurement m
    CROSS JOIN watermark w
  ),
  derived AS (
    SELECT
      *,
      0 AS snapshot_ml_row_diff,
      0 AS canonical_install_user_diff,
      retention_users - install_users AS install_retention_user_diff
    FROM stats
  ),
  quality AS (
    SELECT
      *,
      ARRAY_CONCAT(
        IF(measurement_valid_through > finalized_through_date, ['MEASUREMENT_AFTER_FINALIZED_WATERMARK'], ARRAY<STRING>[]),
        IF(duplicate_install_rows != 0, ['DUPLICATE_INSTALL_ROWS'], ARRAY<STRING>[]),
        IF(missing_install_dates != 0, ['MISSING_INSTALL_DATE'], ARRAY<STRING>[]),
        IF(install_retention_user_diff != 0, ['INSTALL_RETENTION_USER_MISMATCH'], ARRAY<STRING>[]),
        IF(invalid_snapshot_dates != 0, ['INVALID_SNAPSHOT_DATE'], ARRAY<STRING>[]),
        IF(future_snapshot_rows != 0, ['FUTURE_SNAPSHOT_ROWS'], ARRAY<STRING>[]),
        IF(invalid_snapshot_age_mapping != 0, ['INVALID_SNAPSHOT_AGE_MAPPING'], ARRAY<STRING>[])
      ) AS errors,
      ARRAY_CONCAT(
        IF(data_lag_days > 2, ['GA4_DATA_LAG_OVER_2_DAYS'], ARRAY<STRING>[]),
        ['FINOPS_V3_INCREMENTAL_ML_FROZEN']
      ) AS warnings
    FROM derived
  )
  SELECT
    audit_key,
    measurement_valid_through, finalized_through_date, measurement_valid_from, measurement_valid_days,
    canonical_users,
    install_rows, install_users, duplicate_install_rows, missing_install_dates,
    retention_users,
    snapshot_rows, snapshot_users, invalid_snapshot_dates, future_snapshot_rows, invalid_snapshot_age_mapping,
    ml_rows, ml_users, labeled_rows, unlabeled_rows, invalid_unobservable_labels, missing_observable_labels,
    snapshot_ml_row_diff, canonical_install_user_diff, install_retention_user_diff,
    unmapped_event_types, unmapped_event_count,
    data_lag_days,
    ARRAY_LENGTH(errors) AS error_count,
    ARRAY_LENGTH(warnings) AS warning_count,
    errors, warnings,
    IF(ARRAY_LENGTH(errors) = 0, 'PASS', 'FAIL') AS status,
    CURRENT_TIMESTAMP() AS audited_at
  FROM quality;

  -- Hard safety gate
  ASSERT (
    SELECT status = 'PASS'
    FROM `tube-hub-video-downloader.vm_analytics.v_data_quality_latest`
  ) AS 'VM Analytics Daily Refresh V2 failed data-quality validation';

END;

CREATE OR REPLACE PROCEDURE `tube-hub-video-downloader`.vm_analytics.sp_bi_revenue_v1(p_full_backfill BOOL)
OPTIONS(strict_mode=false)
BEGIN
  DECLARE t_max STRING;
  DECLARE s_from STRING;
  SET t_max = (SELECT MAX(SUBSTR(table_name, 8))
               FROM `tube-hub-video-downloader.analytics_563743979.INFORMATION_SCHEMA.TABLES`
               WHERE REGEXP_CONTAINS(table_name, r'^events_[0-9]{8}$'));
  IF t_max IS NULL THEN RETURN; END IF;
  SET s_from = IF(p_full_backfill, '20000101',
                  FORMAT_DATE('%Y%m%d', DATE_SUB(PARSE_DATE('%Y%m%d', t_max), INTERVAL 5 DAY)));

  CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.bi_revenue_day` (
    ga4_date DATE, ict_date DATE, event_name STRING, revenue_type STRING, ad_format STRING, ad_unit STRING,
    product_id STRING, is_subscription BOOL, currency STRING, events INT64, users INT64,
    revenue_usd FLOAT64, value_missing_events INT64, non_usd_ad_events INT64, generated_at TIMESTAMP)
  PARTITION BY ga4_date;

  DELETE FROM `tube-hub-video-downloader.vm_analytics.bi_revenue_day`
  WHERE ga4_date >= PARSE_DATE('%Y%m%d', s_from);

  INSERT INTO `tube-hub-video-downloader.vm_analytics.bi_revenue_day`
  WITH e AS (
    SELECT PARSE_DATE('%Y%m%d', event_date) ga4_date,
      DATE(TIMESTAMP_MICROS(event_timestamp), 'Asia/Ho_Chi_Minh') ict_date,
      event_name, user_pseudo_id, COALESCE(app_info.version, 'unknown') app_version, event_value_in_usd,
      (SELECT value.string_value FROM UNNEST(event_params) WHERE key = 'currency' LIMIT 1) currency,
      (SELECT COALESCE(value.double_value, value.float_value, CAST(value.int_value AS FLOAT64))
         FROM UNNEST(event_params) WHERE key = 'value' LIMIT 1) v,
      UPPER(COALESCE((SELECT value.string_value FROM UNNEST(event_params) WHERE key = 'format' LIMIT 1),
                     (SELECT value.string_value FROM UNNEST(event_params) WHERE key = 'ad_format' LIMIT 1))) fmt,
      COALESCE((SELECT value.string_value FROM UNNEST(event_params) WHERE key = 'placement' LIMIT 1),
               (SELECT value.string_value FROM UNNEST(event_params) WHERE key = 'ad_unit_name' LIMIT 1)) unit,
      (SELECT value.string_value FROM UNNEST(event_params) WHERE key = 'product_id' LIMIT 1) product_id,
      (SELECT COALESCE(value.int_value, SAFE_CAST(value.string_value AS INT64))
         FROM UNNEST(event_params) WHERE key = 'subscription' LIMIT 1) = 1 is_sub
    FROM `tube-hub-video-downloader.analytics_563743979.events_*`
    WHERE _TABLE_SUFFIX BETWEEN s_from AND t_max AND REGEXP_CONTAINS(_TABLE_SUFFIX, r'^\d{8}$')
      AND event_name IN ('ad_impression', 'ad_revenue_paid', 'in_app_purchase')),
  ad_scope AS (
    SELECT user_pseudo_id, app_version, ict_date,
      LOGICAL_OR(event_name = 'ad_revenue_paid') AS has_paid
    FROM e
    WHERE event_name IN ('ad_impression', 'ad_revenue_paid')
    GROUP BY 1, 2, 3),
  canon AS (
    SELECT e.*,
      CASE
        WHEN e.event_name = 'in_app_purchase' THEN IF(COALESCE(e.is_sub, FALSE), 'IAP_SUBSCRIPTION_PURCHASE', 'IAP_ONE_TIME_PURCHASE')
        WHEN e.event_name = 'ad_revenue_paid' THEN 'AD_REVENUE'
        WHEN e.event_name = 'ad_impression' AND NOT COALESCE(s.has_paid, FALSE) THEN 'AD_REVENUE'
        ELSE 'AD_IMPRESSION_DUPLICATE_EXCLUDED'
      END AS revenue_type
    FROM e
    LEFT JOIN ad_scope s USING (user_pseudo_id, app_version, ict_date))
  SELECT ga4_date, ict_date, event_name, revenue_type,
    IF(fmt = 'INTER', 'INTERSTITIAL', fmt), unit, product_id, COALESCE(is_sub, FALSE), currency,
    COUNT(*), COUNT(DISTINCT user_pseudo_id),
    SUM(CASE WHEN event_name = 'in_app_purchase' THEN event_value_in_usd
             WHEN currency = 'USD' THEN v END),
    COUNTIF(IF(event_name = 'in_app_purchase', event_value_in_usd, v) IS NULL),
    COUNTIF(event_name != 'in_app_purchase' AND revenue_type = 'AD_REVENUE' AND COALESCE(currency, '') != 'USD'),
    CURRENT_TIMESTAMP()
  FROM canon
  WHERE revenue_type != 'AD_IMPRESSION_DUPLICATE_EXCLUDED'
  GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9;

  -- External references entered by the owner (Firebase / GA4 UI / AdMob / Play Console), GA4 property-date basis.
  CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.bi_revenue_external_reference` (
    period_start DATE, period_end DATE, date_basis STRING, metric STRING, reference_value_usd FLOAT64,
    precision STRING, tolerance_usd FLOAT64, source STRING, note STRING, entered_at TIMESTAMP);

  -- Reconciliation gate vs external references.
  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_revenue_recon` AS
  WITH r AS (SELECT * FROM `tube-hub-video-downloader.vm_analytics.bi_revenue_external_reference`),
  d AS (
    SELECT r.period_start, r.period_end, r.metric,
      SUM(IF((r.metric = 'AD_REVENUE' AND b.revenue_type = 'AD_REVENUE')
          OR (r.metric = 'IAP_REVENUE' AND b.event_name = 'in_app_purchase'), b.revenue_usd, 0)) dashboard_ga4_date,
      SUM(IF(r.metric = 'AD_REVENUE' AND b.event_name = 'ad_revenue_paid', b.revenue_usd, 0)) ad_revenue_paid_ga4_date
    FROM r JOIN `tube-hub-video-downloader.vm_analytics.bi_revenue_day` b
      ON b.ga4_date BETWEEN r.period_start AND r.period_end
    GROUP BY 1, 2, 3)
  SELECT r.*, d.dashboard_ga4_date AS dashboard_value_usd, d.ad_revenue_paid_ga4_date,
    d.dashboard_ga4_date - r.reference_value_usd AS diff_usd,
    SAFE_DIVIDE(d.dashboard_ga4_date - r.reference_value_usd, r.reference_value_usd) AS diff_rate,
    CASE WHEN d.dashboard_ga4_date IS NULL THEN 'NO_DATA'
         WHEN ABS(d.dashboard_ga4_date - r.reference_value_usd) <= r.tolerance_usd THEN 'PASS'
         WHEN r.precision = 'ROUNDED' THEN 'UNRESOLVED_OUTSIDE_ROUNDING_RANGE'
         ELSE 'FAIL' END AS status,
    CURRENT_TIMESTAMP() AS checked_at
  FROM r LEFT JOIN d USING (period_start, period_end, metric);
END;

CREATE OR REPLACE PROCEDURE `tube-hub-video-downloader`.vm_analytics.sp_bi_refresh_v1(p_full_backfill BOOL)
OPTIONS(strict_mode=false)
BEGIN
  DECLARE t_max STRING;
  DECLARE s_from STRING;
  DECLARE d_to DATE;
  DECLARE d_from DATE;
  DECLARE fin_through DATE;
  DECLARE valid_from DATE;

  SET t_max = (
    SELECT MAX(SUBSTR(table_name, 8))
    FROM `tube-hub-video-downloader.analytics_563743979.INFORMATION_SCHEMA.TABLES`
    WHERE REGEXP_CONTAINS(table_name, r'^events_[0-9]{8}$'));
  IF t_max IS NULL THEN RETURN; END IF;
  SET d_to = PARSE_DATE('%Y%m%d', t_max);
  SET s_from = IF(p_full_backfill, '20000101', FORMAT_DATE('%Y%m%d', DATE_SUB(d_to, INTERVAL 5 DAY)));
  SET d_from = IF(p_full_backfill, DATE '2000-01-01', DATE_SUB(d_to, INTERVAL 4 DAY));
  -- GA4 daily tables keep receiving late events for ~72h: only dates <= T-3 are FINALIZED.
  -- FINALIZED rule (2026-11-25 v2): GA4 accepts late events for 72 h after a property day ends.
  -- Tube Hub property day D is UTC-5 (ends D+1 05:00 UTC = 12:00 ICT), so D is final once now >= D+4 06:00 UTC.
  -- Evaluated at run time and capped at the newest table; this run re-reads those days, so their late events are included.
  -- Also capped at newest table - 3: GA4 rewrites recent tables with late events when newer tables are exported, even if that export is late.
  SET fin_through = LEAST(DATE_SUB(d_to, INTERVAL 3 DAY), DATE_SUB(DATE(TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 6 HOUR)), INTERVAL 4 DAY));
  SET valid_from = (SELECT measurement_valid_from FROM `tube-hub-video-downloader.vm_analytics.pipeline_settings`
                    WHERE config_id = 'default' AND enabled QUALIFY ROW_NUMBER() OVER (ORDER BY updated_at DESC) = 1);

  -- ---------- 1. Identity pairs (incremental union == full-history v_identity_map) ----------
  CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.bi_identity_pairs`
    (user_pseudo_id STRING, user_id STRING, first_seen TIMESTAMP, last_seen TIMESTAMP)
    CLUSTER BY user_pseudo_id;
  MERGE `tube-hub-video-downloader.vm_analytics.bi_identity_pairs` T
  USING (
    SELECT user_pseudo_id, user_id, MIN(TIMESTAMP_MICROS(event_timestamp)) f, MAX(TIMESTAMP_MICROS(event_timestamp)) l
    FROM `tube-hub-video-downloader.analytics_563743979.events_*`
    WHERE _TABLE_SUFFIX BETWEEN s_from AND t_max AND REGEXP_CONTAINS(_TABLE_SUFFIX, r'^\d{8}$')
      AND user_pseudo_id IS NOT NULL AND user_id IS NOT NULL
    GROUP BY 1, 2) S
  ON T.user_pseudo_id = S.user_pseudo_id AND T.user_id = S.user_id
  WHEN MATCHED THEN UPDATE SET first_seen = LEAST(T.first_seen, S.f), last_seen = GREATEST(T.last_seen, S.l)
  WHEN NOT MATCHED THEN INSERT VALUES (S.user_pseudo_id, S.user_id, S.f, S.l);

  CREATE TEMP TABLE idmap AS
  SELECT user_pseudo_id, IF(COUNT(DISTINCT user_id) = 1, ANY_VALUE(user_id), user_pseudo_id) AS logical_user_id
  FROM `tube-hub-video-downloader.vm_analytics.bi_identity_pairs` GROUP BY 1;

  -- ---------- 2. Event stage for the window ----------
  CREATE TEMP TABLE ev AS
  WITH raw AS (
    SELECT
      DATE(TIMESTAMP_MICROS(e.event_timestamp), 'Asia/Ho_Chi_Minh') AS activity_date,
      e.event_timestamp, e.user_first_touch_timestamp,
      e.user_pseudo_id, e.event_name, e.app_info.version AS app_version, e.geo.country AS country,
      e.event_value_in_usd,
      (SELECT value.string_value FROM UNNEST(e.event_params) WHERE key = 'result' LIMIT 1) AS result,
      (SELECT value.string_value FROM UNNEST(e.event_params) WHERE key = 'source' LIMIT 1) AS source,
      (SELECT value.string_value FROM UNNEST(e.event_params) WHERE key = 'error_type' LIMIT 1) AS error_type,
      COALESCE(
        (SELECT value.string_value FROM UNNEST(e.event_params) WHERE key = 'format' LIMIT 1),
        (SELECT value.string_value FROM UNNEST(e.event_params) WHERE key = 'ad_format' LIMIT 1)
      ) AS ad_format,
      COALESCE(
        (SELECT value.string_value FROM UNNEST(e.event_params) WHERE key = 'placement' LIMIT 1),
        (SELECT value.string_value FROM UNNEST(e.event_params) WHERE key = 'ad_unit_name' LIMIT 1)
      ) AS placement,
      (SELECT value.string_value FROM UNNEST(e.event_params) WHERE key = 'product_id' LIMIT 1) AS product_id,
      (SELECT value.string_value FROM UNNEST(e.event_params) WHERE key = 'surface' LIMIT 1) AS surface,
      (SELECT value.string_value FROM UNNEST(e.event_params) WHERE key = 'source_surface' LIMIT 1) AS source_surface,
      (SELECT value.string_value FROM UNNEST(e.event_params) WHERE key = 'trigger' LIMIT 1) AS trigger_type,
      (SELECT value.string_value FROM UNNEST(e.event_params) WHERE key = 'variant' LIMIT 1) AS variant,
      (SELECT value.string_value FROM UNNEST(e.event_params) WHERE key = 'action' LIMIT 1) AS action_name,
      (SELECT value.string_value FROM UNNEST(e.event_params) WHERE key = 'product_type' LIMIT 1) AS product_type,
      (SELECT value.string_value FROM UNNEST(e.event_params) WHERE key = 'offer_id' LIMIT 1) AS offer_id,
      (SELECT COALESCE(value.string_value, CAST(value.int_value AS STRING))
         FROM UNNEST(e.event_params) WHERE key = 'error_code' LIMIT 1) AS error_code,
      (SELECT COALESCE(value.int_value, SAFE_CAST(value.string_value AS INT64))
         FROM UNNEST(e.event_params) WHERE key = 'subscription' LIMIT 1) = 1 AS is_sub,
      (SELECT COALESCE(value.double_value, CAST(value.float_value AS FLOAT64), CAST(value.int_value AS FLOAT64))
         FROM UNNEST(e.event_params) WHERE key = 'value' LIMIT 1) AS param_value
    FROM `tube-hub-video-downloader.analytics_563743979.events_*` e
    WHERE _TABLE_SUFFIX BETWEEN s_from AND t_max AND REGEXP_CONTAINS(_TABLE_SUFFIX, r'^\d{8}$')
      AND e.user_pseudo_id IS NOT NULL
  ),
  v AS (
    SELECT r.*,
      COALESCE(SAFE_CAST(SPLIT(r.app_version, '.')[SAFE_OFFSET(0)] AS INT64), 0) AS v_major,
      COALESCE(SAFE_CAST(SPLIT(r.app_version, '.')[SAFE_OFFSET(1)] AS INT64), 0) AS v_minor,
      COALESCE(SAFE_CAST(SPLIT(r.app_version, '.')[SAFE_OFFSET(2)] AS INT64), 0) AS v_patch,
      COALESCE(LOGICAL_OR(r.event_name = 'ad_revenue_paid') OVER (
        PARTITION BY r.user_pseudo_id, COALESCE(r.app_version, 'unknown'), r.activity_date
      ), FALSE) AS has_ad_revenue_paid
    FROM raw r WHERE r.activity_date BETWEEN d_from AND d_to
  )
  SELECT
    v.activity_date, v.event_timestamp, v.user_first_touch_timestamp,
    COALESCE(i.logical_user_id, v.user_pseudo_id) AS logical_user_id,
    v.event_name, v.app_version, v.country, v.event_value_in_usd, v.result, v.error_type,
    REPLACE(LOWER(COALESCE(v.source, 'unknown')), 'ı', 'i') AS source,
    v.ad_format, v.placement, v.product_id, v.surface, v.source_surface, v.trigger_type,
    v.variant, v.action_name, v.product_type, v.offer_id, v.error_code, v.is_sub, v.param_value,
    COALESCE(m.is_app_active, FALSE) AS is_app_active,
    (v.event_name = 'extract_result' AND UPPER(COALESCE(v.result, '')) = 'SUCCESS') AS is_extract_success,
    (v.event_name = 'download_result' AND UPPER(COALESCE(v.result, '')) = 'SUCCESS') AS is_download_success,
    (v.event_name = 'ad_revenue_paid' OR (v.event_name = 'ad_impression' AND NOT v.has_ad_revenue_paid)) AS is_canonical_ad_event
  FROM v
  LEFT JOIN idmap i USING (user_pseudo_id)
  LEFT JOIN `tube-hub-video-downloader.vm_analytics.event_semantic_map` m
    ON v.event_name = m.event_name AND m.enabled = TRUE
   AND (m.valid_from IS NULL OR v.activity_date >= m.valid_from)
   AND (m.valid_to IS NULL OR v.activity_date <= m.valid_to);

  -- ---------- 3. User-day fact ----------
  CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.bi_user_day` (
    activity_date DATE, logical_user_id STRING, is_active BOOL, events INT64, sessions INT64, screen_views INT64,
    extract_attempts INT64, extract_success INT64, extract_fail INT64, click_download INT64,
    download_attempts INT64, download_success INT64, download_fail INT64, browser_open INT64,
    ad_impressions INT64, ad_paid_events INT64, ad_revenue_usd FLOAT64, promo_impressions INT64, promo_clicks INT64,
    shop_views INT64, purchase_starts INT64, purchase_success INT64, iap_events INT64, iap_revenue_usd FLOAT64,
    app_remove INT64, app_version STRING, country STRING, generated_at TIMESTAMP, download_result_success INT64)
  PARTITION BY activity_date CLUSTER BY logical_user_id;
  DELETE FROM `tube-hub-video-downloader.vm_analytics.bi_user_day` WHERE activity_date BETWEEN d_from AND d_to;
  INSERT INTO `tube-hub-video-downloader.vm_analytics.bi_user_day`
  SELECT activity_date, logical_user_id, LOGICAL_OR(is_app_active), COUNT(*),
    COUNTIF(event_name = 'session_start'), COUNTIF(event_name = 'screen_view'),
    COUNTIF(event_name = 'extract_result'), COUNTIF(is_extract_success),
    COUNTIF(event_name = 'extract_result' AND UPPER(COALESCE(result, '')) = 'FAIL'), COUNTIF(event_name = 'click_download'),
    COUNTIF(event_name = 'download_result'), COUNTIF(is_download_success),
    COUNTIF(event_name = 'download_result' AND UPPER(COALESCE(result, '')) = 'FAIL'), COUNTIF(event_name = 'browser_open'),
    COUNTIF(is_canonical_ad_event), COUNTIF(event_name = 'ad_revenue_paid'),
    SUM(IF(is_canonical_ad_event, COALESCE(param_value, 0), 0)),
    COUNTIF(event_name = 'premium_promo_impression'), COUNTIF(event_name = 'premium_promo_click'),
    COUNTIF(event_name = 'shop_view'), COUNTIF(event_name = 'purchase_start'),
    COUNTIF(event_name = 'purchase_result' AND UPPER(COALESCE(result, '')) = 'SUCCESS'),
    COUNTIF(event_name = 'in_app_purchase'), SUM(IF(event_name = 'in_app_purchase', COALESCE(event_value_in_usd, 0), 0)),
    COUNTIF(event_name = 'app_remove'), MAX(app_version), ANY_VALUE(country), CURRENT_TIMESTAMP(),
    COUNTIF(event_name = 'download_result' AND UPPER(COALESCE(result, '')) = 'SUCCESS')
  FROM ev GROUP BY activity_date, logical_user_id;

  -- ---------- 4. Download/extract quality by platform & error ----------
  CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.bi_download_quality_day` (
    activity_date DATE, stage STRING, source STRING, result STRING, error_type STRING, events INT64, users INT64)
  PARTITION BY activity_date;
  DELETE FROM `tube-hub-video-downloader.vm_analytics.bi_download_quality_day` WHERE activity_date BETWEEN d_from AND d_to;
  INSERT INTO `tube-hub-video-downloader.vm_analytics.bi_download_quality_day`
  SELECT activity_date, IF(event_name = 'extract_result', 'EXTRACT', 'DOWNLOAD'), source,
    UPPER(COALESCE(result, 'UNKNOWN')), COALESCE(error_type, IF(UPPER(COALESCE(result, '')) = 'SUCCESS', NULL, 'UNSPECIFIED')),
    COUNT(*), COUNT(DISTINCT logical_user_id)
  FROM ev WHERE event_name IN ('extract_result', 'download_result') GROUP BY 1, 2, 3, 4, 5;

  -- ---------- 5. Ads revenue by format/placement ; IAP by product ----------
  CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.bi_ads_day` (
    activity_date DATE, ad_format STRING, placement STRING, paid_events INT64, revenue_usd FLOAT64, users INT64)
  PARTITION BY activity_date;
  DELETE FROM `tube-hub-video-downloader.vm_analytics.bi_ads_day` WHERE activity_date BETWEEN d_from AND d_to;
  INSERT INTO `tube-hub-video-downloader.vm_analytics.bi_ads_day`
  SELECT activity_date, UPPER(COALESCE(ad_format, 'UNKNOWN')), COALESCE(placement, 'unknown'), COUNT(*),
    SUM(COALESCE(param_value, 0)), COUNT(DISTINCT logical_user_id)
  FROM ev WHERE is_canonical_ad_event GROUP BY 1, 2, 3;

  CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.bi_iap_day` (
    activity_date DATE, product_id STRING, purchase_starts INT64, results_success INT64, results_cancel INT64,
    results_fail INT64, results_pending INT64, iap_events INT64, iap_revenue_usd FLOAT64, buyers INT64)
  PARTITION BY activity_date;
  DELETE FROM `tube-hub-video-downloader.vm_analytics.bi_iap_day` WHERE activity_date BETWEEN d_from AND d_to;
  INSERT INTO `tube-hub-video-downloader.vm_analytics.bi_iap_day`
  SELECT activity_date, COALESCE(product_id, 'unknown'),
    COUNTIF(event_name = 'purchase_start'),
    COUNTIF(event_name = 'purchase_result' AND UPPER(result) = 'SUCCESS'),
    COUNTIF(event_name = 'purchase_result' AND UPPER(result) IN ('CANCEL', 'CANCELLED')),
    COUNTIF(event_name = 'purchase_result' AND UPPER(result) = 'FAIL'),
    COUNTIF(event_name = 'purchase_result' AND UPPER(result) = 'PENDING'),
    COUNTIF(event_name = 'in_app_purchase'), SUM(IF(event_name = 'in_app_purchase', COALESCE(event_value_in_usd, 0), 0)),
    COUNT(DISTINCT IF(event_name = 'in_app_purchase', logical_user_id, NULL))
  FROM ev WHERE event_name IN ('purchase_start', 'purchase_result', 'in_app_purchase') GROUP BY 1, 2;

  -- ---------- 5b. Revenue source table (2026-11-25 reconciliation: ad revenue = ad_impression, as GA4/Firebase) ----------
  CALL `tube-hub-video-downloader.vm_analytics.sp_bi_revenue_v1`(p_full_backfill);

  -- ---------- 5c. Paywall & Checkout funnel by surface / placement / trigger / product (+ direct sku_impression & user-level CTR) ----------
  CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.bi_paywall_funnel_day` (
    activity_date DATE, surface STRING, placement STRING, trigger_type STRING, variant STRING,
    product_id STRING, product_type STRING, offer_id STRING,
    impressions INT64, clicks INT64, dismisses INT64,
    product_selects INT64, purchase_starts INT64, purchase_success INT64,
    purchase_cancel INT64, purchase_fail INT64, error_codes STRING,
    users INT64, generated_at TIMESTAMP, sku_impressions INT64,
    entry_clicks INT64, impression_users INT64, click_users INT64)
  PARTITION BY activity_date;
  ALTER TABLE `tube-hub-video-downloader.vm_analytics.bi_paywall_funnel_day`
    ADD COLUMN IF NOT EXISTS sku_impressions INT64;
  ALTER TABLE `tube-hub-video-downloader.vm_analytics.bi_paywall_funnel_day`
    ADD COLUMN IF NOT EXISTS entry_clicks INT64;
  ALTER TABLE `tube-hub-video-downloader.vm_analytics.bi_paywall_funnel_day`
    ADD COLUMN IF NOT EXISTS impression_users INT64;
  ALTER TABLE `tube-hub-video-downloader.vm_analytics.bi_paywall_funnel_day`
    ADD COLUMN IF NOT EXISTS click_users INT64;
  DELETE FROM `tube-hub-video-downloader.vm_analytics.bi_paywall_funnel_day` WHERE activity_date BETWEEN d_from AND d_to;
  INSERT INTO `tube-hub-video-downloader.vm_analytics.bi_paywall_funnel_day` (
    activity_date, surface, placement, trigger_type, variant,
    product_id, product_type, offer_id,
    impressions, clicks, dismisses,
    product_selects, purchase_starts, purchase_success,
    purchase_cancel, purchase_fail, error_codes,
    users, generated_at, sku_impressions,
    entry_clicks, impression_users, click_users
  )
  SELECT
    activity_date,
    COALESCE(NULLIF(TRIM(surface), ''), NULLIF(TRIM(source_surface), ''), 'UNKNOWN') AS surface,
    COALESCE(NULLIF(TRIM(placement), ''), '—') AS placement,
    COALESCE(NULLIF(TRIM(trigger_type), ''), '—') AS trigger_type,
    COALESCE(NULLIF(TRIM(variant), ''), '—') AS variant,
    COALESCE(NULLIF(TRIM(product_id), ''), '—') AS product_id,
    COALESCE(NULLIF(TRIM(product_type), ''), '—') AS product_type,
    COALESCE(NULLIF(TRIM(offer_id), ''), '—') AS offer_id,
    COUNTIF(event_name = 'premium_promo_impression') AS impressions,
    COUNTIF(event_name = 'premium_promo_click'
      AND NOT (COALESCE(action_name, '') = 'premium_tap'
               OR (COALESCE(surface, '') = 'SHOP' AND COALESCE(placement, '') != 'fullscreen'))) AS clicks,
    COUNTIF(event_name = 'premium_promo_dismiss') AS dismisses,
    COUNTIF(event_name = 'product_select') AS product_selects,
    COUNTIF(event_name = 'purchase_start') AS purchase_starts,
    COUNTIF(event_name = 'purchase_result' AND UPPER(COALESCE(result, '')) = 'SUCCESS') AS purchase_success,
    COUNTIF(event_name = 'purchase_result' AND UPPER(COALESCE(result, '')) IN ('CANCEL', 'CANCELLED')) AS purchase_cancel,
    COUNTIF(event_name = 'purchase_result' AND UPPER(COALESCE(result, '')) = 'FAIL') AS purchase_fail,
    STRING_AGG(DISTINCT IF(event_name = 'purchase_result' AND UPPER(COALESCE(result, '')) = 'FAIL', error_code, NULL), ', ' ORDER BY IF(event_name = 'purchase_result' AND UPPER(COALESCE(result, '')) = 'FAIL', error_code, NULL)) AS error_codes,
    COUNT(DISTINCT logical_user_id) AS users,
    CURRENT_TIMESTAMP() AS generated_at,
    COUNTIF(event_name = 'sku_impression') AS sku_impressions,
    COUNTIF(event_name = 'premium_promo_click'
      AND (COALESCE(action_name, '') = 'premium_tap'
           OR (COALESCE(surface, '') = 'SHOP' AND COALESCE(placement, '') != 'fullscreen'))) AS entry_clicks,
    COUNT(DISTINCT IF(event_name = 'premium_promo_impression', logical_user_id, NULL)) AS impression_users,
    COUNT(DISTINCT IF(event_name = 'premium_promo_click'
      AND NOT (COALESCE(action_name, '') = 'premium_tap'
               OR (COALESCE(surface, '') = 'SHOP' AND COALESCE(placement, '') != 'fullscreen')), logical_user_id, NULL)) AS click_users
  FROM ev
  WHERE event_name IN ('premium_promo_impression', 'premium_promo_click', 'premium_promo_dismiss', 'sku_impression', 'product_select', 'purchase_start', 'purchase_result')
  GROUP BY 1, 2, 3, 4, 5, 6, 7, 8;

  -- ---------- 5d. Time-to-Purchase distribution (first_open -> in_app_purchase: Day 0, Day 1, Day 2...) ----------
  CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.bi_purchase_timing` (
    purchase_date DATE, purchase_day INT64, day_bucket STRING, day_bucket_order INT64,
    sub_day0_bucket STRING, product_id STRING, is_subscription BOOL, source_surface STRING,
    orders INT64, buyers INT64, revenue_usd FLOAT64, avg_hours_since_install FLOAT64, generated_at TIMESTAMP)
  PARTITION BY purchase_date;
  DELETE FROM `tube-hub-video-downloader.vm_analytics.bi_purchase_timing` WHERE purchase_date BETWEEN d_from AND d_to;
  INSERT INTO `tube-hub-video-downloader.vm_analytics.bi_purchase_timing`
  WITH iap AS (
    SELECT
      activity_date AS purchase_date,
      logical_user_id,
      event_timestamp,
      user_first_touch_timestamp,
      COALESCE(product_id, 'unknown') AS product_id,
      COALESCE(is_sub, FALSE) AS is_subscription,
      COALESCE(event_value_in_usd, 0.0) AS revenue_usd,
      ROW_NUMBER() OVER (ORDER BY event_timestamp, logical_user_id) AS iap_seq
    FROM ev
    WHERE event_name = 'in_app_purchase'
  ),
  pr AS (
    SELECT logical_user_id, COALESCE(product_id, 'unknown') AS product_id,
      COALESCE(source_surface, 'UNKNOWN') AS source_surface, event_timestamp
    FROM ev
    WHERE event_name = 'purchase_result' AND UPPER(COALESCE(result, '')) = 'SUCCESS'
  ),
  matched AS (
    SELECT
      i.*,
      COALESCE(pr.source_surface, 'UNKNOWN') AS source_surface,
      GREATEST(0.0, SAFE_DIVIDE(i.event_timestamp - COALESCE(i.user_first_touch_timestamp, UNIX_MICROS(b.install_ts_utc)), 3600000000.0)) AS hrs
    FROM iap i
    LEFT JOIN `tube-hub-video-downloader.vm_analytics.user_install_base` b
      ON b.logical_user_id = i.logical_user_id
    LEFT JOIN pr
      ON pr.logical_user_id = i.logical_user_id
     AND pr.product_id = i.product_id
     AND ABS(pr.event_timestamp - i.event_timestamp) <= 600000000
    QUALIFY ROW_NUMBER() OVER (PARTITION BY i.iap_seq ORDER BY ABS(COALESCE(pr.event_timestamp, 0) - i.event_timestamp)) = 1
  ),
  bucketed AS (
    SELECT
      purchase_date,
      logical_user_id,
      product_id,
      is_subscription,
      source_surface,
      revenue_usd,
      hrs,
      CAST(FLOOR(hrs / 24.0) AS INT64) AS purchase_day
    FROM matched
  )
  SELECT
    purchase_date,
    purchase_day,
    CASE
      WHEN purchase_day = 0 THEN 'Day 0 (<24h)'
      WHEN purchase_day = 1 THEN 'Day 1 (24–48h)'
      WHEN purchase_day = 2 THEN 'Day 2 (48–72h)'
      WHEN purchase_day BETWEEN 3 AND 7 THEN CONCAT('Day ', CAST(purchase_day AS STRING))
      WHEN purchase_day BETWEEN 8 AND 14 THEN 'Day 8–14'
      WHEN purchase_day BETWEEN 15 AND 30 THEN 'Day 15–30'
      ELSE 'Day 30+'
    END AS day_bucket,
    CASE
      WHEN purchase_day BETWEEN 0 AND 7 THEN purchase_day
      WHEN purchase_day BETWEEN 8 AND 14 THEN 8
      WHEN purchase_day BETWEEN 15 AND 30 THEN 9
      ELSE 10
    END AS day_bucket_order,
    CASE
      WHEN purchase_day > 0 THEN NULL
      WHEN hrs < 1.0 THEN '< 1 giờ'
      WHEN hrs < 6.0 THEN '1–6 giờ'
      ELSE '6–24 giờ'
    END AS sub_day0_bucket,
    product_id,
    is_subscription,
    source_surface,
    COUNT(*) AS orders,
    COUNT(DISTINCT logical_user_id) AS buyers,
    SUM(revenue_usd) AS revenue_usd,
    AVG(hrs) AS avg_hours_since_install,
    CURRENT_TIMESTAMP() AS generated_at
  FROM bucketed
  GROUP BY 1, 2, 3, 4, 5, 6, 7, 8;

  -- ---------- 6. Daily KPI with explicit data status ----------
  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_daily_kpi` AS
  WITH a AS (
    SELECT activity_date AS report_date,
      COUNTIF(is_active) AS dau, COUNT(*) AS users_with_events,
      SUM(sessions) sessions, SUM(extract_attempts) extract_attempts, SUM(extract_success) extract_success,
      SUM(extract_fail) extract_fail, SUM(click_download) click_download, SUM(download_attempts) download_attempts,
      SUM(download_success) download_success, SUM(download_fail) download_fail,
      COUNTIF(download_success > 0) AS downloaders,
      SUM(ad_impressions) ad_impressions, COUNTIF(ad_impressions > 0) ad_viewers,
      SUM(ad_revenue_usd) ad_revenue_usd, SUM(promo_impressions) promo_impressions, SUM(promo_clicks) promo_clicks,
      SUM(shop_views) shop_views, SUM(purchase_starts) purchase_starts, SUM(purchase_success) purchase_success,
      SUM(iap_events) iap_events, SUM(iap_revenue_usd) iap_revenue_usd, COUNTIF(iap_events > 0) buyers,
      SUM(app_remove) app_remove,
      COUNTIF(is_active AND ad_impressions > 0) active_ad_viewers,
      SUM(IF(NOT is_active, ad_impressions, 0)) ad_impressions_without_active_marker,
      COUNTIF(is_active AND ad_impressions = 0) ad_bucket_0,
      COUNTIF(is_active AND ad_impressions BETWEEN 1 AND 5) ad_bucket_1_5,
      COUNTIF(is_active AND ad_impressions BETWEEN 6 AND 10) ad_bucket_6_10,
      COUNTIF(is_active AND ad_impressions BETWEEN 11 AND 20) ad_bucket_11_20,
      COUNTIF(is_active AND ad_impressions BETWEEN 21 AND 30) ad_bucket_21_30,
      COUNTIF(is_active AND ad_impressions BETWEEN 31 AND 50) ad_bucket_31_50,
      COUNTIF(is_active AND ad_impressions > 50) ad_bucket_50_plus,
      SUM(download_result_success) normalized_download_result_success
    FROM `tube-hub-video-downloader.vm_analytics.bi_user_day` GROUP BY 1),
  n AS (SELECT install_date AS report_date, COUNT(DISTINCT logical_user_id) new_users
        FROM `tube-hub-video-downloader.vm_analytics.user_install_base` GROUP BY 1),
  rv AS (SELECT ict_date AS report_date,
           SUM(IF(revenue_type = 'AD_REVENUE', revenue_usd, 0)) ad_rev,
           SUM(IF(event_name = 'ad_revenue_paid', revenue_usd, 0)) ad_rev_paid,
           SUM(IF(event_name = 'in_app_purchase', revenue_usd, 0)) iap_rev,
           SUM(IF(revenue_type = 'IAP_SUBSCRIPTION_PURCHASE', revenue_usd, 0)) iap_sub_rev,
           SUM(IF(revenue_type = 'IAP_ONE_TIME_PURCHASE', revenue_usd, 0)) iap_one_time_rev,
           SUM(IF(event_name = 'in_app_purchase', events, 0)) iap_purchase_events
         FROM `tube-hub-video-downloader.vm_analytics.bi_revenue_day` GROUP BY 1),
  a2 AS (SELECT a.* REPLACE (COALESCE(rv.ad_rev, 0) AS ad_revenue_usd),
           a.ad_revenue_usd AS ad_revenue_paid_usd_diagnostic,
           a.iap_revenue_usd AS iap_revenue_usd_user_day_check,
           COALESCE(rv.iap_sub_rev, 0) AS iap_subscription_purchase_usd,
           COALESCE(rv.iap_one_time_rev, 0) AS iap_one_time_purchase_usd,
           CAST(NULL AS FLOAT64) AS iap_renewal_usd_not_observable,
           CAST(NULL AS FLOAT64) AS iap_refund_usd_not_observable,
           COALESCE(rv.iap_rev, 0) AS iap_revenue_usd_revenue_table
         FROM a LEFT JOIN rv USING (report_date))
  SELECT a.*, IFNULL(n.new_users, 0) AS new_users,
    SAFE_DIVIDE(a.normalized_download_result_success, a.download_attempts) AS download_success_rate,
    SAFE_DIVIDE(a.extract_success, a.extract_attempts) AS extract_success_rate,
    SAFE_DIVIDE(a.ad_impressions, a.dau) AS ads_per_dau,
    SAFE_DIVIDE(a.ad_revenue_usd, a.dau) AS ad_arpdau_usd,
    SAFE_DIVIDE(a.ad_revenue_usd + a.iap_revenue_usd, a.dau) AS total_arpdau_usd,
    SAFE_DIVIDE(a.purchase_success, a.purchase_starts) AS purchase_success_rate,
    CASE WHEN a.report_date < valid_from THEN 'LEFT_CENSORED'
         WHEN a.report_date > fin_through THEN 'PROVISIONAL'
         ELSE 'FINALIZED' END AS data_status,
    CAST(NULL AS STRING) AS instrumentation_note,
    d_to AS ga4_last_table_date, fin_through AS finalized_through, CURRENT_TIMESTAMP() AS generated_at
  FROM a2 AS a LEFT JOIN n USING (report_date);

  -- Automated revenue reconciliation gate (fails the scheduled query -> failure e-mail).
  ASSERT (SELECT COUNTIF(ABS(iap_revenue_usd - iap_revenue_usd_revenue_table) > 0.005
                         OR ABS(iap_revenue_usd - (iap_subscription_purchase_usd + iap_one_time_purchase_usd)) > 0.005)
          FROM `tube-hub-video-downloader.vm_analytics.bi_daily_kpi`) = 0
    AS 'REVENUE_GATE: IAP revenue differs between user-day fact and revenue table';
  ASSERT (SELECT ABS(COALESCE(SUM(ad_revenue_usd), 0) - COALESCE((SELECT SUM(revenue_usd) FROM `tube-hub-video-downloader.vm_analytics.bi_revenue_day` WHERE revenue_type = 'AD_REVENUE'
                    AND ict_date BETWEEN (SELECT MIN(report_date) FROM `tube-hub-video-downloader.vm_analytics.bi_daily_kpi`) AND d_to), 0)) <= 0.01
          FROM `tube-hub-video-downloader.vm_analytics.bi_daily_kpi`)
    AS 'REVENUE_GATE: ad revenue KPI does not equal canonical AD_REVENUE (ad_revenue_paid primary, ad_impression fallback)';
  ASSERT (SELECT COUNTIF(non_usd_ad_events > 0 OR (event_name = 'in_app_purchase' AND value_missing_events > 0)) = 0
          FROM `tube-hub-video-downloader.vm_analytics.bi_revenue_day`
          WHERE ga4_date >= DATE_SUB(fin_through, INTERVAL 7 DAY))
    AS 'REVENUE_GATE: non-USD ad revenue or IAP without USD value in recent data';

  -- ---------- 7. Segments: current vs previous 7 finalized days ----------
  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_segment_trend` AS
  WITH ud AS (
    SELECT u.*, b.install_date, b.install_country,
      CASE WHEN u.activity_date BETWEEN DATE_SUB(d_to, INTERVAL 6 DAY) AND d_to THEN 'CUR'
           WHEN u.activity_date BETWEEN DATE_SUB(d_to, INTERVAL 13 DAY) AND DATE_SUB(d_to, INTERVAL 7 DAY) THEN 'PREV' END AS period
    FROM `tube-hub-video-downloader.vm_analytics.bi_user_day` u
    LEFT JOIN `tube-hub-video-downloader.vm_analytics.user_install_base` b USING (logical_user_id)
    WHERE u.activity_date BETWEEN GREATEST(valid_from, DATE_SUB(d_to, INTERVAL 13 DAY)) AND d_to AND u.is_active),
  pu AS (
    SELECT period, logical_user_id, COUNT(*) active_days, SUM(download_success) dl, SUM(ad_impressions) ads,
      SUM(iap_events) iap, ANY_VALUE(install_country) country, MAX(app_version) app_version,
      DATE_DIFF(MAX(activity_date), MIN(install_date), DAY) age_days
    FROM ud WHERE period IS NOT NULL GROUP BY 1, 2),
  dims AS (
    SELECT period, logical_user_id, 'usage_tier' dim,
      CASE WHEN dl = 0 THEN '0 tải' WHEN dl <= 3 THEN '1-3 tải' WHEN dl <= 10 THEN '4-10 tải' ELSE '>10 tải' END seg FROM pu
    UNION ALL SELECT period, logical_user_id, 'activity_tier',
      CASE WHEN active_days = 1 THEN '1 ngày' WHEN active_days <= 3 THEN '2-3 ngày' ELSE '4-7 ngày' END FROM pu
    UNION ALL SELECT period, logical_user_id, 'ad_exposure',
      CASE WHEN ads = 0 THEN '0 ads' WHEN ads / active_days <= 5 THEN '1-5 ads/ngày' WHEN ads / active_days <= 15 THEN '6-15 ads/ngày' ELSE '>15 ads/ngày' END FROM pu
    UNION ALL SELECT period, logical_user_id, 'lifecycle',
      CASE WHEN age_days IS NULL THEN 'không rõ ngày cài' WHEN age_days <= 6 THEN 'mới (<7 ngày)' WHEN age_days <= 29 THEN '7-29 ngày' ELSE '≥30 ngày' END FROM pu
    UNION ALL SELECT period, logical_user_id, 'country', COALESCE(country, 'unknown') FROM pu
    UNION ALL SELECT period, logical_user_id, 'app_version', COALESCE(app_version, 'unknown') FROM pu
    UNION ALL SELECT period, logical_user_id, 'payer', IF(iap > 0, 'có mua IAP', 'không mua') FROM pu)
  SELECT dim, seg, COUNTIF(period = 'CUR') users_cur, COUNTIF(period = 'PREV') users_prev,
    SAFE_DIVIDE(COUNTIF(period = 'CUR') - COUNTIF(period = 'PREV'), COUNTIF(period = 'PREV')) AS change_rate,
    GREATEST(valid_from, DATE_SUB(d_to, INTERVAL 6 DAY)) cur_start, d_to cur_end,
    DATE_SUB(d_to, INTERVAL 13 DAY) prev_start, DATE_SUB(d_to, INTERVAL 7 DAY) prev_end,
    IF(d_to > fin_through, 'PROVISIONAL', 'FINALIZED') data_status, fin_through AS finalized_through, CURRENT_TIMESTAMP() generated_at
  FROM dims GROUP BY dim, seg
  HAVING users_cur + users_prev >= 50;

  -- ---------- 8. Retention drivers: D0 behaviour vs D1/D7 (observational) ----------
  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_retention_drivers` AS
  WITH d0 AS (
    SELECT c.logical_user_id, c.install_date,
      IF(c.mature_d1 AND c.observable_d1, c.app_retained_d1, NULL) r1,
      IF(c.mature_d7 AND c.observable_d7, c.app_retained_d7, NULL) r7,
      COALESCE(u.sessions, 0) s, COALESCE(u.download_success, 0) dl, COALESCE(u.download_fail, 0) dlf,
      COALESCE(u.extract_fail, 0) exf, COALESCE(u.extract_success, 0) ex, COALESCE(u.ad_impressions, 0) ads,
      COALESCE(u.promo_impressions, 0) promo, COALESCE(u.shop_views, 0) shop, COALESCE(u.iap_events, 0) iap
    FROM `tube-hub-video-downloader.vm_analytics.user_retention_cohort` c
    LEFT JOIN `tube-hub-video-downloader.vm_analytics.bi_user_day` u
      ON u.logical_user_id = c.logical_user_id AND u.activity_date = c.install_date
    WHERE c.install_date >= valid_from AND c.install_date <= fin_through),
  f AS (
    SELECT r1, r7, 'sessions_d0' feature, CASE WHEN s = 0 THEN '0' WHEN s = 1 THEN '1' WHEN s = 2 THEN '2' WHEN s <= 4 THEN '3-4' ELSE '5+' END bucket FROM d0
    UNION ALL SELECT r1, r7, 'download_success_d0', CASE WHEN dl = 0 THEN '0' WHEN dl = 1 THEN '1' WHEN dl <= 3 THEN '2-3' ELSE '4+' END FROM d0
    UNION ALL SELECT r1, r7, 'download_fail_d0', IF(dlf > 0, 'có lỗi tải', 'không lỗi tải') FROM d0
    UNION ALL SELECT r1, r7, 'extract_fail_d0', IF(exf > 0, 'có lỗi extract', 'không lỗi extract') FROM d0
    UNION ALL SELECT r1, r7, 'extract_no_download_d0', IF(ex > 0 AND dl = 0, 'extract nhưng không tải', IF(dl > 0, 'đã tải', 'không extract')) FROM d0
    UNION ALL SELECT r1, r7, 'ads_d0', CASE WHEN ads = 0 THEN '0' WHEN ads <= 5 THEN '1-5' WHEN ads <= 15 THEN '6-15' WHEN ads <= 30 THEN '16-30' ELSE '31+' END FROM d0
    UNION ALL SELECT r1, r7, 'premium_promo_d0', IF(promo > 0, 'thấy promo', 'không thấy promo') FROM d0
    UNION ALL SELECT r1, r7, 'shop_view_d0', IF(shop > 0, 'mở shop', 'không mở shop') FROM d0
    UNION ALL SELECT r1, r7, 'all_users', 'tất cả' FROM d0),
  g AS (
    SELECT feature, bucket, COUNTIF(r1 IS NOT NULL) n_d1, SUM(r1) ret_d1, COUNTIF(r7 IS NOT NULL) n_d7, SUM(r7) ret_d7
    FROM f GROUP BY 1, 2),
  base AS (SELECT SAFE_DIVIDE(ret_d1, n_d1) b1, SAFE_DIVIDE(ret_d7, n_d7) b7 FROM g WHERE feature = 'all_users')
  SELECT g.*, SAFE_DIVIDE(ret_d1, n_d1) d1_rate, SAFE_DIVIDE(ret_d7, n_d7) d7_rate,
    SAFE_DIVIDE(SAFE_DIVIDE(ret_d1, n_d1), base.b1) d1_lift, SAFE_DIVIDE(SAFE_DIVIDE(ret_d7, n_d7), base.b7) d7_lift,
    -- Wilson 95% interval half-width approximation for display
    1.96 * SQRT(SAFE_DIVIDE(SAFE_DIVIDE(ret_d1, n_d1) * (1 - SAFE_DIVIDE(ret_d1, n_d1)), n_d1)) d1_ci95,
    1.96 * SQRT(SAFE_DIVIDE(SAFE_DIVIDE(ret_d7, n_d7) * (1 - SAFE_DIVIDE(ret_d7, n_d7)), n_d7)) d7_ci95,
    valid_from cohort_from, fin_through cohort_to, 'OBSERVATIONAL_CORRELATION_NOT_CAUSAL' evidence_type,
    CURRENT_TIMESTAMP() generated_at
  FROM g CROSS JOIN base;

  -- ---------- 9. Anomalies on finalized days (|z| vs trailing 28 finalized days) ----------
  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_anomalies` AS
  WITH k AS (
    SELECT report_date, m.metric, m.value FROM `tube-hub-video-downloader.vm_analytics.bi_daily_kpi`,
    UNNEST([STRUCT('DAU' AS metric, CAST(dau AS FLOAT64) AS value), ('NEW_USERS', new_users), ('DOWNLOAD_SUCCESS', download_success),
            ('DOWNLOAD_SUCCESS_RATE', download_success_rate), ('EXTRACT_SUCCESS_RATE', extract_success_rate),
            ('ADS_PER_DAU', ads_per_dau), ('AD_ARPDAU_USD', ad_arpdau_usd), ('IAP_REVENUE_USD', iap_revenue_usd)]) m
    WHERE data_status = 'FINALIZED'),
  s AS (
    SELECT report_date, metric, value,
      AVG(value) OVER w mu, STDDEV(value) OVER w sd, COUNT(value) OVER w n
    FROM k WINDOW w AS (PARTITION BY metric ORDER BY UNIX_DATE(report_date) RANGE BETWEEN 28 PRECEDING AND 1 PRECEDING))
  SELECT report_date, metric, value, mu baseline_mean, sd baseline_sd, n baseline_days,
    SAFE_DIVIDE(value - mu, sd) z, ABS(SAFE_DIVIDE(value - mu, sd)) >= 3 AS is_anomaly, CURRENT_TIMESTAMP() generated_at
  FROM s WHERE report_date >= DATE_SUB(fin_through, INTERVAL 13 DAY) AND n >= 14;

  -- ---------- 10. ML shadow monitoring (no training, no scoring; model stays CLOSED/HOLD) ----------
  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_ml_shadow_monitor` AS
  WITH j AS (
    SELECT p.snapshot_age_day, p.score_band, p.retention_score s, c.app_retained_d7 y
    FROM `tube-hub-video-downloader.vm_analytics.d7_shadow_predictions_v1` p
    JOIN `tube-hub-video-downloader.vm_analytics.user_retention_cohort` c
      ON c.logical_user_id = p.logical_user_id AND c.install_date = p.install_date
    WHERE c.mature_d7 AND c.observable_d7 AND DATE(p.scored_at, 'Asia/Ho_Chi_Minh') < p.d7_date
      AND p.retention_score BETWEEN 0 AND 1),
  r AS (SELECT snapshot_age_day, s, y, RANK() OVER (PARTITION BY snapshot_age_day ORDER BY s) rk FROM j),
  agg AS (
    SELECT snapshot_age_day, COUNT(*) n, SUM(y) pos, AVG(y) prevalence, AVG(s) mean_score,
      AVG(POW(s - y, 2)) brier_model,
      SAFE_DIVIDE(SUM(IF(y = 1, rk, 0)) - SUM(y) * (SUM(y) + 1) / 2, SUM(y) * (COUNT(*) - SUM(y))) auc
    FROM r GROUP BY 1)
  SELECT 'OVERALL' level, CAST(a.snapshot_age_day AS STRING) snapshot_age_day, NULL score_band, a.n, a.pos, a.prevalence, a.mean_score,
    a.brier_model, a.prevalence * (1 - a.prevalence) AS brier_constant_baseline, a.auc,
    'SHADOW_MONITORING_ONLY__MODEL_D7_CLOSED_HOLD' status, CURRENT_TIMESTAMP() generated_at
  FROM agg a
  UNION ALL
  SELECT 'BAND', CAST(snapshot_age_day AS STRING), score_band, COUNT(*), SUM(y), AVG(y), AVG(s), AVG(POW(s - y, 2)), NULL, NULL,
    'SHADOW_MONITORING_ONLY__MODEL_D7_CLOSED_HOLD', CURRENT_TIMESTAMP()
  FROM j GROUP BY snapshot_age_day, score_band;

  -- ---------- 12. Ads exposure stratified by D0 sessions (controls the obvious usage confounder) ----------
  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_ads_stratified` AS
  WITH d0 AS (
    SELECT IF(c.mature_d7 AND c.observable_d7, c.app_retained_d7, NULL) r7,
      IF(c.mature_d1 AND c.observable_d1, c.app_retained_d1, NULL) r1,
      CASE WHEN COALESCE(u.sessions, 0) <= 1 THEN '≤1 phiên' WHEN u.sessions = 2 THEN '2 phiên' ELSE '3+ phiên' END stratum,
      SAFE_DIVIDE(COALESCE(u.ad_impressions, 0), GREATEST(COALESCE(u.sessions, 0), 1)) ads_per_session,
      COALESCE(u.download_success, 0) dl
    FROM `tube-hub-video-downloader.vm_analytics.user_retention_cohort` c
    LEFT JOIN `tube-hub-video-downloader.vm_analytics.bi_user_day` u
      ON u.logical_user_id = c.logical_user_id AND u.activity_date = c.install_date
    WHERE c.install_date >= valid_from AND c.install_date <= fin_through)
  SELECT stratum,
    CASE WHEN ads_per_session = 0 THEN '0' WHEN ads_per_session <= 3 THEN '1-3' WHEN ads_per_session <= 8 THEN '4-8' ELSE '9+' END ads_per_session_bucket,
    COUNTIF(r1 IS NOT NULL) n_d1, SAFE_DIVIDE(SUM(r1), COUNTIF(r1 IS NOT NULL)) d1_rate,
    COUNTIF(r7 IS NOT NULL) n_d7, SAFE_DIVIDE(SUM(r7), COUNTIF(r7 IS NOT NULL)) d7_rate,
    AVG(dl) avg_downloads_d0, 'OBSERVATIONAL_STRATIFIED_NOT_CAUSAL' evidence_type, CURRENT_TIMESTAMP() generated_at
  FROM d0 GROUP BY 1, 2;

  -- ---------- 13. Evidence-based insights (rules over materialized tables) ----------
  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_insights` AS
  WITH k7 AS (
    SELECT SUM(IF(report_date > DATE_SUB(fin_through, INTERVAL 7 DAY), new_users, 0)) nu_cur,
           SUM(IF(report_date <= DATE_SUB(fin_through, INTERVAL 7 DAY), new_users, 0)) nu_prev,
           AVG(IF(report_date > DATE_SUB(fin_through, INTERVAL 7 DAY), dau, NULL)) dau_cur,
           AVG(IF(report_date <= DATE_SUB(fin_through, INTERVAL 7 DAY), dau, NULL)) dau_prev,
           SUM(IF(report_date > DATE_SUB(fin_through, INTERVAL 7 DAY), purchase_starts, 0)) ps,
           SUM(IF(report_date > DATE_SUB(fin_through, INTERVAL 7 DAY), purchase_success, 0)) pss,
           SUM(IF(report_date > DATE_SUB(fin_through, INTERVAL 7 DAY), ad_revenue_usd, 0)) adrev,
           SUM(IF(report_date > DATE_SUB(fin_through, INTERVAL 7 DAY), iap_revenue_usd, 0)) iaprev
    FROM `tube-hub-video-downloader.vm_analytics.bi_daily_kpi`
    WHERE data_status = 'FINALIZED' AND report_date > DATE_SUB(fin_through, INTERVAL 14 DAY)),
  q AS (
    SELECT stage, source, SUM(events) ev, SUM(IF(result = 'FAIL', events, 0)) fails,
           SAFE_DIVIDE(SUM(IF(result = 'FAIL', events, 0)), SUM(events)) fr
    FROM `tube-hub-video-downloader.vm_analytics.bi_download_quality_day`
    WHERE activity_date > DATE_SUB(fin_through, INTERVAL 7 DAY) AND activity_date <= fin_through AND source != 'unknown'
    GROUP BY 1, 2 HAVING ev >= 1000),
  worst AS (SELECT * FROM q QUALIFY ROW_NUMBER() OVER (ORDER BY fails DESC) = 1),
  unk AS (
    SELECT SUM(IF(error_type IN ('UNKNOWN', 'UNSPECIFIED'), events, 0)) unk_f, SUM(events) all_f
    FROM `tube-hub-video-downloader.vm_analytics.bi_download_quality_day`
    WHERE result = 'FAIL' AND activity_date > DATE_SUB(fin_through, INTERVAL 7 DAY) AND activity_date <= fin_through),
  dr AS (SELECT * FROM `tube-hub-video-downloader.vm_analytics.bi_retention_drivers`),
  s1 AS (SELECT * FROM dr WHERE feature = 'sessions_d0' AND bucket = '1'),
  s2 AS (SELECT SUM(ret_d1) r, SUM(n_d1) n FROM dr WHERE feature = 'sessions_d0' AND bucket IN ('2', '3-4', '5+')),
  dl0 AS (SELECT * FROM dr WHERE feature = 'download_success_d0' AND bucket = '0'),
  dl1 AS (SELECT SUM(ret_d7) r, SUM(n_d7) n FROM dr WHERE feature = 'download_success_d0' AND bucket != '0'),
  exnd AS (SELECT * FROM dr WHERE feature = 'extract_no_download_d0' AND bucket = 'extract nhưng không tải'),
  ads AS (
    SELECT MAX(IF(ads_per_session_bucket = '0', d7_rate, NULL)) a0, MAX(IF(ads_per_session_bucket = '9+', d7_rate, NULL)) a9,
           MAX(IF(ads_per_session_bucket = '0', n_d7, NULL)) n0, MAX(IF(ads_per_session_bucket = '9+', n_d7, NULL)) n9
    FROM `tube-hub-video-downloader.vm_analytics.bi_ads_stratified` WHERE stratum = '≤1 phiên'),
  an AS (SELECT STRING_AGG(CONCAT(metric, ' ', FORMAT_DATE('%d/%m', report_date), ' z=', FORMAT('%.1f', z)), '; ') txt, COUNT(*) n
         FROM `tube-hub-video-downloader.vm_analytics.bi_anomalies` WHERE is_anomaly AND report_date > DATE_SUB(fin_through, INTERVAL 7 DAY)),
  ml AS (SELECT * FROM `tube-hub-video-downloader.vm_analytics.bi_ml_shadow_monitor` WHERE level = 'OVERALL' QUALIFY ROW_NUMBER() OVER (ORDER BY n DESC) = 1),
  period AS (SELECT CONCAT(FORMAT_DATE('%d/%m', DATE_SUB(fin_through, INTERVAL 6 DAY)), '–', FORMAT_DATE('%d/%m/%Y', fin_through)) p7,
                    CONCAT('cohort ', FORMAT_DATE('%d/%m', valid_from), '–', FORMAT_DATE('%d/%m/%Y', fin_through)) pc)
  SELECT * FROM (
    SELECT 10 + IF(SAFE_DIVIDE(nu_cur - nu_prev, nu_prev) < -0.1, 0, 60) priority, 'Tăng trưởng' area, 'OBSERVATION' evidence_type,
      IF(nu_cur < nu_prev, 'Người dùng mới giảm so với tuần trước', 'Người dùng mới ổn định/tăng') title,
      FORMAT('Người dùng mới 7 ngày: %d so với %d (%+.1f%%); DAU TB %.0f so với %.0f.', nu_cur, nu_prev, 100 * SAFE_DIVIDE(nu_cur - nu_prev, nu_prev), dau_cur, dau_prev) evidence,
      p.p7 period, nu_cur + nu_prev sample_n, 'FINALIZED' data_status, 'Cao (đếm trực tiếp)' confidence,
      'Kiểm tra nguồn cài đặt (store listing, campaign, ranking) trong tuần giảm; dữ liệu không cho biết nguyên nhân.' action
    FROM k7, period p
    UNION ALL
    SELECT 20, 'Trải nghiệm tải', 'OBSERVATION', CONCAT('Nhiều lỗi nhất: ', w.stage, ' ', w.source),
      FORMAT('%s %s: %d lỗi / %d sự kiện (%.2f%%) trong 7 ngày đã chốt — nhiều lỗi tuyệt đối nhất.', w.stage, w.source, w.fails, w.ev, 100 * w.fr),
      p.p7, w.ev, 'FINALIZED', 'Cao (đếm trực tiếp)', 'Ưu tiên điều tra extractor/downloader cho nền tảng này; so sánh theo app_version.'
    FROM worst w, period p
    UNION ALL
    SELECT 25, 'Instrumentation', 'DATA_GAP', 'Phần lớn lỗi không có error_type cụ thể',
      FORMAT('%d / %d sự kiện lỗi (%.0f%%) có error_type UNKNOWN/không ghi.', unk_f, all_f, 100 * SAFE_DIVIDE(unk_f, all_f)),
      p.p7, all_f, 'FINALIZED', 'Cao', 'Bổ sung mã lỗi chi tiết ở app để phân loại nguyên nhân (đây là thay đổi app, cần quyết định của owner).'
    FROM unk, period p
    UNION ALL
    SELECT 30, 'Retention', 'CORRELATION', 'Nhiều phiên trong D0 đi kèm D1 cao hơn nhiều',
      FORMAT('D1: %.1f%% khi D0 có ≥2 phiên (n=%d) so với %.1f%% khi chỉ 1 phiên (n=%d).', 100 * SAFE_DIVIDE(s2.r, s2.n), s2.n, 100 * s1.d1_rate, s1.n_d1),
      p.pc, s2.n + s1.n_d1, 'FINALIZED', 'Cao về mức độ liên hệ; KHÔNG chứng minh nhân quả (tự chọn)',
      'Giả thuyết cần A/B: lý do quay lại trong ngày đầu (nhắc tải xong, gợi ý nội dung).'
    FROM s1, s2, period p
    UNION ALL
    SELECT 35, 'Retention', 'CORRELATION', 'Tải thành công trong D0 liên hệ mạnh với D7',
      FORMAT('D7: %.1f%% nhóm có tải thành công D0 (n=%d) so với %.1f%% nhóm không tải (n=%d).', 100 * SAFE_DIVIDE(dl1.r, dl1.n), dl1.n, 100 * dl0.d7_rate, dl0.n_d7),
      p.pc, dl1.n + dl0.n_d7, 'FINALIZED', 'Cao về liên hệ; không phải nhân quả', 'Giảm ma sát tới lượt tải đầu tiên; đo bằng thử nghiệm.'
    FROM dl0, dl1, period p
    UNION ALL
    SELECT 40, 'Trải nghiệm tải', 'CORRELATION', 'Người extract được nhưng không tải giữ chân kém',
      FORMAT('%d người D0 extract thành công nhưng không tải; D7 %.1f%% (thấp hơn mức chung %.1f lần).', e.n_d7, 100 * e.d7_rate, SAFE_DIVIDE(1, e.d7_lift)),
      p.pc, e.n_d7, 'FINALIZED', 'Trung bình', 'Phân tích bước giữa extract → chọn chất lượng → tải (gate premium/ads?).'
    FROM exnd e, period p
    UNION ALL
    SELECT 50, 'Quảng cáo', 'CORRELATION', 'Ads/phiên trong D0 và D7 (đã phân tầng theo số phiên)',
      FORMAT('Trong nhóm ≤1 phiên D0: D7 %.1f%% khi 0 ads/phiên (n=%d) so với %.1f%% khi ≥9 ads/phiên (n=%d).', 100 * a0, n0, 100 * a9, n9),
      p.pc, n0 + n9, 'FINALIZED', 'Thấp–trung bình: còn nhiễu (mức dùng, nguồn cài)', 'Chỉ kết luận ảnh hưởng của ads khi có thí nghiệm tần suất ads.'
    FROM ads, period p
    UNION ALL
    SELECT 55, 'Doanh thu', 'OBSERVATION', 'Doanh thu & chuyển đổi mua hàng 7 ngày',
      FORMAT('Ads %.2f USD, IAP %.2f USD (GA4, chưa trừ phí/hoàn tiền); purchase_start→SUCCESS %d/%d (%.1f%%).', adrev, iaprev, pss, ps, 100 * SAFE_DIVIDE(pss, ps)),
      p.p7, ps, 'FINALIZED', 'Trung bình: doanh thu GA4 ≠ doanh thu đối soát AdMob/Play', 'Đối chiếu với báo cáo AdMob Console / Play Console trước khi dùng cho quyết định tài chính.'
    FROM k7, period p
    UNION ALL
    SELECT IF(an.n > 0, 15, 80), 'Bất thường', 'OBSERVATION', IF(an.n > 0, 'Có chỉ số bất thường trong 7 ngày đã chốt', 'Không có bất thường |z|≥3'),
      COALESCE(an.txt, 'Không có'), p.p7, an.n, 'FINALIZED', 'Trung bình (z-score trên 28 ngày trước)', 'Xem tab Tổng quan và kiểm tra thay đổi phiên bản/cấu hình trong ngày đó.'
    FROM an, period p
    UNION ALL
    SELECT 90, 'ML', 'MODEL_EVAL', 'Shadow D7: xếp hạng có tín hiệu nhưng xác suất sai lệch',
      FORMAT('n=%d, AUC %.3f; Brier %.4f tệ hơn baseline hằng %.4f; điểm TB %.3f vs tỷ lệ thực %.3f.', n, auc, brier_model, brier_constant_baseline, mean_score, prevalence),
      'prospective shadow scores (scored trước D7)', n, 'FINALIZED', 'Cao về đo lường; model vẫn CLOSED/HOLD',
      'Không dùng xác suất D7; nếu mở nghiên cứu mới cần dataset đánh giá mới + recalibration (cần owner duyệt).'
    FROM ml)
  CROSS JOIN (SELECT CURRENT_TIMESTAMP() generated_at, fin_through AS finalized_through)
  WHERE evidence IS NOT NULL;

  -- ---------- 14. FinOps: actual billed bytes by workload (last 35 days) ----------
  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_cost_daily` AS
  SELECT DATE(creation_time, 'Asia/Ho_Chi_Minh') AS run_date,
    CASE WHEN user_email LIKE 'vm-r4-%' OR user_email LIKE '%dashboard%' THEN 'dashboard_api'
         WHEN query LIKE '%sp_daily_refresh_v2%' THEN 'daily_refresh_pipeline'
         WHEN query LIKE '%user_retention_daily_v2%' AND job_id LIKE 'scheduled_query_%' THEN 'retention_v2'
         WHEN job_id LIKE 'scheduled_query_%' THEN 'other_scheduled'
         ELSE 'interactive_or_manual' END AS workload,
    COUNT(*) jobs, SUM(total_bytes_billed) / POW(1024, 3) AS gib_billed,
    COUNTIF(error_result IS NOT NULL) AS failed_jobs, CURRENT_TIMESTAMP() generated_at
  FROM `tube-hub-video-downloader.region-asia-southeast1.INFORMATION_SCHEMA.JOBS_BY_PROJECT`
  WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 35 DAY)
    AND job_type = 'QUERY' AND parent_job_id IS NULL
  GROUP BY 1, 2;

  -- ---------- 14b. Pipeline job history (last 14 days, materialized for read-only Dashboard SA) ----------
  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_pipeline_jobs_14d` AS
  SELECT
    DATE(creation_time, 'Asia/Ho_Chi_Minh') AS run_day_ict,
    job_id, start_time, end_time, state, error_result.message AS job_error,
    ROW_NUMBER() OVER (
      PARTITION BY DATE(creation_time, 'Asia/Ho_Chi_Minh')
      ORDER BY creation_time DESC
    ) AS row_no
  FROM `tube-hub-video-downloader.region-asia-southeast1.INFORMATION_SCHEMA.JOBS_BY_PROJECT`
  WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 14 DAY)
    AND statement_type = 'SCRIPT'
    AND job_type = 'QUERY'
    AND query LIKE '%sp_daily_refresh_v2%';

  -- ---------- 11. Pipeline status / freshness ----------
  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_pipeline_status` AS
  SELECT CURRENT_TIMESTAMP() bi_refreshed_at, d_to ga4_last_table_date, fin_through finalized_through,
    (SELECT AS STRUCT status, finalized_through_date, audited_at, error_count, warning_count
       FROM `tube-hub-video-downloader.vm_analytics.v_data_quality_latest`) dq,
    (SELECT COUNT(*) FROM `tube-hub-video-downloader.analytics_563743979.INFORMATION_SCHEMA.TABLES`
       WHERE REGEXP_CONTAINS(table_name, r'^events_[0-9]{8}$')) ga4_tables,
    (SELECT COUNT(*) FROM `tube-hub-video-downloader.analytics_563743979.INFORMATION_SCHEMA.TABLE_OPTIONS`
       WHERE option_name = 'expiration_timestamp') ga4_tables_with_expiration,
    p_full_backfill AS full_backfill;
END;

CREATE OR REPLACE PROCEDURE `tube-hub-video-downloader`.vm_analytics.sp_bi_intel_v1()
OPTIONS(strict_mode=false)
BEGIN
  DECLARE today_ict DATE DEFAULT CURRENT_DATE('Asia/Ho_Chi_Minh');
  DECLARE now_ict DATETIME DEFAULT CURRENT_DATETIME('Asia/Ho_Chi_Minh');
  DECLARE latest DATE;
  DECLARE fin DATE;
  DECLARE ga4_last DATE;
  DECLARE valid_from DATE;
  DECLARE expected_last DATE;
  SET (latest, fin, ga4_last) = (SELECT AS STRUCT MAX(report_date), MAX(finalized_through), MAX(ga4_last_table_date)
                                 FROM `tube-hub-video-downloader.vm_analytics.bi_daily_kpi`);
  SET valid_from = (SELECT measurement_valid_from FROM `tube-hub-video-downloader.vm_analytics.pipeline_settings`
                    WHERE config_id = 'default' AND enabled QUALIFY ROW_NUMBER() OVER (ORDER BY updated_at DESC) = 1);
  -- GA4 table for property day D lands ~14:30 UTC (21:30 ICT) on D+1. Before 22:00 ICT the newest expected table is D-2.
  SET expected_last = DATE_SUB(today_ict, INTERVAL IF(EXTRACT(HOUR FROM now_ict) >= 22, 1, 2) DAY);

  -- ===== A. Freshness (two layers) =====
  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_freshness` AS
  WITH s AS (SELECT * FROM `tube-hub-video-downloader.vm_analytics.bi_pipeline_status`)
  SELECT today_ict, now_ict AS checked_at_ict, latest AS latest_available_date, fin AS finalized_through,
    DATE_ADD(fin, INTERVAL 1 DAY) AS provisional_from, ga4_last AS ga4_last_table_date, expected_last AS ga4_expected_last_table,
    DATETIME(s.bi_refreshed_at, 'Asia/Ho_Chi_Minh') AS bi_refreshed_at_ict, s.dq.status AS dq_status,
    CASE WHEN s.dq.status != 'PASS' OR TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), s.bi_refreshed_at, HOUR) > 36 THEN 'LỖI'
         WHEN ga4_last >= expected_last THEN 'BÌNH THƯỜNG'
         WHEN ga4_last = DATE_SUB(expected_last, INTERVAL 1 DAY) THEN 'ĐANG CHẬM'
         ELSE 'THIẾU DỮ LIỆU' END AS source_status,
    FORMAT('Dữ liệu đã có đến %s. Các ngày %s–%s đang được hoàn thiện (GA4 còn bổ sung sự kiện trễ tới 72 giờ sau khi hết ngày). Báo cáo chính thức mới nhất tính đến %s. Bảng GA4 ngày %s dự kiến về khoảng 21:30 giờ Việt Nam ngày %s; Dashboard tự cập nhật khoảng 01:30 sáng ngày %s.',
      FORMAT_DATE('%d/%m/%Y', latest), FORMAT_DATE('%d/%m', DATE_ADD(fin, INTERVAL 1 DAY)), FORMAT_DATE('%d/%m', latest),
      FORMAT_DATE('%d/%m/%Y', fin), FORMAT_DATE('%d/%m', DATE_ADD(ga4_last, INTERVAL 1 DAY)), FORMAT_DATE('%d/%m', DATE_ADD(ga4_last, INTERVAL 2 DAY)), FORMAT_DATE('%d/%m', DATE_ADD(ga4_last, INTERVAL 3 DAY))) AS summary_vi,
    CURRENT_TIMESTAMP() AS generated_at
  FROM s;

  -- ===== B. Period reports =====
  CREATE TEMP TABLE periods AS
  WITH p AS (
    SELECT * FROM UNNEST([
      STRUCT('CUR_WEEK' AS period_key, 'Tuần đang diễn ra (tạm tính)' AS label, DATE_TRUNC(latest, ISOWEEK) AS ps, latest AS pe),
      ('CUR_WEEK_PREV_SAME_DAYS', 'Cùng số ngày của tuần trước', DATE_SUB(DATE_TRUNC(latest, ISOWEEK), INTERVAL 7 DAY), DATE_SUB(latest, INTERVAL 7 DAY)),
      ('LAST_FINAL_WEEK', 'Tuần đã chốt gần nhất (đủ 7 ngày)', DATE_SUB(DATE_TRUNC(DATE_ADD(fin, INTERVAL 1 DAY), ISOWEEK), INTERVAL 7 DAY), DATE_SUB(DATE_TRUNC(DATE_ADD(fin, INTERVAL 1 DAY), ISOWEEK), INTERVAL 1 DAY)),
      ('LAST_FINAL_WEEK_PREV', 'Tuần liền trước tuần đã chốt', DATE_SUB(DATE_TRUNC(DATE_ADD(fin, INTERVAL 1 DAY), ISOWEEK), INTERVAL 14 DAY), DATE_SUB(DATE_TRUNC(DATE_ADD(fin, INTERVAL 1 DAY), ISOWEEK), INTERVAL 8 DAY)),
      ('ROLL7_LATEST', '7 ngày mới nhất (có ngày tạm tính)', DATE_SUB(latest, INTERVAL 6 DAY), latest),
      ('ROLL7_LATEST_PREV', '7 ngày trước đó', DATE_SUB(latest, INTERVAL 13 DAY), DATE_SUB(latest, INTERVAL 7 DAY)),
      ('MTD', 'Tháng này đến ngày mới nhất', DATE_TRUNC(latest, MONTH), latest),
      ('MTD_PREV_SAME_DAYS', 'Cùng số ngày của tháng trước', DATE_SUB(DATE_TRUNC(latest, MONTH), INTERVAL 1 MONTH), DATE_SUB(latest, INTERVAL 1 MONTH))]))
  SELECT p.*, DATE_DIFF(pe, ps, DAY) + 1 AS expected_days FROM p;

  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_period_report` AS
  SELECT p.period_key, p.label, p.ps AS period_start, p.pe AS period_end, p.expected_days,
    COUNT(k.report_date) AS days_present, COUNTIF(k.data_status = 'FINALIZED') AS finalized_days,
    COUNTIF(k.data_status = 'PROVISIONAL') AS provisional_days, COUNTIF(k.data_status = 'LEFT_CENSORED') AS left_censored_days,
    CASE WHEN COUNT(k.report_date) < p.expected_days THEN 'INCOMPLETE'
         WHEN COUNTIF(k.data_status = 'FINALIZED') = p.expected_days THEN 'FINALIZED'
         WHEN COUNTIF(k.data_status = 'LEFT_CENSORED') > 0 THEN 'LEFT_CENSORED'
         ELSE 'PROVISIONAL' END AS period_status,
    SAFE_DIVIDE(SUM(k.dau), COUNT(k.report_date)) AS dau_avg, SUM(k.dau) AS dau_sum, SUM(k.new_users) AS new_users,
    SUM(k.download_success) AS download_success, SUM(k.extract_success) AS extract_success,
    SUM(k.download_attempts) AS download_attempts, SUM(k.normalized_download_result_success) AS download_result_success,
    SAFE_DIVIDE(SUM(k.normalized_download_result_success), SUM(k.download_attempts)) AS download_success_rate,
    SUM(k.extract_attempts) AS extract_attempts, SAFE_DIVIDE(SUM(k.extract_success), SUM(k.extract_attempts)) AS extract_success_rate_events,
    SUM(k.ad_impressions) AS ad_impressions, SAFE_DIVIDE(SUM(k.ad_impressions), SUM(k.dau)) AS ads_per_dau,
    SUM(k.ad_revenue_usd) AS ad_revenue_usd, SUM(k.iap_revenue_usd) AS iap_revenue_usd,
    SUM(k.purchase_starts) AS purchase_starts, SUM(k.purchase_success) AS purchase_success,
    SAFE_DIVIDE(SUM(k.sessions), SUM(k.dau)) AS sessions_per_dau, CURRENT_TIMESTAMP() AS generated_at
  FROM periods p LEFT JOIN `tube-hub-video-downloader.vm_analytics.bi_daily_kpi` k
    ON k.report_date BETWEEN p.ps AND p.pe
  GROUP BY 1, 2, 3, 4, 5;

  -- Long-form comparisons with significance (Poisson for counts, two-proportion for rates).
  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_period_compare` AS
  WITH pr AS (SELECT * FROM `tube-hub-video-downloader.vm_analytics.bi_period_report`),
  pairs AS (SELECT * FROM UNNEST([STRUCT('LAST_FINAL_WEEK' AS cur_key, 'LAST_FINAL_WEEK_PREV' AS prev_key, 'OFFICIAL' AS layer),
                                  ('CUR_WEEK', 'CUR_WEEK_PREV_SAME_DAYS', 'EARLY_SIGNAL'),
                                  ('ROLL7_LATEST', 'ROLL7_LATEST_PREV', 'EARLY_SIGNAL'),
                                  ('MTD', 'MTD_PREV_SAME_DAYS', 'EARLY_SIGNAL')])),
  m AS (
    SELECT pairs.*, c.label cur_label, c.period_start cur_start, c.period_end cur_end, c.period_status cur_status, c.days_present cur_days,
      p.label prev_label, p.period_start prev_start, p.period_end prev_end, p.period_status prev_status, p.days_present prev_days, x.*
    FROM pairs JOIN pr c ON c.period_key = pairs.cur_key JOIN pr p ON p.period_key = pairs.prev_key,
    UNNEST([
      STRUCT('NEW_USERS' AS metric, 'COUNT' AS kind, CAST(c.new_users AS FLOAT64) AS cur_v, CAST(p.new_users AS FLOAT64) AS prev_v, CAST(NULL AS FLOAT64) AS cur_n, CAST(NULL AS FLOAT64) AS prev_n),
      ('DAU_AVG', 'AVG_COUNT', c.dau_avg, p.dau_avg, c.dau_sum, p.dau_sum),
      ('DOWNLOAD_SUCCESS', 'COUNT', c.download_success, p.download_success, NULL, NULL),
      ('EXTRACT_SUCCESS', 'COUNT', c.extract_success, p.extract_success, NULL, NULL),
      ('DOWNLOAD_SUCCESS_RATE', 'RATE', c.download_success_rate, p.download_success_rate, c.download_attempts, p.download_attempts),
      ('ADS_PER_DAU', 'RATIO', c.ads_per_dau, p.ads_per_dau, NULL, NULL),
      ('AD_REVENUE_USD', 'MONEY', c.ad_revenue_usd, p.ad_revenue_usd, NULL, NULL),
      ('IAP_REVENUE_USD', 'MONEY', c.iap_revenue_usd, p.iap_revenue_usd, NULL, NULL),
      ('PURCHASE_SUCCESS_RATE', 'RATE', SAFE_DIVIDE(c.purchase_success, c.purchase_starts), SAFE_DIVIDE(p.purchase_success, p.purchase_starts), c.purchase_starts, p.purchase_starts)]) x)
  SELECT m.* EXCEPT(cur_n, prev_n), cur_n AS cur_denominator, prev_n AS prev_denominator,
    cur_v - prev_v AS abs_change,
    IF(kind = 'RATE', NULL, SAFE_DIVIDE(cur_v - prev_v, prev_v)) AS rel_change,
    IF(kind = 'RATE', 100 * (cur_v - prev_v), NULL) AS pp_change,
    CASE WHEN kind = 'COUNT' THEN SAFE_DIVIDE(cur_v - prev_v, SQRT(cur_v + prev_v))
         WHEN kind = 'AVG_COUNT' THEN SAFE_DIVIDE(cur_n - prev_n, SQRT(cur_n + prev_n))
         WHEN kind = 'RATE' THEN SAFE_DIVIDE(cur_v - prev_v, SQRT(SAFE_DIVIDE(cur_v * cur_n + prev_v * prev_n, cur_n + prev_n)
                 * (1 - SAFE_DIVIDE(cur_v * cur_n + prev_v * prev_n, cur_n + prev_n)) * (SAFE_DIVIDE(1, cur_n) + SAFE_DIVIDE(1, prev_n))))
         END AS z_score,
    (cur_days = prev_days AND cur_status NOT IN ('INCOMPLETE', 'LEFT_CENSORED') AND prev_status NOT IN ('INCOMPLETE', 'LEFT_CENSORED')) AS comparable,
    CURRENT_TIMESTAMP() AS generated_at
  FROM m;

  -- ===== C. Business explanation layer (deterministic templates over verified numbers) =====
  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_kpi_explain` AS
  WITH c AS (SELECT * FROM `tube-hub-video-downloader.vm_analytics.bi_period_compare`),
  meaning AS (SELECT * FROM UNNEST([
    STRUCT('NEW_USERS' AS metric, 'Người dùng mới' AS name_vi, 'Số người cài và mở ứng dụng lần đầu trong kỳ (theo ngày cài thật của từng người).' AS meaning_vi,
           'Kiểm tra biến động theo quốc gia, phiên bản ứng dụng và nguồn cài đặt (store listing, chiến dịch quảng cáo) trong cùng kỳ.' AS action_vi),
    ('DAU_AVG', 'Người dùng hoạt động trung bình mỗi ngày (DAU)', 'Trung bình số người mở và dùng ứng dụng mỗi ngày. Một người dùng nhiều lần trong ngày vẫn tính là 1.',
     'Tách DAU thành người mới và người cũ (tab Phân khúc) để biết phần giảm/tăng đến từ đâu.'),
    ('DOWNLOAD_SUCCESS', 'Lượt tải video thành công', 'Tổng số lần tải thành công (sự kiện, không phải số người). Một người có thể tải nhiều video.',
     'Xem tab Tải & chất lượng: nền tảng nào và loại lỗi nào thay đổi.'),
    ('EXTRACT_SUCCESS', 'Lượt lấy thông tin video thành công', 'Số lần ứng dụng đọc được thông tin video từ đường link người dùng dán vào.',
     'Đối chiếu với tỷ lệ lỗi extract theo nền tảng.'),
    ('DOWNLOAD_SUCCESS_RATE', 'Tỷ lệ tải thành công', 'Trong 100 lần tải có kết quả (thành công hoặc lỗi) của app, bao nhiêu lần thành công. Mẫu số = số sự kiện download_result.',
     'Nếu giảm: kiểm tra nền tảng/phiên bản có tỷ lệ lỗi tăng; lỗi UNKNOWN cần app ghi mã lỗi cụ thể.'),
    ('ADS_PER_DAU', 'Số quảng cáo hiển thị trên mỗi người dùng hoạt động', 'Tổng lượt hiển thị quảng cáo có trả tiền (ưu tiên ad_revenue_paid, fallback ad_impression cho bản cũ) chia cho tổng DAU trong kỳ.',
     'Theo dõi cùng retention: tăng quảng cáo có thể tăng doanh thu nhưng cần thí nghiệm để biết ảnh hưởng tới việc quay lại.'),
    ('AD_REVENUE_USD', 'Doanh thu quảng cáo (GA4)', 'Tổng giá trị USD gửi kèm sự kiện ad_revenue_paid (ưu tiên) hoặc ad_impression (fallback bản cũ, không tính trùng). Chưa phải tiền thực nhận (chưa đối soát AdMob).',
     'Đối chiếu với AdMob Console trước khi dùng cho quyết định tài chính.'),
    ('IAP_REVENUE_USD', 'Doanh thu mua hàng trong app (GA4)', 'Tổng giá trị USD của giao dịch in_app_purchase do app ghi nhận lúc mua; gộp, chưa trừ phí Google Play/hoàn tiền; không gồm gia hạn tự động.',
     'Đối chiếu với Google Play Console (báo cáo tài chính).'),
    ('PURCHASE_SUCCESS_RATE', 'Tỷ lệ hoàn tất mua', 'Trong 100 lần người dùng bấm mua (purchase_start), bao nhiêu lần có kết quả SUCCESS.',
     'Nếu thấp/giảm: xem sản phẩm nào có nhiều Hủy/Lỗi (tab Quảng cáo & doanh thu).')]))
  SELECT c.layer, c.cur_key, c.metric, m.name_vi, m.meaning_vi, c.cur_label, c.cur_start, c.cur_end, c.cur_status, c.cur_days,
    c.prev_label, c.prev_start, c.prev_end, c.prev_status, c.cur_v, c.prev_v, c.abs_change, c.rel_change, c.pp_change, c.z_score, c.comparable,
    c.cur_denominator, c.prev_denominator,
    CASE
      WHEN NOT c.comparable THEN 'Chưa so sánh được: hai kỳ không cùng số ngày hoặc thiếu dữ liệu.'
      WHEN c.prev_v IS NULL OR c.cur_v IS NULL THEN 'Thiếu dữ liệu ở một trong hai kỳ — không hiển thị như 0.'
      WHEN c.kind = 'RATE' THEN FORMAT('%s: %.2f%% so với %.2f%% kỳ trước (%+.2f điểm phần trăm; mẫu số %d và %d).', m.name_vi, 100 * c.cur_v, 100 * c.prev_v, c.pp_change, CAST(c.cur_denominator AS INT64), CAST(c.prev_denominator AS INT64))
      WHEN c.kind = 'MONEY' THEN FORMAT('%s: %.2f USD so với %.2f USD kỳ trước (%+.1f%%).', m.name_vi, c.cur_v, c.prev_v, 100 * c.rel_change)
      WHEN c.kind = 'RATIO' THEN FORMAT('%s: %.2f so với %.2f kỳ trước (%+.1f%%).', m.name_vi, c.cur_v, c.prev_v, 100 * c.rel_change)
      ELSE FORMAT('%s: %s so với %s kỳ trước (%+.1f%%).', m.name_vi, FORMAT('%\'.0f', c.cur_v), FORMAT('%\'.0f', c.prev_v), 100 * c.rel_change) END AS what_changed_vi,
    CASE
      WHEN NOT c.comparable OR c.z_score IS NULL THEN 'Không đánh giá.'
      WHEN ABS(c.z_score) >= 3 THEN 'Thay đổi đủ lớn so với dao động thông thường — đáng chú ý.'
      WHEN ABS(c.z_score) >= 2 THEN 'Thay đổi có thể là thật nhưng chưa chắc chắn — tiếp tục theo dõi.'
      ELSE 'Nằm trong dao động thông thường — chưa phải tín hiệu.' END AS significance_vi,
    'Chưa có mục tiêu/ngưỡng được duyệt cho chỉ số này, nên Dashboard chỉ so với kỳ trước, không tự đánh giá Tốt/Xấu.' AS judgement_vi,
    'Dữ liệu tổng hợp không đủ để xác định nguyên nhân; chỉ các phân tích theo phân khúc/nền tảng mới gợi ý được nơi cần kiểm tra.' AS cause_vi,
    m.action_vi, 'bi_daily_kpi → bi_period_report → bi_period_compare' AS lineage, CURRENT_TIMESTAMP() AS generated_at
  FROM c JOIN meaning m USING (metric);

  -- ===== D. Retention by segment + recent vs previous cohorts =====
  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_retention_segments` AS
  WITH base AS (
    SELECT c.*, COALESCE(b.install_country, 'unknown') country, COALESCE(b.install_app_version, 'unknown') app_version
    FROM `tube-hub-video-downloader.vm_analytics.user_retention_cohort` c
    JOIN `tube-hub-video-downloader.vm_analytics.user_install_base` b USING (logical_user_id)
    WHERE c.install_date BETWEEN valid_from AND fin),
  lastd AS (SELECT MAX(IF(mature_d1 AND observable_d1, install_date, NULL)) l1, MAX(IF(mature_d7 AND observable_d7, install_date, NULL)) l7 FROM base),
  long AS (
    SELECT dim, seg, h, r, win FROM base, lastd,
    UNNEST([STRUCT('country' AS dim, country AS seg), ('app_version', app_version), ('all', 'tất cả')]) d,
    UNNEST([STRUCT(1 AS h, IF(mature_d1 AND observable_d1, app_retained_d1, NULL) AS r, install_date > DATE_SUB(l1, INTERVAL 14 DAY) AS recent, install_date > DATE_SUB(l1, INTERVAL 28 DAY) AS inwin),
            (7, IF(mature_d7 AND observable_d7, app_retained_d7, NULL), install_date > DATE_SUB(l7, INTERVAL 14 DAY), install_date > DATE_SUB(l7, INTERVAL 28 DAY)),
            (3, IF(mature_d3 AND observable_d3, app_retained_d3, NULL), NULL, NULL),
            (30, IF(mature_d30 AND observable_d30, app_retained_d30, NULL), NULL, NULL)]) x,
    UNNEST([IF(x.recent, 'RECENT_14', IF(x.inwin, 'PREV_14', NULL)), 'ALL']) win
    WHERE x.r IS NOT NULL AND win IS NOT NULL),
  top AS (SELECT dim, seg FROM long WHERE h = 1 AND win = 'ALL' GROUP BY 1, 2 HAVING COUNT(*) >= 300)
  SELECT dim, seg, h AS horizon_day, win, COUNT(*) n, AVG(r) rate,
    1.96 * SQRT(SAFE_DIVIDE(AVG(r) * (1 - AVG(r)), COUNT(*))) ci95,
    (SELECT AS STRUCT l1 AS last_d1_cohort, l7 AS last_d7_cohort FROM lastd) windows, CURRENT_TIMESTAMP() generated_at
  FROM long JOIN top USING (dim, seg) GROUP BY 1, 2, 3, 4;

  -- ===== E. Behaviour -> D1 relationship stability (recent vs previous 14 mature cohorts) =====
  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_driver_stability` AS
  WITH d0 AS (
    SELECT c.install_date, IF(c.mature_d1 AND c.observable_d1, c.app_retained_d1, NULL) r1,
      COALESCE(u.sessions, 0) s, COALESCE(u.download_success, 0) dl, COALESCE(u.download_fail, 0) dlf,
      COALESCE(u.extract_success, 0) ex, COALESCE(u.ad_impressions, 0) ads, COALESCE(u.shop_views, 0) shop
    FROM `tube-hub-video-downloader.vm_analytics.user_retention_cohort` c
    LEFT JOIN `tube-hub-video-downloader.vm_analytics.bi_user_day` u ON u.logical_user_id = c.logical_user_id AND u.activity_date = c.install_date
    WHERE c.install_date BETWEEN valid_from AND fin),
  l AS (SELECT MAX(IF(r1 IS NOT NULL, install_date, NULL)) l1 FROM d0),
  w AS (SELECT d0.*, IF(install_date > DATE_SUB(l1, INTERVAL 14 DAY), 'RECENT', IF(install_date > DATE_SUB(l1, INTERVAL 28 DAY), 'PREV', NULL)) win
        FROM d0, l WHERE r1 IS NOT NULL),
  f AS (
    SELECT win, r1, feature, flag FROM w, UNNEST([
      STRUCT('Có ≥2 phiên trong ngày cài' AS feature, s >= 2 AS flag),
      ('Tải thành công ≥1 lần trong ngày cài', dl >= 1),
      ('Gặp lỗi tải trong ngày cài', dlf >= 1),
      ('Extract được nhưng không tải', ex >= 1 AND dl = 0),
      ('Xem ≥6 quảng cáo trong ngày cài', ads >= 6),
      ('Mở cửa hàng Premium trong ngày cài', shop >= 1)])
    WHERE win IS NOT NULL),
  g AS (SELECT feature, win, COUNTIF(flag) n_yes, AVG(IF(flag, r1, NULL)) d1_yes, COUNTIF(NOT flag) n_no, AVG(IF(NOT flag, r1, NULL)) d1_no
        FROM f GROUP BY 1, 2)
  SELECT r.feature, r.n_yes recent_n_yes, r.d1_yes recent_d1_yes, r.n_no recent_n_no, r.d1_no recent_d1_no,
    SAFE_DIVIDE(r.d1_yes, r.d1_no) recent_ratio, p.n_yes prev_n_yes, p.d1_yes prev_d1_yes, p.d1_no prev_d1_no, SAFE_DIVIDE(p.d1_yes, p.d1_no) prev_ratio,
    CASE WHEN r.n_yes < 200 OR p.n_yes < 200 THEN 'CHƯA ĐỦ MẪU'
         WHEN SAFE_DIVIDE(r.d1_yes, r.d1_no) >= 1.2 AND SAFE_DIVIDE(p.d1_yes, p.d1_no) >= 1.2 THEN 'VẪN ĐÚNG (liên hệ thuận)'
         WHEN SAFE_DIVIDE(r.d1_yes, r.d1_no) <= 0.83 AND SAFE_DIVIDE(p.d1_yes, p.d1_no) <= 0.83 THEN 'VẪN ĐÚNG (liên hệ nghịch)'
         WHEN ABS(SAFE_DIVIDE(r.d1_yes, r.d1_no) - 1) < 0.2 AND ABS(SAFE_DIVIDE(p.d1_yes, p.d1_no) - 1) < 0.2 THEN 'KHÔNG CÓ LIÊN HỆ RÕ'
         ELSE 'ĐÃ THAY ĐỔI GIỮA HAI KỲ' END AS stability,
    (SELECT l1 FROM l) last_mature_d1_cohort, 'OBSERVATIONAL_CORRELATION_NOT_CAUSAL' evidence_type, CURRENT_TIMESTAMP() generated_at
  FROM g r JOIN g p ON r.feature = p.feature AND r.win = 'RECENT' AND p.win = 'PREV';

  -- ===== F. Data quality checks =====
  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_dq_checks` AS
  WITH fr AS (SELECT * FROM `tube-hub-video-downloader.vm_analytics.bi_freshness`),
  dq AS (SELECT * FROM `tube-hub-video-downloader.vm_analytics.v_data_quality_latest`),
  ga AS (SELECT PARSE_DATE('%Y%m%d', SUBSTR(table_id, 8)) d, row_count FROM `tube-hub-video-downloader.analytics_563743979.__TABLES__`
         WHERE REGEXP_CONTAINS(table_id, r'^events_[0-9]{8}$')),
  gav AS (SELECT d, row_count, AVG(row_count) OVER (ORDER BY UNIX_DATE(d) RANGE BETWEEN 7 PRECEDING AND 1 PRECEDING) med7 FROM ga),
  gaps AS (SELECT COUNT(*) n FROM UNNEST(GENERATE_DATE_ARRAY((SELECT MIN(d) FROM ga), (SELECT MAX(d) FROM ga))) x WHERE x NOT IN (SELECT d FROM ga)),
  kgap AS (SELECT COUNT(*) n FROM UNNEST(GENERATE_DATE_ARRAY(valid_from, latest)) x
           WHERE x NOT IN (SELECT report_date FROM `tube-hub-video-downloader.vm_analytics.bi_daily_kpi`)),
  dupu AS (SELECT COUNT(*) - COUNT(DISTINCT FORMAT('%t|%s', activity_date, logical_user_id)) n FROM `tube-hub-video-downloader.vm_analytics.bi_user_day`),
  idc AS (SELECT COUNTIF(identity_status = 'ACTIVE') a, COUNTIF(identity_status = 'CONFLICT') c, COUNT(*) t FROM `tube-hub-video-downloader.vm_analytics.user_install_base`),
  fut AS (SELECT COUNTIF(install_date > today_ict) f, COUNTIF(install_date < (SELECT MIN(d) FROM ga)) old_inst, COUNT(*) t FROM `tube-hub-video-downloader.vm_analytics.user_install_base`),
  rec AS (SELECT STRING_AGG(FORMAT('%s %s', metric, status), '; ') s, COUNTIF(status != 'PASS') bad FROM `tube-hub-video-downloader.vm_analytics.bi_revenue_recon`),
  rv AS (SELECT SUM(non_usd_ad_events) nonusd, SUM(IF(event_name = 'in_app_purchase', value_missing_events, 0)) iapmiss FROM `tube-hub-video-downloader.vm_analytics.bi_revenue_day`),
  an AS (SELECT COUNTIF(is_anomaly AND metric IN ('AD_ARPDAU_USD', 'IAP_REVENUE_USD')) n, STRING_AGG(IF(is_anomaly AND metric IN ('AD_ARPDAU_USD', 'IAP_REVENUE_USD'), FORMAT('%s %t', metric, report_date), NULL), ', ') t
         FROM `tube-hub-video-downloader.vm_analytics.bi_anomalies`),
  mat AS (SELECT MAX(IF(mature_d1, install_date, NULL)) m1, MAX(IF(mature_d7, install_date, NULL)) m7, MAX(IF(mature_d30, install_date, NULL)) m30
          FROM `tube-hub-video-downloader.vm_analytics.user_retention_cohort` WHERE install_date <= fin)
  SELECT * FROM (
    SELECT 1 ord, 'GA4 export đúng hạn' check_name, IF(fr.source_status = 'BÌNH THƯỜNG', 'PASS', IF(fr.source_status = 'ĐANG CHẬM', 'WARN', 'FAIL')) status,
      FORMAT('Bảng GA4 mới nhất %t, bảng dự kiến %t.', fr.ga4_last_table_date, fr.ga4_expected_last_table) detail FROM fr
    UNION ALL SELECT 2, 'Ngày chốt dữ liệu (FINALIZED)', 'INFO', FORMAT('Chốt đến %t = bảng GA4 cuối − 3 ngày; %t trở đi là PROVISIONAL.', fr.finalized_through, fr.provisional_from) FROM fr
    UNION ALL SELECT 3, 'Ngày raw GA4 bị thiếu', IF(n = 0, 'PASS', 'FAIL'), FORMAT('%d ngày bị thiếu giữa bảng đầu và bảng cuối.', n) FROM gaps
    UNION ALL SELECT 4, 'Ngày thiếu trong bảng Daily', IF(n = 0, 'PASS', 'FAIL'), FORMAT('%d ngày từ %t đến %t không có trong bi_daily_kpi.', n, valid_from, latest) FROM kgap
    UNION ALL SELECT 5, 'Khối lượng sự kiện theo ngày', IF(COUNTIF(row_count < 0.5 * med7) = 0, 'PASS', 'WARN'),
      FORMAT('Ngày có số sự kiện < 50%% trung bình 7 ngày trước: %s', IFNULL(STRING_AGG(IF(row_count < 0.5 * med7, FORMAT('%t', d), NULL), ', '), 'không có'))
      FROM gav WHERE d > DATE_SUB(latest, INTERVAL 30 DAY)
    UNION ALL SELECT 6, 'Trạng thái export GA4 app mới', 'INFO', 'Tube Hub - Video Downloader dùng chuẩn telemetry mới (extract_result / download_result) cho toàn bộ phiên bản.'
    UNION ALL SELECT 7, 'Event chưa được ánh xạ ngữ nghĩa', IF(dq.unmapped_event_types > 0, 'INFO', 'PASS'), FORMAT('%d loại event (%d sự kiện) không thuộc định nghĩa DAU/tải; đây là bình thường cho event phụ.', dq.unmapped_event_types, dq.unmapped_event_count) FROM dq
    UNION ALL SELECT 8, 'Trùng lặp user-ngày (join an toàn)', IF(n = 0, 'PASS', 'FAIL'), FORMAT('%d dòng trùng (người dùng, ngày) trong bảng sự thật.', n) FROM dupu
    UNION ALL SELECT 9, 'Trùng lặp lượt cài', IF(dq.duplicate_install_rows = 0, 'PASS', 'FAIL'), FORMAT('%d dòng cài trùng.', dq.duplicate_install_rows) FROM dq
    UNION ALL SELECT 10, 'Độ phủ định danh người dùng', 'INFO', FORMAT('%.1f%% người có ID ứng dụng duy nhất, %.2f%% xung đột ID, còn lại chỉ có ID thiết bị (đếm theo thiết bị).', COALESCE(100 * SAFE_DIVIDE(a, t), 0), COALESCE(100 * SAFE_DIVIDE(c, t), 0)) FROM idc
    UNION ALL SELECT 11, 'Ngày cài thật (true install date)', IF(f = 0, 'PASS', 'WARN'),
      FORMAT('%d người có ngày cài ở tương lai (dấu thời gian lỗi, đã bị loại khỏi báo cáo); %d người cài trước ngày export đầu tiên — cohort của họ không được báo cáo.', f, old_inst) FROM fut
    UNION ALL SELECT 12, 'Dữ liệu bị cắt trái (left-censored)', 'INFO', FORMAT('Trước %t: export chưa đầy đủ, gắn nhãn LEFT_CENSORED và không dùng để so sánh.', valid_from)
    UNION ALL SELECT 13, 'Độ trưởng thành cohort', 'INFO', FORMAT('Cohort đủ tuổi D1 đến %t, D7 đến %t, D30 đến %t.', m1, m7, m30) FROM mat
    UNION ALL SELECT 14, 'Khớp nguồn ↔ tổng hợp (doanh thu)', 'PASS', '3 kiểm tra ASSERT trong pipeline (IAP 2 nguồn, Ads = ad_revenue_paid ưu tiên / fallback ad_impression, USD) — pipeline sẽ dừng nếu sai.'
    UNION ALL SELECT 15, 'Đơn vị tiền & định nghĩa doanh thu', IF(nonusd = 0 AND iapmiss = 0, 'PASS', 'FAIL'), FORMAT('%d sự kiện quảng cáo không phải USD; %d giao dịch IAP thiếu giá trị USD. Doanh thu là số GA4 ghi nhận, chưa phải tiền thực nhận.', nonusd, iapmiss) FROM rv
    UNION ALL SELECT 16, 'Đối chiếu doanh thu với Firebase', IF(s IS NULL, 'INFO', IF(bad = 0, 'PASS', 'WARN')), IFNULL(s, 'Chưa có số tham chiếu') FROM rec
    UNION ALL SELECT 17, 'Bất thường doanh thu (14 ngày đã chốt)', IF(n = 0, 'PASS', 'WARN'), IFNULL(t, 'Không có') FROM an
    UNION ALL SELECT 18, 'Sự kiện ≠ người dùng duy nhất', 'INFO', 'Tải/extract/quảng cáo là số sự kiện; DAU, người mới, cohort là số người duy nhất. Không cộng DAU giữa các ngày để ra số người.'
  ) CROSS JOIN (SELECT CURRENT_TIMESTAMP() generated_at);

  -- ===== G. ML registry + evaluation (no training / no scoring) =====
  CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.bi_ml_registry` (
    model_id STRING, target STRING, governance_status STRING, status_vi STRING, evidence STRING, updated_at TIMESTAMP);
  -- App mới chưa có mô hình ML lịch sử; giữ bảng bi_ml_registry trống.

  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_ml_eval` AS
  WITH p AS (
    SELECT p.*, c.app_retained_d7 y, (c.mature_d7 AND c.observable_d7) labeled
    FROM `tube-hub-video-downloader.vm_analytics.d7_shadow_predictions_v1` p
    LEFT JOIN `tube-hub-video-downloader.vm_analytics.user_retention_cohort` c
      ON c.logical_user_id = p.logical_user_id AND c.install_date = p.install_date
    WHERE p.retention_score BETWEEN 0 AND 1),
  pro AS (SELECT * FROM p WHERE labeled AND DATE(scored_at, 'Asia/Ho_Chi_Minh') < d7_date),
  segp AS (
    SELECT 'all' dim, 'tất cả' seg, retention_score s, y FROM pro
    UNION ALL SELECT 'country', install_country, retention_score, y FROM pro
    UNION ALL SELECT 'app_version', install_app_version, retention_score, y FROM pro),
  r AS (SELECT dim, seg, s, y, RANK() OVER (PARTITION BY dim, seg ORDER BY s) rk FROM segp),
  m AS (SELECT dim, seg, COUNT(*) n, SUM(y) pos, AVG(y) prev, AVG(s) mean_score, AVG(POW(s - y, 2)) brier,
          -AVG(y * LN(GREATEST(s, 1e-6)) + (1 - y) * LN(GREATEST(1 - s, 1e-6))) logloss,
          SAFE_DIVIDE(SUM(IF(y = 1, rk, 0)) - SUM(y) * (SUM(y) + 1) / 2, SUM(y) * (COUNT(*) - SUM(y))) auc
        FROM r GROUP BY 1, 2 HAVING COUNT(*) >= 1000 AND SUM(y) >= 30)
  SELECT m.*, prev * (1 - prev) brier_baseline,
    -(prev * LN(prev) + (1 - prev) * LN(1 - prev)) logloss_baseline,
    brier < prev * (1 - prev) AS beats_baseline_brier,
    (SELECT COUNT(*) FROM p) total_predictions,
    (SELECT COUNTIF(NOT COALESCE(labeled, FALSE)) FROM p) awaiting_label,
    (SELECT COUNTIF(DATE(scored_at, 'Asia/Ho_Chi_Minh') >= d7_date) FROM p) retrospective_excluded,
    (SELECT MAX(scored_at) FROM p) last_scored_at, CURRENT_TIMESTAMP() generated_at
  FROM m;

  CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.bi_ml_eval_history` (
    as_of DATE, n INT64, auc FLOAT64, brier FLOAT64, brier_baseline FLOAT64, logloss FLOAT64, logloss_baseline FLOAT64, recorded_at TIMESTAMP);
  MERGE `tube-hub-video-downloader.vm_analytics.bi_ml_eval_history` T
  USING (SELECT latest as_of, n, auc, brier, brier_baseline, logloss, logloss_baseline FROM `tube-hub-video-downloader.vm_analytics.bi_ml_eval` WHERE dim = 'all') S
  ON T.as_of = S.as_of
  WHEN MATCHED THEN UPDATE SET n = S.n, auc = S.auc, brier = S.brier, brier_baseline = S.brier_baseline, logloss = S.logloss, logloss_baseline = S.logloss_baseline, recorded_at = CURRENT_TIMESTAMP()
  WHEN NOT MATCHED THEN INSERT VALUES (S.as_of, S.n, S.auc, S.brier, S.brier_baseline, S.logloss, S.logloss_baseline, CURRENT_TIMESTAMP());

  -- ===== H. Findings (Action Center) with lifecycle tracking =====
  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_findings_today` AS
  WITH pc AS (SELECT * FROM `tube-hub-video-downloader.vm_analytics.bi_period_compare`),
  off AS (SELECT * FROM pc WHERE layer = 'OFFICIAL' AND comparable),
  early AS (SELECT * FROM pc WHERE cur_key = 'ROLL7_LATEST' AND comparable),
  q AS (
    SELECT stage, source,
      SUM(IF(activity_date BETWEEN DATE_SUB(fin, INTERVAL 6 DAY) AND fin, events, 0)) n_cur,
      SUM(IF(activity_date BETWEEN DATE_SUB(fin, INTERVAL 6 DAY) AND fin AND result = 'FAIL', events, 0)) f_cur,
      SUM(IF(activity_date BETWEEN DATE_SUB(fin, INTERVAL 13 DAY) AND DATE_SUB(fin, INTERVAL 7 DAY), events, 0)) n_prev,
      SUM(IF(activity_date BETWEEN DATE_SUB(fin, INTERVAL 13 DAY) AND DATE_SUB(fin, INTERVAL 7 DAY) AND result = 'FAIL', events, 0)) f_prev,
      SUM(IF(activity_date BETWEEN DATE_SUB(fin, INTERVAL 6 DAY) AND fin AND result = 'FAIL', users, 0)) u_cur
    FROM `tube-hub-video-downloader.vm_analytics.bi_download_quality_day` WHERE source != 'unknown' GROUP BY 1, 2),
  qz AS (SELECT *, SAFE_DIVIDE(f_cur, n_cur) r_cur, SAFE_DIVIDE(f_prev, n_prev) r_prev,
           SAFE_DIVIDE(SAFE_DIVIDE(f_cur, n_cur) - SAFE_DIVIDE(f_prev, n_prev),
             SQRT(SAFE_DIVIDE(f_cur + f_prev, n_cur + n_prev) * (1 - SAFE_DIVIDE(f_cur + f_prev, n_cur + n_prev)) * (SAFE_DIVIDE(1, n_cur) + SAFE_DIVIDE(1, n_prev)))) z
         FROM q WHERE n_cur >= 500 AND n_prev >= 500),
  rs AS (SELECT * FROM `tube-hub-video-downloader.vm_analytics.bi_retention_segments`),
  ret AS (
    SELECT a.dim, a.seg, a.horizon_day, a.n n_cur, a.rate r_cur, b.n n_prev, b.rate r_prev,
      SAFE_DIVIDE(a.rate - b.rate, SQRT(SAFE_DIVIDE(a.rate * a.n + b.rate * b.n, a.n + b.n) * (1 - SAFE_DIVIDE(a.rate * a.n + b.rate * b.n, a.n + b.n)) * (1 / a.n + 1 / b.n))) z,
      a.windows
    FROM rs a JOIN rs b ON a.dim = b.dim AND a.seg = b.seg AND a.horizon_day = b.horizon_day AND a.win = 'RECENT_14' AND b.win = 'PREV_14'
    WHERE a.n >= 300 AND b.n >= 300),
  dqc AS (SELECT * FROM `tube-hub-video-downloader.vm_analytics.bi_dq_checks` WHERE status IN ('FAIL', 'WARN')),
  ml AS (SELECT * FROM `tube-hub-video-downloader.vm_analytics.bi_ml_eval` WHERE dim = 'all'),
  mlh AS (SELECT n FROM `tube-hub-video-downloader.vm_analytics.bi_ml_eval_history` WHERE as_of < latest ORDER BY as_of DESC LIMIT 1),
  fr AS (SELECT * FROM `tube-hub-video-downloader.vm_analytics.bi_freshness`),
  ds AS (SELECT * FROM `tube-hub-video-downloader.vm_analytics.bi_driver_stability`),
  raw AS (
    -- KPI movement, official finalized week
    SELECT CONCAT('KPI_', metric) finding_key, 'Tăng trưởng & sử dụng' area,
      FORMAT('%s %s %.1f%% so với tuần trước', name_vi, IF(rel_change < 0, 'giảm', 'tăng'), ABS(100 * rel_change)) title,
      IF(ABS(z_score) >= 3 AND ABS(rel_change) >= 0.1 AND rel_change < 0 AND metric IN ('NEW_USERS', 'DAU_AVG'), 'QUAN TRỌNG', 'THEO DÕI') severity,
      what_changed_vi evidence, FORMAT('%t–%t so với %t–%t', cur_start, cur_end, prev_start, prev_end) period,
      IF(metric IN ('NEW_USERS', 'DAU_AVG'), 'Quy mô người dùng các tuần tới', 'Hoạt động tải video') impact,
      CONCAT(significance_vi, ' ', meaning_vi) explanation, CAST(NULL AS STRING) hypothesis, action_vi action,
      IF(ABS(z_score) >= 3, 'Cao', IF(ABS(z_score) >= 2, 'Trung bình', 'Thấp')) confidence, cur_status data_status,
      'bi_period_compare (OFFICIAL)' source, CAST(cur_v AS INT64) sample_n, cur_v metric_value, ABS(z_score) z, cur_v affected
    FROM `tube-hub-video-downloader.vm_analytics.bi_kpi_explain`
    WHERE layer = 'OFFICIAL' AND comparable AND metric IN ('NEW_USERS', 'DAU_AVG', 'DOWNLOAD_SUCCESS') AND ABS(z_score) >= 2 AND ABS(rel_change) >= 0.05
    UNION ALL
    -- Early signal on latest (provisional) days
    SELECT CONCAT('EARLY_', metric), 'Tín hiệu sớm (dữ liệu tạm tính)',
      IF(rel_change IS NULL, FORMAT('7 ngày mới nhất: %s %s %.2f điểm %%', name_vi, IF(pp_change < 0, 'giảm', 'tăng'), ABS(pp_change)), FORMAT('7 ngày mới nhất: %s %s %.1f%%', name_vi, IF(rel_change < 0, 'giảm', 'tăng'), ABS(100 * rel_change))), 'THEO DÕI',
      what_changed_vi, FORMAT('%t–%t so với %t–%t', cur_start, cur_end, prev_start, prev_end), 'Chưa kết luận — chờ dữ liệu chốt',
      'Có ngày chưa chốt trong kỳ; số liệu có thể còn thay đổi nhẹ.', CAST(NULL AS STRING), 'Chờ dữ liệu chốt để xác nhận trước khi hành động.',
      IF(ABS(z_score) >= 3, 'Trung bình', 'Thấp'), cur_status, 'bi_period_compare (ROLL7_LATEST)', CAST(cur_v AS INT64), cur_v, ABS(z_score), cur_v
    FROM `tube-hub-video-downloader.vm_analytics.bi_kpi_explain`
    WHERE cur_key = 'ROLL7_LATEST' AND comparable AND metric IN ('NEW_USERS', 'DAU_AVG', 'DOWNLOAD_SUCCESS_RATE') AND ABS(z_score) >= 3
      AND (rel_change IS NULL OR ABS(rel_change) >= 0.05)
    UNION ALL
    -- Download/extract failure rate per platform
    SELECT CONCAT('FAIL_', stage, '_', source), 'Download & Extract',
      FORMAT('Tỷ lệ lỗi %s %s %s: %.2f%% (tuần trước %.2f%%)', IF(stage = 'DOWNLOAD', 'tải', 'extract'), source, IF(r_cur > r_prev, 'tăng', 'giảm'), 100 * r_cur, 100 * r_prev),
      IF(z >= 3 AND r_cur - r_prev >= 0.01, 'QUAN TRỌNG', 'THEO DÕI'),
      FORMAT('%d lỗi / %d sự kiện (7 ngày chốt) so với %d / %d; %+.2f điểm %%.', f_cur, n_cur, f_prev, n_prev, 100 * (r_cur - r_prev)),
      FORMAT('%t–%t so với 7 ngày trước', DATE_SUB(fin, INTERVAL 6 DAY), fin),
      FORMAT('Khoảng %d lượt người-ngày gặp lỗi (cộng theo ngày)', u_cur), 'Lỗi tải trực tiếp làm hỏng trải nghiệm; tải thành công trong ngày đầu liên hệ mạnh với việc quay lại.',
      IF(z >= 3, 'Có thể do thay đổi phía nền tảng nguồn hoặc phiên bản app; cần kiểm tra log lỗi.', NULL),
      FORMAT('Đội phát triển kiểm tra extractor/downloader %s; so sánh theo phiên bản app.', source),
      IF(ABS(z) >= 3 AND n_cur >= 1000, 'Cao', IF(ABS(z) >= 2, 'Trung bình', 'Thấp')), 'FINALIZED', 'bi_download_quality_day', n_cur, r_cur, ABS(z), CAST(u_cur AS FLOAT64)
    FROM qz WHERE ABS(z) >= 2 AND ABS(r_cur - r_prev) >= 0.003
    UNION ALL
    -- Persistent biggest absolute failure source (always present so it can be tracked)
    SELECT CONCAT('TOPFAIL_', stage, '_', source), 'Download & Extract',
      FORMAT('Nguồn lỗi lớn nhất: %s %s (%.2f%% lỗi)', IF(stage = 'DOWNLOAD', 'tải', 'extract'), source, 100 * r_cur), 'THEO DÕI',
      FORMAT('%d lỗi / %d sự kiện trong 7 ngày đã chốt.', f_cur, n_cur), FORMAT('%t–%t', DATE_SUB(fin, INTERVAL 6 DAY), fin),
      FORMAT('Khoảng %d lượt người-ngày gặp lỗi', u_cur), 'Nhiều lỗi tuyệt đối nhất, dù tỷ lệ có thể không cao nhất.', CAST(NULL AS STRING),
      'Ưu tiên giảm lỗi ở nguồn này vì ảnh hưởng nhiều người nhất.', IF(n_cur >= 1000, 'Cao', 'Trung bình'), 'FINALIZED', 'bi_download_quality_day', n_cur, r_cur, 0.0, CAST(u_cur AS FLOAT64)
    FROM qz QUALIFY ROW_NUMBER() OVER (ORDER BY f_cur DESC) = 1
    UNION ALL
    -- Retention change by segment (recent 14 mature cohorts vs previous 14)
    SELECT FORMAT('RET_D%d_%s_%s', horizon_day, dim, seg), 'Retention',
      FORMAT('D%d %s%s: %.1f%% (trước đó %.1f%%)', horizon_day, IF(dim = 'all', 'toàn bộ', CONCAT(IF(dim = 'country', 'quốc gia ', 'phiên bản '), seg)), IF(r_cur < r_prev, ' giảm', ' tăng'), 100 * r_cur, 100 * r_prev),
      IF(z <= -3 AND (dim = 'all' OR n_cur >= 1000), 'QUAN TRỌNG', 'THEO DÕI'),
      FORMAT('%d người (14 ngày cài gần nhất đã đủ tuổi D%d) so với %d người 14 ngày trước đó; %+.2f điểm %%.', n_cur, horizon_day, n_prev, 100 * (r_cur - r_prev)),
      FORMAT('cohort đến %t', IF(horizon_day = 1, windows.last_d1_cohort, windows.last_d7_cohort)),
      'Tỷ lệ người quay lại — ảnh hưởng DAU và doanh thu dài hạn', 'Retention là tỷ lệ quay lại đúng ngày, không phải tỷ lệ gỡ app.',
      NULL, IF(dim = 'app_version', 'So sánh thay đổi giữa các phiên bản (luồng tải, quảng cáo, Premium) trước khi kết luận.', 'Xem phân khúc và hành vi ngày đầu của nhóm này.'),
      IF(ABS(z) >= 3 AND n_cur >= 1000, 'Cao', IF(ABS(z) >= 2, 'Trung bình', 'Thấp')), 'FINALIZED', 'bi_retention_segments', n_cur, r_cur, ABS(z), n_cur * ABS(r_cur - r_prev)
    FROM ret WHERE ABS(z) >= 2.5 AND horizon_day IN (1, 7)
    UNION ALL
    -- Behaviour relationships that changed
    SELECT CONCAT('DRIVER_', TO_HEX(MD5(feature))), 'Hành vi & retention',
      CONCAT('Liên hệ hành vi đã thay đổi: ', feature), 'THEO DÕI',
      FORMAT('Tỷ lệ D1 nhóm có / không: kỳ gần %.1f%% / %.1f%% (n=%d) — kỳ trước %.1f%% / %.1f%% (n=%d).', 100 * recent_d1_yes, 100 * recent_d1_no, recent_n_yes, 100 * prev_d1_yes, 100 * prev_d1_no, prev_n_yes),
      FORMAT('14 cohort gần nhất đến %t so với 14 cohort trước', last_mature_d1_cohort), 'Hiểu điều gì khiến người dùng quay lại',
      'Tương quan, không phải nhân quả.', CAST(NULL AS STRING), 'Kiểm tra thay đổi sản phẩm trong giai đoạn này.', 'Trung bình', 'FINALIZED', 'bi_driver_stability', recent_n_yes, recent_ratio, 2.0, CAST(recent_n_yes AS FLOAT64)
    FROM ds WHERE stability = 'ĐÃ THAY ĐỔI GIỮA HAI KỲ'
    UNION ALL
    -- Data quality / freshness
    SELECT CONCAT('DQ_', check_name), 'Chất lượng dữ liệu', CONCAT('Kiểm tra dữ liệu: ', check_name),
      IF(status = 'FAIL', 'KHẨN CẤP', 'THEO DÕI'), detail, 'hiện tại', 'Độ tin cậy của mọi báo cáo', 'Số liệu chỉ đáng tin khi dữ liệu đầu vào đầy đủ.',
      CAST(NULL AS STRING), 'Xem tab Hệ thống & dữ liệu.', 'Cao', 'N/A', 'bi_dq_checks', CAST(NULL AS INT64), CAST(NULL AS FLOAT64), 0.0, CAST(NULL AS FLOAT64)
    FROM dqc
    UNION ALL
    SELECT 'FRESHNESS', 'Chất lượng dữ liệu', CONCAT('Nguồn dữ liệu: ', source_status), IF(source_status = 'BÌNH THƯỜNG', 'THEO DÕI', 'KHẨN CẤP'),
      summary_vi, 'hiện tại', 'Toàn bộ báo cáo', 'Độ trễ GA4 bình thường là ~2 ngày.', CAST(NULL AS STRING),
      IF(source_status = 'BÌNH THƯỜNG', 'Không cần hành động.', 'Kiểm tra liên kết GA4–BigQuery và lịch chạy.'), 'Cao', 'N/A', 'bi_freshness', CAST(NULL AS INT64), CAST(NULL AS FLOAT64), 0.0, CAST(NULL AS FLOAT64)
    FROM fr WHERE source_status != 'BÌNH THƯỜNG'
    UNION ALL
    -- ML evaluation status
    SELECT 'ML_D7_SHADOW', 'Đánh giá ML',
      IF(ml.n - COALESCE((SELECT n FROM mlh), 0) < 500 AND (SELECT n FROM mlh) IS NOT NULL, 'ML D7: chưa đủ bằng chứng mới', 'ML D7 shadow: xếp hạng có tín hiệu nhưng xác suất sai lệch'),
      'THEO DÕI', FORMAT('n=%d dự báo prospective đã có nhãn; AUC %.3f; Brier %.4f so với baseline %.4f; Log loss %.4f so với baseline %.4f.', ml.n, ml.auc, ml.brier, ml.brier_baseline, ml.logloss, ml.logloss_baseline),
      'dự báo tạo trước ngày D7', 'Không có — model không được dùng', 'Model chỉ được giám sát; trạng thái CLOSED/HOLD giữ nguyên.', CAST(NULL AS STRING),
      'Không dùng xác suất; nghiên cứu lại cần dataset đánh giá mới và owner duyệt.', 'Cao', 'FINALIZED', 'bi_ml_eval', ml.n, ml.auc, 0.0, CAST(NULL AS FLOAT64)
    FROM ml
  )
  SELECT raw.*,
    -- priority: severity first, then confidence, then affected scale (log), then abnormality
    (CASE severity WHEN 'KHẨN CẤP' THEN 3000 WHEN 'QUAN TRỌNG' THEN 2000 ELSE 1000 END)
      + (CASE confidence WHEN 'Cao' THEN 300 WHEN 'Trung bình' THEN 200 ELSE 100 END)
      + 10 * LOG10(1 + COALESCE(affected, 0)) + LEAST(COALESCE(z, 0), 10) AS priority_score,
    latest AS as_of_latest, fin AS as_of_finalized, CURRENT_TIMESTAMP() generated_at
  FROM raw;

  CREATE TABLE IF NOT EXISTS `tube-hub-video-downloader.vm_analytics.bi_findings_history` (
    finding_key STRING, title STRING, severity STRING, first_seen DATE, last_seen DATE, days_seen INT64,
    first_value FLOAT64, last_value FLOAT64, prev_value FLOAT64, updated_at TIMESTAMP);
  MERGE `tube-hub-video-downloader.vm_analytics.bi_findings_history` T
  USING (SELECT * FROM `tube-hub-video-downloader.vm_analytics.bi_findings_today`) S
  ON T.finding_key = S.finding_key
  WHEN MATCHED AND T.last_seen < S.as_of_latest THEN UPDATE SET title = S.title, severity = S.severity, last_seen = S.as_of_latest,
       days_seen = T.days_seen + 1, prev_value = T.last_value, last_value = S.metric_value, updated_at = CURRENT_TIMESTAMP()
  WHEN MATCHED THEN UPDATE SET title = S.title, severity = S.severity, last_value = S.metric_value, updated_at = CURRENT_TIMESTAMP()
  WHEN NOT MATCHED THEN INSERT VALUES (S.finding_key, S.title, S.severity, S.as_of_latest, S.as_of_latest, 1, S.metric_value, S.metric_value, NULL, CURRENT_TIMESTAMP());

  CREATE OR REPLACE TABLE `tube-hub-video-downloader.vm_analytics.bi_findings` AS
  SELECT t.*, h.first_seen, h.days_seen, h.first_value,
    IF(h.first_seen = latest AND h.days_seen = 1, 'MỚI', 'ĐANG TIẾP DIỄN') lifecycle_status,
    CASE WHEN h.prev_value IS NULL OR t.metric_value IS NULL THEN NULL
         WHEN ABS(t.metric_value - h.prev_value) < 1e-9 THEN 'không đổi'
         WHEN t.metric_value > h.prev_value THEN 'tăng so với lần trước' ELSE 'giảm so với lần trước' END AS trend_vs_last
  FROM `tube-hub-video-downloader.vm_analytics.bi_findings_today` t JOIN `tube-hub-video-downloader.vm_analytics.bi_findings_history` h USING (finding_key)
  UNION ALL
  SELECT finding_key, CAST(NULL AS STRING), h.title, h.severity, 'Đã không còn xuất hiện trong dữ liệu mới nhất.', CAST(NULL AS STRING), CAST(NULL AS STRING),
    CAST(NULL AS STRING), CAST(NULL AS STRING), 'Không cần hành động thêm; hệ thống tiếp tục theo dõi.', CAST(NULL AS STRING), CAST(NULL AS STRING),
    'bi_findings_history', CAST(NULL AS INT64), h.last_value, CAST(NULL AS FLOAT64), CAST(NULL AS FLOAT64), 0, latest, fin, CURRENT_TIMESTAMP(),
    h.first_seen, h.days_seen, h.first_value, 'ĐÃ TRỞ VỀ BÌNH THƯỜNG', CAST(NULL AS STRING)
  FROM `tube-hub-video-downloader.vm_analytics.bi_findings_history` h
  WHERE h.last_seen < latest AND h.last_seen >= DATE_SUB(latest, INTERVAL 14 DAY)
    AND h.finding_key NOT IN (SELECT finding_key FROM `tube-hub-video-downloader.vm_analytics.bi_findings_today`);
END;
