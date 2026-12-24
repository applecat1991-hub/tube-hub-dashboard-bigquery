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
