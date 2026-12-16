-- =====================================================
-- BƯỚC 3: TẠO 7 VIEWS ĐỌC DỮ LIỆU GA4 (analytics_563743979)
-- QUAN TRỌNG: Chỉ chạy file này SAU KHI dataset `analytics_563743979`
-- đã xuất hiện ít nhất 1 bảng `events_YYYYMMDD` trong BigQuery!
-- =====================================================

-- View: v_events_base
CREATE OR REPLACE VIEW `tube-hub-video-downloader.vm_analytics.v_events_base`
AS SELECT
  PARSE_DATE('%Y%m%d', event_date) AS event_date,
  TIMESTAMP_MICROS(event_timestamp) AS event_ts,

  event_name,

  user_id,
  user_pseudo_id,

  -- =========================================================
  -- SESSION
  -- =========================================================
  (
    SELECT ep.value.int_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'ga_session_id'
    LIMIT 1
  ) AS ga_session_id,

  -- =========================================================
  -- NEW DOWNLOAD / EXTRACT PARAMETERS
  -- =========================================================
  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'source'
    LIMIT 1
  ) AS source,

  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'result'
    LIMIT 1
  ) AS result,

  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'error_type'
    LIMIT 1
  ) AS error_type,

  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'quality'
    LIMIT 1
  ) AS quality,

  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'media_type'
    LIMIT 1
  ) AS media_type,

  -- =========================================================
  -- LEGACY DOWNLOAD / EXTRACT PARAMETERS
  -- =========================================================
  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'platform'
    LIMIT 1
  ) AS legacy_platform,

  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'gate_type'
    LIMIT 1
  ) AS gate_type,

  -- =========================================================
  -- PREMIUM / PROMO
  -- =========================================================
  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'surface'
    LIMIT 1
  ) AS surface,

  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'placement'
    LIMIT 1
  ) AS placement,

  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'variant'
    LIMIT 1
  ) AS variant,

  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'trigger'
    LIMIT 1
  ) AS trigger,

  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'action'
    LIMIT 1
  ) AS action,

  -- =========================================================
  -- PURCHASE
  -- =========================================================
  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'product_id'
    LIMIT 1
  ) AS product_id,

  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'product_type'
    LIMIT 1
  ) AS product_type,

  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'offer_id'
    LIMIT 1
  ) AS offer_id,

  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'source_surface'
    LIMIT 1
  ) AS source_surface,

  -- =========================================================
  -- NEW ADS PARAMETERS
  -- =========================================================
  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'format'
    LIMIT 1
  ) AS ad_format,

  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'network'
    LIMIT 1
  ) AS network,

  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'currency'
    LIMIT 1
  ) AS currency,

  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'precision'
    LIMIT 1
  ) AS precision,

  -- New ad_load_result error code
  COALESCE(
    (
      SELECT ep.value.int_value
      FROM UNNEST(event_params) ep
      WHERE ep.key = 'error_code'
      LIMIT 1
    ),
    SAFE_CAST((
      SELECT ep.value.string_value
      FROM UNNEST(event_params) ep
      WHERE ep.key = 'error_code'
      LIMIT 1
    ) AS INT64)
  ) AS error_code,

  -- =========================================================
  -- LEGACY ADS PARAMETERS
  -- =========================================================
  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'ad_format'
    LIMIT 1
  ) AS legacy_ad_format,

  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'ad_platform'
    LIMIT 1
  ) AS legacy_ad_platform,

  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'ad_source'
    LIMIT 1
  ) AS legacy_ad_source,

  (
    SELECT ep.value.string_value
    FROM UNNEST(event_params) ep
    WHERE ep.key = 'ad_unit_name'
    LIMIT 1
  ) AS legacy_ad_unit_name,

  -- =========================================================
  -- EVENT VALUE / REVENUE
  -- =========================================================
  COALESCE(
    (
      SELECT ep.value.double_value
      FROM UNNEST(event_params) ep
      WHERE ep.key = 'value'
      LIMIT 1
    ),
    CAST((
      SELECT ep.value.float_value
      FROM UNNEST(event_params) ep
      WHERE ep.key = 'value'
      LIMIT 1
    ) AS FLOAT64),
    CAST((
      SELECT ep.value.int_value
      FROM UNNEST(event_params) ep
      WHERE ep.key = 'value'
      LIMIT 1
    ) AS FLOAT64)
  ) AS event_value,

  -- =========================================================
  -- APP / DEVICE / GEO
  -- =========================================================
  app_info.version AS app_version,
  app_info.install_store AS install_store,

  geo.country AS country,

  device.category AS device_category,
  device.operating_system AS operating_system,
  device.operating_system_version AS operating_system_version,

  -- raw table source
  _TABLE_SUFFIX AS raw_table_suffix

FROM
  `tube-hub-video-downloader.analytics_563743979.events_*`;

-- View: v_identity_map
CREATE OR REPLACE VIEW `tube-hub-video-downloader.vm_analytics.v_identity_map`
AS WITH mappings AS (
  SELECT
    user_pseudo_id,

    COUNT(DISTINCT user_id) AS user_id_count,

    ARRAY_AGG(
      DISTINCT user_id
      IGNORE NULLS
      LIMIT 1
    )[SAFE_OFFSET(0)] AS detected_app_user_id,

    MIN(event_ts) AS first_seen,
    MAX(event_ts) AS last_seen

  FROM
    `tube-hub-video-downloader.vm_analytics.v_events_base`

  WHERE
    user_pseudo_id IS NOT NULL
    AND user_id IS NOT NULL

  GROUP BY
    user_pseudo_id
)

SELECT
  user_pseudo_id,

  CASE
    WHEN user_id_count = 1
      THEN detected_app_user_id
    ELSE NULL
  END AS app_user_id,

  first_seen,
  last_seen,

  user_id_count,

  CASE
    WHEN user_id_count = 1 THEN 'ACTIVE'
    ELSE 'CONFLICT'
  END AS mapping_status

FROM mappings;

-- View: v_events_enriched
CREATE OR REPLACE VIEW `tube-hub-video-downloader.vm_analytics.v_events_enriched`
AS SELECT
  b.*,

  CASE
    -- Event mới đã có app_user_id trực tiếp
    WHEN b.user_id IS NOT NULL
      THEN b.user_id

    -- Event lịch sử: pseudo_id đã map chắc chắn sang 1 app_user_id
    WHEN b.user_id IS NULL
      AND m.mapping_status = 'ACTIVE'
      AND m.app_user_id IS NOT NULL
      THEN m.app_user_id

    -- Không stitch được: giữ pseudo identity riêng
    WHEN b.user_pseudo_id IS NOT NULL
      THEN CONCAT('pseudo:', b.user_pseudo_id)

    ELSE NULL
  END AS canonical_user_id,

  CASE
    WHEN b.user_id IS NOT NULL
      THEN 'DIRECT_USER_ID'

    WHEN b.user_id IS NULL
      AND m.mapping_status = 'ACTIVE'
      AND m.app_user_id IS NOT NULL
      THEN 'MAPPED_HISTORY'

    WHEN b.user_id IS NULL
      AND m.mapping_status = 'CONFLICT'
      THEN 'CONFLICT'

    WHEN b.user_pseudo_id IS NOT NULL
      THEN 'PSEUDO_ONLY'

    ELSE NULL
  END AS identity_status

FROM
  `tube-hub-video-downloader.vm_analytics.v_events_base` b

LEFT JOIN
  `tube-hub-video-downloader.vm_analytics.v_identity_map` m

ON
  b.user_pseudo_id = m.user_pseudo_id;

-- View: v_event_canonical
CREATE OR REPLACE VIEW `tube-hub-video-downloader.vm_analytics.v_event_canonical`
AS SELECT
  -- USER
  user_pseudo_id,

  -- EVENT TIME
  TIMESTAMP_MICROS(event_timestamp) AS event_ts_utc,

  DATETIME(
    TIMESTAMP_MICROS(event_timestamp),
    'Asia/Ho_Chi_Minh'
  ) AS event_datetime_ict,

  DATE(
    TIMESTAMP_MICROS(event_timestamp),
    'Asia/Ho_Chi_Minh'
  ) AS activity_date,

  PARSE_DATE('%Y%m%d', event_date) AS ga4_event_date,

  _TABLE_SUFFIX AS ga4_table_suffix,

  -- INSTALL / FIRST TOUCH
  TIMESTAMP_MICROS(user_first_touch_timestamp)
    AS install_ts_utc,

  DATE(
    TIMESTAMP_MICROS(user_first_touch_timestamp),
    'Asia/Ho_Chi_Minh'
  ) AS install_date,

  -- EVENT
  event_name,

  -- APP / DEVICE
  app_info.version AS app_version,
  platform AS os_platform,
  device.category AS device_category,
  device.operating_system AS operating_system,
  device.operating_system_version AS os_version,

  -- GEO
  geo.country AS country,
  geo.region AS region,
  geo.city AS city,

  -- ACQUISITION
  traffic_source.source AS acquisition_source,
  traffic_source.medium AS acquisition_medium,
  traffic_source.name AS acquisition_campaign,

  -- SESSION
  (
    SELECT value.int_value
    FROM UNNEST(event_params)
    WHERE key = 'ga_session_id'
    LIMIT 1
  ) AS ga_session_id,

  (
    SELECT value.int_value
    FROM UNNEST(event_params)
    WHERE key = 'ga_session_number'
    LIMIT 1
  ) AS ga_session_number,

  -- LEGACY BUSINESS PARAMS
  (
    SELECT value.string_value
    FROM UNNEST(event_params)
    WHERE key = 'platform'
    LIMIT 1
  ) AS event_platform,

  (
    SELECT value.string_value
    FROM UNNEST(event_params)
    WHERE key = 'type'
    LIMIT 1
  ) AS event_type,

  (
    SELECT value.string_value
    FROM UNNEST(event_params)
    WHERE key = 'quality'
    LIMIT 1
  ) AS quality,

  (
    SELECT value.string_value
    FROM UNNEST(event_params)
    WHERE key = 'flow_id'
    LIMIT 1
  ) AS flow_id,

  (
    SELECT value.string_value
    FROM UNNEST(event_params)
    WHERE key = 'operation_id'
    LIMIT 1
  ) AS operation_id,

  -- ==========================================================
  -- PHASE 4B NORMALIZED TELEMETRY PARAMS
  -- ==========================================================

  (
    SELECT value.string_value
    FROM UNNEST(event_params)
    WHERE key = 'result'
    LIMIT 1
  ) AS event_result,

  (
    SELECT value.string_value
    FROM UNNEST(event_params)
    WHERE key = 'source'
    LIMIT 1
  ) AS event_source,

  (
    SELECT value.string_value
    FROM UNNEST(event_params)
    WHERE key = 'recovered'
    LIMIT 1
  ) AS recovered,

  (
    SELECT value.string_value
    FROM UNNEST(event_params)
    WHERE key = 'error_type'
    LIMIT 1
  ) AS error_type,

  (
    SELECT value.string_value
    FROM UNNEST(event_params)
    WHERE key = 'error_class'
    LIMIT 1
  ) AS error_class,

  (
    SELECT
      COALESCE(
        value.string_value,
        CAST(value.int_value AS STRING),
        CAST(value.double_value AS STRING),
        CAST(value.float_value AS STRING)
      )
    FROM UNNEST(event_params)
    WHERE key = 'error_code'
    LIMIT 1
  ) AS error_code

FROM
  `tube-hub-video-downloader.analytics_563743979.events_*`

-- Chỉ finalized daily tables.
WHERE REGEXP_CONTAINS(_TABLE_SUFFIX, r'^\d{8}$');

-- View: v_event_semantic
CREATE OR REPLACE VIEW `tube-hub-video-downloader.vm_analytics.v_event_semantic`
AS WITH versioned AS (

  SELECT
    c.*,

    COALESCE(
      SAFE_CAST(SPLIT(c.app_version, '.')[SAFE_OFFSET(0)] AS INT64),
      0
    ) AS _v_major,

    COALESCE(
      SAFE_CAST(SPLIT(c.app_version, '.')[SAFE_OFFSET(1)] AS INT64),
      0
    ) AS _v_minor,

    COALESCE(
      SAFE_CAST(SPLIT(c.app_version, '.')[SAFE_OFFSET(2)] AS INT64),
      0
    ) AS _v_patch

  FROM
    `tube-hub-video-downloader.vm_analytics.v_event_canonical` c
),

prepared AS (

  SELECT
    *,

    -- App clone bắt đầu từ ver 1.x.x đã dùng telemetry chuẩn mới (extract_result / download_result)
    TRUE AS _use_normalized_telemetry

  FROM versioned
)

SELECT
  c.* EXCEPT(
    _v_major,
    _v_minor,
    _v_patch,
    _use_normalized_telemetry
  ),

  -- ==========================================================
  -- EVENT RECOGNITION
  -- ==========================================================

  (
    m.event_name IS NOT NULL

    OR c.event_name IN (
      'extract_result',
      'download_result'
    )
  ) AS is_mapped,


  -- ==========================================================
  -- EXISTING APP-ACTIVE SEMANTICS
  -- ==========================================================

  COALESCE(m.is_app_active, FALSE)
    AS is_app_active,


  -- ==========================================================
  -- ACTION SEMANTICS
  --
  -- Normalized telemetry (tất cả phiên bản app mới):
  --   normalized SUCCESS is the canonical action
  --   legacy dual-log must NOT count again.
  --
  -- Nhánh legacy (không kích hoạt trên app mới):
  --   preserve legacy semantic map.
  -- ==========================================================

  CASE

    WHEN c._use_normalized_telemetry THEN

      (
        (
          c.event_name = 'extract_result'
          AND UPPER(COALESCE(c.event_result, '')) = 'SUCCESS'
        )

        OR

        (
          c.event_name = 'download_result'
          AND UPPER(COALESCE(c.event_result, '')) = 'SUCCESS'
        )
      )

    ELSE
      COALESCE(m.is_action, FALSE)

  END AS is_action,


  -- ==========================================================
  -- EXTRACT SUCCESS
  -- ==========================================================

  CASE

    WHEN c._use_normalized_telemetry THEN

      c.event_name = 'extract_result'
      AND UPPER(COALESCE(c.event_result, '')) = 'SUCCESS'

    ELSE
      COALESCE(m.is_extract_success, FALSE)

  END AS is_extract_success,


  -- ==========================================================
  -- DOWNLOAD SUCCESS
  -- ==========================================================

  CASE

    WHEN c._use_normalized_telemetry THEN

      c.event_name = 'download_result'
      AND UPPER(COALESCE(c.event_result, '')) = 'SUCCESS'

    ELSE
      COALESCE(m.is_download_success, FALSE)

  END AS is_download_success,


  -- Existing semantics
  COALESCE(m.is_session, FALSE)
    AS is_session,

  COALESCE(m.is_screen_view, FALSE)
    AS is_screen_view,


  -- ==========================================================
  -- PHASE 4B-1 IDENTITY RESOLUTION
  -- GIỮ NGUYÊN CONTRACT ĐÃ PASS
  -- ==========================================================

  CASE
    WHEN im.mapping_status = 'ACTIVE'
         AND im.app_user_id IS NOT NULL
      THEN im.app_user_id

    ELSE c.user_pseudo_id
  END AS logical_user_id,


  CASE
    WHEN im.mapping_status = 'ACTIVE'
         AND im.app_user_id IS NOT NULL
      THEN im.app_user_id

    ELSE NULL
  END AS app_user_id,


  CASE
    WHEN im.mapping_status = 'ACTIVE'
         AND im.app_user_id IS NOT NULL
      THEN 'ACTIVE'

    WHEN im.mapping_status = 'CONFLICT'
      THEN 'CONFLICT'

    ELSE 'PSEUDO_ONLY'
  END AS identity_status


FROM prepared c


LEFT JOIN
  `tube-hub-video-downloader.vm_analytics.event_semantic_map` m

  ON c.event_name = m.event_name

 AND m.enabled = TRUE

 AND (
   m.valid_from IS NULL
   OR c.activity_date >= m.valid_from
 )

 AND (
   m.valid_to IS NULL
   OR c.activity_date <= m.valid_to
 )


LEFT JOIN
  `tube-hub-video-downloader.vm_analytics.v_identity_map` im

  ON c.user_pseudo_id = im.user_pseudo_id;

-- View: v_data_watermark
CREATE OR REPLACE VIEW `tube-hub-video-downloader.vm_analytics.v_data_watermark`
AS SELECT
  MAX(
    PARSE_DATE('%Y%m%d', ga4_table_suffix)
  ) AS finalized_through_date,

  MAX(activity_date) AS max_activity_date_seen,

  COUNT(DISTINCT ga4_table_suffix) AS finalized_daily_tables

FROM `tube-hub-video-downloader.vm_analytics.v_event_canonical`;

-- View: v_user_install_base_source
CREATE OR REPLACE VIEW `tube-hub-video-downloader.vm_analytics.v_user_install_base_source`
AS WITH user_base AS (

  SELECT
    logical_user_id,

    ARRAY_AGG(
      user_pseudo_id
      IGNORE NULLS
      ORDER BY
        event_ts_utc ASC,
        user_pseudo_id ASC
      LIMIT 1
    )[SAFE_OFFSET(0)]
      AS user_pseudo_id,

    ARRAY_AGG(
      app_user_id
      IGNORE NULLS
      ORDER BY
        event_ts_utc ASC,
        app_user_id ASC
      LIMIT 1
    )[SAFE_OFFSET(0)]
      AS app_user_id,

    ARRAY_AGG(
      identity_status
      IGNORE NULLS
      ORDER BY
        event_ts_utc ASC,
        identity_status ASC
      LIMIT 1
    )[SAFE_OFFSET(0)]
      AS identity_status,

    MIN(install_ts_utc)
      AS install_ts_utc,

    MIN(install_date)
      AS install_date,

    MIN(event_ts_utc)
      AS first_observed_event_ts_utc,

    MAX(event_ts_utc)
      AS last_observed_event_ts_utc,

    MIN(activity_date)
      AS first_observed_event_date,

    MAX(activity_date)
      AS last_observed_event_date,

    MIN(
      IF(
        event_name = 'first_open',
        event_ts_utc,
        NULL
      )
    ) AS first_open_ts_utc,

    ARRAY_AGG(
      app_version
      IGNORE NULLS
      ORDER BY
        event_ts_utc ASC,
        app_version ASC
      LIMIT 1
    )[SAFE_OFFSET(0)]
      AS install_app_version,

    ARRAY_AGG(
      country
      IGNORE NULLS
      ORDER BY
        event_ts_utc ASC,
        country ASC
      LIMIT 1
    )[SAFE_OFFSET(0)]
      AS install_country,

    ARRAY_AGG(
      os_platform
      IGNORE NULLS
      ORDER BY
        event_ts_utc ASC,
        os_platform ASC
      LIMIT 1
    )[SAFE_OFFSET(0)]
      AS install_platform,

    ARRAY_AGG(
      device_category
      IGNORE NULLS
      ORDER BY
        event_ts_utc ASC,
        device_category ASC
      LIMIT 1
    )[SAFE_OFFSET(0)]
      AS device_category,

    ARRAY_AGG(
      acquisition_source
      IGNORE NULLS
      ORDER BY
        event_ts_utc ASC,
        acquisition_source ASC
      LIMIT 1
    )[SAFE_OFFSET(0)]
      AS acquisition_source,

    ARRAY_AGG(
      acquisition_medium
      IGNORE NULLS
      ORDER BY
        event_ts_utc ASC,
        acquisition_medium ASC
      LIMIT 1
    )[SAFE_OFFSET(0)]
      AS acquisition_medium,

    ARRAY_AGG(
      acquisition_campaign
      IGNORE NULLS
      ORDER BY
        event_ts_utc ASC,
        acquisition_campaign ASC
      LIMIT 1
    )[SAFE_OFFSET(0)]
      AS acquisition_campaign

  FROM
    `tube-hub-video-downloader.vm_analytics.v_event_semantic`

  WHERE
    logical_user_id IS NOT NULL
    AND install_date IS NOT NULL

  GROUP BY
    logical_user_id
)

SELECT
  logical_user_id,

  user_pseudo_id,
  app_user_id,
  identity_status,

  install_ts_utc,
  install_date,

  'user_first_touch_timestamp'
    AS install_date_source,

  first_open_ts_utc,

  DATE(
    first_open_ts_utc,
    'Asia/Ho_Chi_Minh'
  ) AS first_open_date,

  first_observed_event_ts_utc,
  first_observed_event_date,

  last_observed_event_ts_utc,
  last_observed_event_date,

  DATE_DIFF(
    last_observed_event_date,
    install_date,
    DAY
  ) AS max_observed_age_days,

  install_app_version,
  install_country,
  install_platform,
  device_category,

  acquisition_source,
  acquisition_medium,
  acquisition_campaign

FROM user_base;
