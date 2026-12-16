-- =====================================================
-- SCHEDULED QUERY #2: Tube Hub Retention V2 Daily Refresh (FINOPS OPTIMIZED)
-- Lịch chạy đề xuất: every day 19:15 (UTC) = 02:15 giờ Việt Nam
-- Region: asia-southeast1
-- Chỉ cập nhật bảng: user_retention_daily_v2
-- Đọc từ bảng tổng hợp bi_user_day thay vì quét raw v_event_semantic (~99.7% tiết kiệm chi phí)
-- =====================================================

DECLARE valid_from DATE DEFAULT COALESCE(
  (
    SELECT measurement_valid_from
    FROM `tube-hub-video-downloader.vm_analytics.pipeline_settings`
    WHERE config_id = 'default' AND enabled = TRUE
    QUALIFY ROW_NUMBER() OVER (ORDER BY updated_at DESC) = 1
  ),
  DATE '2026-12-17'
);

DECLARE observation_end DATE DEFAULT (
  SELECT GREATEST(
    valid_from,
    LEAST(
      DATE_SUB(
        CURRENT_DATE('Asia/Ho_Chi_Minh'),
        INTERVAL 4 DAY
      ),
      COALESCE(
        MAX(
          SAFE.PARSE_DATE(
            '%Y%m%d',
            REGEXP_EXTRACT(table_id, r'^events_(\d{8})$')
          )
        ),
        valid_from
      )
    )
  )
  FROM `tube-hub-video-downloader.analytics_563743979.__TABLES__`
  WHERE row_count > 0
    AND REGEXP_CONTAINS(table_id, r'^events_[0-9]{8}$')
);

-- Không cho phép observation_end lùi về trước (an toàn cho lần chạy đầu khi bảng còn rỗng).
ASSERT observation_end >= COALESCE(
  (
    SELECT MAX(observation_end)
    FROM `tube-hub-video-downloader.vm_analytics.user_retention_daily_v2`
  ),
  DATE '2000-01-01'
) AS 'Observation cutoff must not go backwards';

-- =====================================================
-- BƯỚC 1: TÍNH RETENTION V2 (từ user_install_base + bi_user_day)
-- =====================================================

CREATE TEMP TABLE next_retention AS

WITH installs AS (
  SELECT
    logical_user_id,
    MIN(install_date) AS install_date
  FROM `tube-hub-video-downloader.vm_analytics.user_install_base`
  WHERE logical_user_id IS NOT NULL
    AND install_date BETWEEN valid_from
                         AND observation_end
  GROUP BY logical_user_id
),

active_days AS (
  SELECT DISTINCT
    logical_user_id,
    activity_date
  FROM `tube-hub-video-downloader.vm_analytics.bi_user_day`
  WHERE logical_user_id IS NOT NULL
    AND activity_date BETWEEN DATE_ADD(valid_from, INTERVAL 1 DAY)
                          AND observation_end
    AND (
      is_active
      OR sessions > 0
      OR screen_views > 0
      OR click_download > 0
      OR browser_open > 0
      OR purchase_starts > 0
    )
),

user_return_days AS (
  SELECT
    i.logical_user_id,
    i.install_date,
    COALESCE(
      ARRAY_AGG(
        DISTINCT DATE_DIFF(a.activity_date, i.install_date, DAY)
        IGNORE NULLS
      ),
      ARRAY<INT64>[]
    ) AS return_days
  FROM installs i
  LEFT JOIN active_days a
    ON i.logical_user_id = a.logical_user_id
   AND a.activity_date > i.install_date
  GROUP BY
    i.logical_user_id,
    i.install_date
),

user_horizons AS (
  SELECT
    install_date,
    horizon_day,
    DATE_ADD(install_date, INTERVAL horizon_day DAY) <= observation_end AS mature,
    horizon_day IN UNNEST(return_days) AS returned_exact,
    EXISTS (
      SELECT 1
      FROM UNNEST(return_days) AS d
      WHERE d <= horizon_day
    ) AS returned_by_day,
    (
      SELECT MIN(d)
      FROM UNNEST(return_days) AS d
    ) AS first_return_day
  FROM user_return_days
  CROSS JOIN UNNEST([1, 2, 3, 4, 5, 6, 7, 10, 20, 30, 60, 90]) AS horizon_day
)

SELECT
  install_date,
  CONCAT('D', CAST(horizon_day AS STRING)) AS horizon_id,
  horizon_day,
  COUNT(*) AS cohort_users,
  COUNTIF(mature) AS eligible_users,
  IF(mature, COUNTIF(returned_exact), NULL) AS returned_exact_day,
  IF(mature, ROUND(100 * SAFE_DIVIDE(COUNTIF(returned_exact), COUNT(*)), 2), NULL) AS exact_retention_pct,
  IF(mature, COUNTIF(returned_by_day), NULL) AS returned_by_day,
  IF(mature, ROUND(100 * SAFE_DIVIDE(COUNTIF(returned_by_day), COUNT(*)), 2), NULL) AS cumulative_retention_pct,
  IF(mature, COUNTIF(NOT returned_by_day), NULL) AS not_returned_by_day,
  IF(mature, COUNTIF(first_return_day = horizon_day), NULL) AS first_return_on_day,
  mature,
  IF(mature, 'PROVISIONAL', 'NOT_MATURE') AS data_status,
  observation_end AS observation_end,
  CURRENT_TIMESTAMP() AS generated_at
FROM user_horizons
GROUP BY
  install_date,
  horizon_day,
  mature;

-- =====================================================
-- BƯỚC 2: VALIDATION TRƯỚC KHI GHI ĐÈ
-- =====================================================

ASSERT (
  SELECT COUNTIF(
    mature
    AND (
      returned_exact_day > returned_by_day
      OR returned_by_day + not_returned_by_day != eligible_users
    )
  ) = 0
  FROM next_retention
) AS 'Retention consistency validation failed';

ASSERT (
  SELECT COUNTIF(
    NOT mature
    AND (
      returned_exact_day IS NOT NULL
      OR returned_by_day IS NOT NULL
      OR not_returned_by_day IS NOT NULL
    )
  ) = 0
  FROM next_retention
) AS 'Immature cohort validation failed';

-- =====================================================
-- BƯỚC 3: REFRESH BẢNG RETENTION V2
-- =====================================================

CREATE OR REPLACE TABLE
  `tube-hub-video-downloader.vm_analytics.user_retention_daily_v2`
PARTITION BY install_date
CLUSTER BY horizon_day
AS
SELECT *
FROM next_retention;
