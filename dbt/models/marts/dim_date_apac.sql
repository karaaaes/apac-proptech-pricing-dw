WITH calendar_spine AS (
    SELECT DISTINCT
        city,
        calendar_date
    FROM {{ ref('stg_calendar_daily') }}
),

city_holidays AS (
    SELECT
        c.city,
        CAST(h.holiday_date AS DATE) AS holiday_date,
        STRING_AGG(h.holiday_name, ' / ') AS holiday_name
    FROM (
        SELECT
            'Sydney' AS city,
            'AU' AS cc,
            'AU-NSW' AS st
        UNION ALL
        SELECT
            'Melbourne' AS city,
            'AU' AS cc,
            'AU-VIC' AS st
        UNION ALL
        SELECT
            'Singapore' AS city,
            'SG' AS cc,
            'SG' AS st
    ) AS c
    INNER JOIN {{ source('raw_proptech', 'raw_au_sg_holidays') }} AS h
        ON
            h.country_code = c.cc
            AND (
                h.is_global = TRUE
                OR c.st IN UNNEST(SPLIT(COALESCE(h.counties_csv, ''), ','))
            )
    GROUP BY 1, 2
),

weather_seasonal AS (
    SELECT
        city,
        EXTRACT(MONTH FROM CAST(observed_date AS DATE)) AS obs_month,
        EXTRACT(DAY FROM CAST(observed_date AS DATE)) AS obs_day,
        AVG(temp_max_c) AS baseline_temp_max_c,
        AVG(precipitation_mm) AS baseline_precip_mm
    FROM {{ source('raw_proptech', 'raw_weather_baseline') }}
    GROUP BY 1, 2, 3
)

SELECT
    {{
        dbt_utils.generate_surrogate_key([
            's.city',
            's.calendar_date'
        ])
    }} AS city_date_sk,
    s.city,
    s.calendar_date,
    EXTRACT(DAYOFWEEK FROM s.calendar_date) IN (1, 7) AS is_weekend,
    h.holiday_name IS NOT NULL AS is_public_holiday,
    h.holiday_name,
    ROUND(w.baseline_temp_max_c, 1) AS seasonal_temp_max_c,
    ROUND(w.baseline_precip_mm, 1) AS seasonal_precip_mm,
    COALESCE(w.baseline_precip_mm, 0) >= 5.0 AS is_rainy_season_day
FROM calendar_spine AS s
LEFT JOIN city_holidays AS h
    ON
        s.city = h.city
        AND s.calendar_date = h.holiday_date
LEFT JOIN weather_seasonal AS w
    ON
        s.city = w.city
        AND EXTRACT(MONTH FROM s.calendar_date) = w.obs_month
        AND EXTRACT(DAY FROM s.calendar_date) = w.obs_day
