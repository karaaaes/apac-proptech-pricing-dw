{{
    config(
        materialized='table',
        partition_by={'field': 'calendar_date', 'data_type': 'date'},
        cluster_by=['city', 'neighbourhood', 'room_type']
    )
}}

WITH fx AS (
    SELECT
        currency_code,
        CAST(local_to_usd_rate AS NUMERIC) AS local_to_usd_rate
    FROM {{ source('raw_proptech', 'raw_fx_rates') }}
)

SELECT
    c.calendar_pk,
    p.property_scd_sk,
    d.city_date_sk,
    c.listing_id,
    c.city,
    p.neighbourhood,
    p.room_type,
    c.calendar_date,
    d.is_weekend,
    d.is_public_holiday,
    d.is_rainy_season_day,
    c.is_available,
    c.is_booked,
    COALESCE(
        c.nightly_price_local,
        p.base_price_local
    ) AS effective_price_local,
    ROUND(
        COALESCE(c.nightly_price_local, p.base_price_local)
        * fx.local_to_usd_rate,
        2
    ) AS effective_price_usd,
    CASE
        WHEN c.is_booked
            THEN COALESCE(c.nightly_price_local, p.base_price_local)
        ELSE 0
    END AS est_revenue_local,
    CASE
        WHEN c.is_booked
            THEN ROUND(
                COALESCE(c.nightly_price_local, p.base_price_local)
                * fx.local_to_usd_rate,
                2
            )
        ELSE 0
    END AS est_revenue_usd
FROM {{ ref('stg_calendar_daily') }} AS c
INNER JOIN {{ ref('dim_property_scd2') }} AS p
    ON
        c.listing_id = p.listing_id
        AND p.is_current = TRUE
LEFT JOIN {{ ref('dim_date_apac') }} AS d
    ON
        c.city = d.city
        AND c.calendar_date = d.calendar_date
LEFT JOIN fx
    ON p.currency_code = fx.currency_code
WHERE COALESCE(c.nightly_price_local, p.base_price_local) > 0
