WITH source_history AS (
    SELECT
        city,
        country_code,
        currency_code,
        neighbourhood,
        property_type,
        room_type,
        CAST(listing_id AS INT64) AS listing_id,
        CAST(accommodates AS INT64) AS accommodates,
        CAST(base_price_local AS NUMERIC) AS base_price_local,
        CAST(minimum_nights AS INT64) AS minimum_nights,
        CAST(is_superhost AS BOOL) AS is_superhost,
        CAST(review_score AS NUMERIC) AS review_score,
        CAST(updated_at AS TIMESTAMP) AS source_updated_at
    FROM {{ source('raw_proptech', 'raw_pg_listings') }}
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY listing_id, updated_at
        ORDER BY updated_at
    ) = 1
),

with_prev AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY listing_id
            ORDER BY source_updated_at
        ) AS version_seq,
        LAG(base_price_local) OVER (
            PARTITION BY listing_id
            ORDER BY source_updated_at
        ) AS prev_base_price_local,
        LAG(minimum_nights) OVER (
            PARTITION BY listing_id
            ORDER BY source_updated_at
        ) AS prev_minimum_nights,
        LAG(is_superhost) OVER (
            PARTITION BY listing_id
            ORDER BY source_updated_at
        ) AS prev_is_superhost
    FROM source_history
),

changed_versions AS (
    SELECT *
    FROM with_prev
    WHERE
        version_seq = 1
        OR base_price_local IS DISTINCT FROM prev_base_price_local
        OR minimum_nights IS DISTINCT FROM prev_minimum_nights
        OR is_superhost IS DISTINCT FROM prev_is_superhost
)

SELECT
    {{
        dbt_utils.generate_surrogate_key([
            'listing_id',
            'source_updated_at'
        ])
    }} AS property_scd_sk,
    listing_id,
    city,
    country_code,
    currency_code,
    neighbourhood,
    property_type,
    room_type,
    accommodates,
    base_price_local,
    minimum_nights,
    is_superhost,
    review_score,
    source_updated_at AS valid_from,
    LEAD(source_updated_at) OVER (
        PARTITION BY listing_id
        ORDER BY source_updated_at
    ) AS valid_to,
    LEAD(source_updated_at) OVER (
        PARTITION BY listing_id
        ORDER BY source_updated_at
    ) IS NULL AS is_current
FROM changed_versions
