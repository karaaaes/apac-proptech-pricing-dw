{% snapshot snap_listings_pricing %}

{{
    config(
        target_schema='silver_proptech',
        unique_key='listing_id',
        strategy='check',
        check_cols=['base_price_local', 'minimum_nights', 'is_superhost']
    )
}}

SELECT
    CAST(listing_id AS INT64) AS listing_id,
    city,
    country_code,
    currency_code,
    neighbourhood,
    property_type,
    room_type,
    CAST(accommodates AS INT64) AS accommodates,
    CAST(base_price_local AS NUMERIC) AS base_price_local,
    CAST(minimum_nights AS INT64) AS minimum_nights,
    CAST(is_superhost AS BOOL) AS is_superhost,
    CAST(review_score AS NUMERIC) AS review_score,
    CAST(updated_at AS TIMESTAMP) AS source_updated_at
FROM {{ source('raw_proptech', 'raw_pg_listings') }}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY listing_id
    ORDER BY updated_at DESC
) = 1

{% endsnapshot %}
