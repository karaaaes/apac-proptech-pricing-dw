SELECT
    calendar_pk,
    city,
    CAST(listing_id AS INT64) AS listing_id,
    CAST(calendar_date AS DATE) AS calendar_date,
    CAST(is_available AS BOOL) AS is_available,
    NOT CAST(is_available AS BOOL) AS is_booked,
    CAST(nightly_price AS NUMERIC) AS nightly_price_local,
    CAST(minimum_nights AS INT64) AS minimum_nights,
    CAST(updated_at AS TIMESTAMP) AS source_updated_at
FROM {{ source('raw_proptech', 'raw_pg_calendar') }}
