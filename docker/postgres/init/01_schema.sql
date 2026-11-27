CREATE TABLE IF NOT EXISTS listings (
    listing_id       BIGINT PRIMARY KEY,
    city             VARCHAR(32) NOT NULL,
    country_code     VARCHAR(2) NOT NULL,
    currency_code    VARCHAR(3) NOT NULL,
    host_id          BIGINT,
    is_superhost     BOOLEAN DEFAULT FALSE,
    neighbourhood    VARCHAR(128),
    property_type    VARCHAR(128),
    room_type        VARCHAR(64),
    accommodates     INTEGER,
    bedrooms         NUMERIC(4, 1),
    base_price_local NUMERIC(12, 2),
    minimum_nights   INTEGER,
    review_score     NUMERIC(4, 2),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS calendar (
    calendar_pk    VARCHAR(64) PRIMARY KEY,
    listing_id     BIGINT NOT NULL REFERENCES listings (listing_id),
    city           VARCHAR(32) NOT NULL,
    calendar_date  DATE NOT NULL,
    is_available   BOOLEAN NOT NULL,
    nightly_price  NUMERIC(12, 2),
    minimum_nights INTEGER,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_listings_updated_at ON listings (updated_at);
CREATE INDEX idx_calendar_updated_at ON calendar (updated_at);
CREATE INDEX idx_calendar_city_date ON calendar (city, calendar_date);

CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_listings_updated_at
    BEFORE UPDATE ON listings
    FOR EACH ROW
    EXECUTE FUNCTION set_updated_at();