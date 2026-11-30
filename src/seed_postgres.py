import io
import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import psycopg2

CITIES = [
    {"slug": "sydney", "name": "Sydney", "country": "AU", "currency": "AUD"},
    {"slug": "melbourne", "name": "Melbourne", "country": "AU", "currency": "AUD"},
    {"slug": "singapore", "name": "Singapore", "country": "SG", "currency": "SGD"},
]

LISTINGS_COLS = [
    "listing_id",
    "city",
    "country_code",
    "currency_code",
    "host_id",
    "is_superhost",
    "neighbourhood",
    "property_type",
    "room_type",
    "accommodates",
    "bedrooms",
    "base_price_local",
    "minimum_nights",
    "review_score",
    "updated_at",
]

CALENDAR_COLS = [
    "calendar_pk",
    "listing_id",
    "city",
    "calendar_date",
    "is_available",
    "nightly_price",
    "minimum_nights",
    "updated_at",
]


def clean_price(series: pd.Series) -> pd.Series:
    return pd.to_numeric(
        series.astype(str).str.replace(r"[$,]", "", regex=True),
        errors="coerce",
    )


def copy_dataframe(conn, df: pd.DataFrame, table: str, cols: list[str]) -> None:
    buf = io.StringIO()
    df[cols].to_csv(buf, index=False, header=False, na_rep="\\N")
    buf.seek(0)
    with conn.cursor() as cur:
        cur.copy_expert(
            f"COPY {table} ({','.join(cols)}) FROM STDIN WITH CSV NULL '\\N'",
            buf,
        )
    conn.commit()


def copy_calendar_chunk(conn, df: pd.DataFrame, cols: list[str]) -> int:
    if df.empty:
        return 0
    buf = io.StringIO()
    df[cols].to_csv(buf, index=False, header=False, na_rep="\\N")
    buf.seek(0)
    with conn.cursor() as cur:
        cur.copy_expert(
            f"COPY tmp_calendar ({','.join(cols)}) FROM STDIN WITH CSV NULL '\\N'",
            buf,
        )
        cur.execute(
            f"""
            INSERT INTO calendar ({','.join(cols)})
            SELECT {','.join(cols)} FROM tmp_calendar
            ON CONFLICT (calendar_pk) DO NOTHING;
            """
        )
        inserted = cur.rowcount
    conn.commit()
    return inserted


def find_min_calendar_date(path: Path, valid_listing_ids: set[int]) -> pd.Timestamp:
    min_date: pd.Timestamp | None = None
    for chunk in pd.read_csv(
        path,
        usecols=["listing_id", "date"],
        chunksize=500_000,
        low_memory=False,
    ):
        listing_ids = pd.to_numeric(chunk["listing_id"], errors="coerce")
        mask = listing_ids.isin(valid_listing_ids)
        dates = pd.to_datetime(chunk.loc[mask, "date"], errors="coerce").dropna()
        if not dates.empty:
            chunk_min = dates.min()
            if min_date is None or chunk_min < min_date:
                min_date = chunk_min
    if min_date is None:
        raise ValueError(f"No valid calendar dates found in {path}")
    return min_date


def main() -> None:
    conn = psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )
    window_days = int(os.getenv("CALENDAR_WINDOW_DAYS", "90"))
    now_iso = datetime.now(timezone.utc).isoformat()

    try:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE calendar, listings RESTART IDENTITY CASCADE;")
            cur.execute("CREATE TEMP TABLE tmp_calendar (LIKE calendar) ON COMMIT DELETE ROWS;")
        conn.commit()

        for cfg in CITIES:
            base = Path("/app/data/raw") / cfg["slug"]
            print(f"[SEED] Processing {cfg['name']}...")

            # 1. Load Listings
            lst = pd.read_csv(base / "listings.csv.gz", low_memory=False)
            lst_out = pd.DataFrame(
                {
                    "listing_id": lst["id"].astype("int64"),
                    "city": cfg["name"],
                    "country_code": cfg["country"],
                    "currency_code": cfg["currency"],
                    "host_id": pd.to_numeric(lst["host_id"], errors="coerce").astype("Int64"),
                    "is_superhost": lst["host_is_superhost"].eq("t"),
                    "neighbourhood": (
                        lst["neighbourhood_cleansed"]
                        .fillna("Unknown")
                        .astype(str)
                        .str.slice(0, 128)
                    ),
                    "property_type": (
                        lst["property_type"]
                        .fillna("Unknown")
                        .astype(str)
                        .str.slice(0, 128)
                    ),
                    "room_type": (
                        lst["room_type"]
                        .fillna("Unknown")
                        .astype(str)
                        .str.slice(0, 64)
                    ),
                    "accommodates": pd.to_numeric(lst["accommodates"], errors="coerce").astype("Int64"),
                    "bedrooms": pd.to_numeric(lst["bedrooms"], errors="coerce"),
                    "base_price_local": clean_price(lst["price"]),
                    "minimum_nights": pd.to_numeric(lst["minimum_nights"], errors="coerce").astype("Int64"),
                    "review_score": pd.to_numeric(lst["review_scores_rating"], errors="coerce"),
                    "updated_at": now_iso,
                }
            ).drop_duplicates(subset=["listing_id"])

            copy_dataframe(conn, lst_out, "listings", LISTINGS_COLS)
            valid_listing_ids = set(lst_out["listing_id"])
            listing_base_price = lst_out.set_index("listing_id")["base_price_local"]
            listings_count = len(lst_out)
            del lst, lst_out
            print(f"[SEED]   -> Loaded {listings_count:,} listings for {cfg['name']}")

            # 2. Load Calendar in chunks (low memory footprint, filtered to forward window)
            cal_path = base / "calendar.csv.gz"
            min_date = find_min_calendar_date(cal_path, valid_listing_ids)
            max_date = min_date + pd.Timedelta(days=window_days)

            cal_wanted_cols = {"listing_id", "date", "available", "price", "minimum_nights"}
            total_cal_rows = 0
            for cal in pd.read_csv(
                cal_path,
                usecols=lambda c: c in cal_wanted_cols,
                chunksize=250_000,
                low_memory=False,
            ):
                cal["listing_id"] = pd.to_numeric(cal["listing_id"], errors="coerce")
                cal = cal.dropna(subset=["listing_id"])
                cal["listing_id"] = cal["listing_id"].astype("int64")
                cal = cal[cal["listing_id"].isin(valid_listing_ids)]
                if cal.empty:
                    continue

                cal["date"] = pd.to_datetime(cal["date"], errors="coerce")
                cal = cal.dropna(subset=["date"])
                cal = cal[cal["date"] < max_date]
                if cal.empty:
                    continue

                if "price" in cal.columns:
                    nightly_price = clean_price(cal["price"])
                else:
                    # Newer Inside Airbnb calendar exports omit 'price'; fall back to listing base price
                    nightly_price = cal["listing_id"].map(listing_base_price)

                cal_date_str = cal["date"].dt.strftime("%Y-%m-%d")
                cal_out = pd.DataFrame(
                    {
                        "calendar_pk": (
                            cal["listing_id"].astype(str) + "_" + cal_date_str
                        ).str.slice(0, 64),
                        "listing_id": cal["listing_id"],
                        "city": cfg["name"],
                        "calendar_date": cal_date_str,
                        "is_available": cal["available"].eq("t"),
                        "nightly_price": nightly_price,
                        "minimum_nights": pd.to_numeric(cal["minimum_nights"], errors="coerce").astype("Int64"),
                        "updated_at": now_iso,
                    }
                ).drop_duplicates(subset=["calendar_pk"])

                total_cal_rows += copy_calendar_chunk(conn, cal_out, CALENDAR_COLS)

            print(f"[SEED]   -> Loaded {total_cal_rows:,} calendar rows for {cfg['name']}")

        print("[SEED] All cities loaded successfully.")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
