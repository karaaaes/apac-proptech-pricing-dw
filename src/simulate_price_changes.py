import os

import psycopg2


def main() -> None:
    conn = psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )
    try:
        with conn.cursor() as cur:
            # Mutasi deterministik 5% listing (listing_id % 20 = 0): naikkan harga 15%
            cur.execute(
                """
                UPDATE listings
                SET
                    base_price_local = ROUND(base_price_local * 1.15, 2),
                    minimum_nights = LEAST(minimum_nights + 1, 14)
                WHERE MOD(listing_id, 20) = 0;
                """
            )
            updated_count = cur.rowcount
        conn.commit()
    finally:
        conn.close()

    print(
        f"[DAY-2 SIM] Updated {updated_count:,} listings (+15% price). "
        "Trigger refreshed updated_at."
    )


if __name__ == "__main__":
    main()
