import os
import tempfile
from datetime import datetime
from pathlib import Path

import psycopg2
import pyarrow as pa
import pyarrow.parquet as pq
from google.api_core.exceptions import NotFound
from google.cloud import bigquery

from src.pipelines.bq_auth import get_bq_client, load_parquet_to_bq

CHUNK_SIZE = 100_000

LISTINGS_SCHEMA = pa.schema(
    [
        ("listing_id", pa.int64()),
        ("city", pa.string()),
        ("country_code", pa.string()),
        ("currency_code", pa.string()),
        ("host_id", pa.int64()),
        ("is_superhost", pa.bool_()),
        ("neighbourhood", pa.string()),
        ("property_type", pa.string()),
        ("room_type", pa.string()),
        ("accommodates", pa.int64()),
        ("bedrooms", pa.float64()),
        ("base_price_local", pa.float64()),
        ("minimum_nights", pa.int64()),
        ("review_score", pa.float64()),
        ("updated_at", pa.timestamp("us", tz="UTC")),
    ]
)

CALENDAR_SCHEMA = pa.schema(
    [
        ("calendar_pk", pa.string()),
        ("listing_id", pa.int64()),
        ("city", pa.string()),
        ("calendar_date", pa.date32()),
        ("is_available", pa.bool_()),
        ("nightly_price", pa.float64()),
        ("minimum_nights", pa.int64()),
        ("updated_at", pa.timestamp("us", tz="UTC")),
    ]
)


def get_bq_table_watermark(
    client: bigquery.Client, dataset_id: str, table_id: str
) -> tuple[int, datetime | None]:
    table_ref = f"{client.project}.{dataset_id}.{table_id}"
    try:
        table = client.get_table(table_ref)
    except NotFound:
        return 0, None

    if table.num_rows == 0:
        return 0, None

    query = f"SELECT MAX(updated_at) AS max_ts FROM `{table_ref}`"
    rows = list(client.query(query, location=client.location).result())
    max_ts = rows[0]["max_ts"] if rows else None
    return int(table.num_rows), max_ts


def export_query_to_parquet(
    conn,
    query: str,
    params: tuple,
    schema: pa.Schema,
    output_path: Path,
    cursor_name: str,
) -> int:
    total_rows = 0
    col_names = schema.names
    with pq.ParquetWriter(output_path, schema, compression="snappy") as writer:
        with conn.cursor(name=cursor_name) as cur:
            cur.itersize = CHUNK_SIZE
            cur.execute(query, params)
            while True:
                batch = cur.fetchmany(CHUNK_SIZE)
                if not batch:
                    break
                columns = list(zip(*batch))
                arrays = [
                    pa.array(col, type=schema.field(i).type)
                    for i, col in enumerate(columns)
                ]
                writer.write_table(pa.Table.from_arrays(arrays, names=col_names))
                total_rows += len(batch)
    return total_rows


def ingest_listings(conn, client: bigquery.Client, dataset_id: str) -> None:
    table_id = "raw_pg_listings"
    bq_rows, max_ts = get_bq_table_watermark(client, dataset_id, table_id)

    where_clause = "WHERE updated_at > %s" if max_ts is not None else ""
    params = (max_ts,) if max_ts is not None else ()
    query = f"""
        SELECT
            listing_id,
            city,
            country_code,
            currency_code,
            host_id,
            is_superhost,
            neighbourhood,
            property_type,
            room_type,
            accommodates,
            bedrooms::DOUBLE PRECISION,
            base_price_local::DOUBLE PRECISION,
            minimum_nights,
            review_score::DOUBLE PRECISION,
            updated_at
        FROM public.listings
        {where_clause}
        ORDER BY updated_at, listing_id
    """

    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as tmp:
        tmp_path = Path(tmp.name)
    try:
        exported = export_query_to_parquet(
            conn, query, params, LISTINGS_SCHEMA, tmp_path, "export_listings"
        )
        if exported == 0:
            print(f"[INGEST-PG] {table_id}: no new/updated rows (total={bq_rows:,}).")
            return

        # Append-only CDC log in BigQuery Sandbox (zero DML) for SCD Type 2
        disposition = (
            bigquery.WriteDisposition.WRITE_TRUNCATE
            if bq_rows == 0
            else bigquery.WriteDisposition.WRITE_APPEND
        )
        total_bq = load_parquet_to_bq(
            client, tmp_path, dataset_id, table_id, write_disposition=disposition
        )
        print(
            f"[INGEST-PG] {table_id}: loaded {exported:,} rows "
            f"({disposition}), total in BQ={total_bq:,}."
        )
    finally:
        tmp_path.unlink(missing_ok=True)


def ingest_calendar(conn, client: bigquery.Client, dataset_id: str) -> None:
    table_id = "raw_pg_calendar"
    bq_rows, bq_max_ts = get_bq_table_watermark(client, dataset_id, table_id)

    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*), MAX(updated_at) FROM public.calendar")
        pg_rows, pg_max_ts = cur.fetchone()

    if bq_rows == pg_rows and bq_max_ts is not None and pg_max_ts is not None:
        if pg_max_ts <= bq_max_ts:
            print(f"[INGEST-PG] {table_id}: already up to date ({bq_rows:,} rows).")
            return

    query = """
        SELECT
            calendar_pk,
            listing_id,
            city,
            calendar_date,
            is_available,
            nightly_price::DOUBLE PRECISION,
            minimum_nights,
            updated_at
        FROM public.calendar
    """

    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as tmp:
        tmp_path = Path(tmp.name)
    try:
        exported = export_query_to_parquet(
            conn, query, (), CALENDAR_SCHEMA, tmp_path, "export_calendar"
        )
        total_bq = load_parquet_to_bq(
            client,
            tmp_path,
            dataset_id,
            table_id,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )
        print(
            f"[INGEST-PG] {table_id}: loaded {exported:,} rows "
            f"(WRITE_TRUNCATE), total in BQ={total_bq:,}."
        )
    finally:
        tmp_path.unlink(missing_ok=True)


def main() -> None:
    client = get_bq_client()
    dataset_id = os.environ["BQ_DATASET_RAW"]

    conn = psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )
    try:
        ingest_listings(conn, client, dataset_id)
        ingest_calendar(conn, client, dataset_id)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
