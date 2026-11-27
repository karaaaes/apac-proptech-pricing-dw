import os

import dlt
from dlt.sources.sql_database import sql_database

from src.pipelines.bq_auth import configure_dlt_bigquery


def main() -> None:
    configure_dlt_bigquery()
    pg_uri = (
        f"postgresql+psycopg2://{os.environ['POSTGRES_USER']}:"
        f"{os.environ['POSTGRES_PASSWORD']}@{os.environ['POSTGRES_HOST']}:"
        f"{os.environ['POSTGRES_PORT']}/{os.environ['POSTGRES_DB']}"
    )

    source = sql_database(
        credentials=pg_uri,
        schema="public",
        table_names=["listings", "calendar"],
        backend="pyarrow",
        chunk_size=50000,
    )

    # Incremental watermark + MERGE ke BigQuery
    source.listings.apply_hints(
        table_name="raw_pg_listings",
        incremental=dlt.sources.incremental("updated_at"),
        write_disposition="merge",
        primary_key="listing_id",
    )
    source.calendar.apply_hints(
        table_name="raw_pg_calendar",
        incremental=dlt.sources.incremental("updated_at"),
        write_disposition="merge",
        primary_key="calendar_pk",
    )

    pipeline = dlt.pipeline(
        pipeline_name="proptech_pg_to_bq",
        destination="bigquery",
        dataset_name=os.environ["BQ_DATASET_RAW"],
    )
    load_info = pipeline.run(source)
    print(load_info)


if __name__ == "__main__":
    main()