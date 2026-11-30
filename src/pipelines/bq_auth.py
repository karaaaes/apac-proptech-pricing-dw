import os
import tempfile
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from google.cloud import bigquery
from google.oauth2 import service_account


def get_bq_client() -> bigquery.Client:
    credentials = service_account.Credentials.from_service_account_file(
        os.environ["GCP_KEYFILE_PATH"]
    )
    return bigquery.Client(
        project=os.environ["GCP_PROJECT_ID"],
        credentials=credentials,
        location=os.environ.get("BQ_LOCATION", "australia-southeast1"),
    )


def load_parquet_to_bq(
    client: bigquery.Client,
    parquet_path: Path,
    dataset_id: str,
    table_id: str,
    write_disposition: str = bigquery.WriteDisposition.WRITE_TRUNCATE,
) -> int:
    table_ref = f"{client.project}.{dataset_id}.{table_id}"
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=write_disposition,
    )
    with open(parquet_path, "rb") as f:
        job = client.load_table_from_file(
            f,
            table_ref,
            job_config=job_config,
            location=client.location,
        )
    job.result()
    table = client.get_table(table_ref)
    return int(table.num_rows)


def load_df_to_bq(
    client: bigquery.Client,
    df: pd.DataFrame,
    dataset_id: str,
    table_id: str,
    schema: pa.Schema | None = None,
    write_disposition: str = bigquery.WriteDisposition.WRITE_TRUNCATE,
) -> int:
    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as tmp:
        tmp_path = Path(tmp.name)
    try:
        table = pa.Table.from_pandas(df, schema=schema, preserve_index=False)
        pq.write_table(table, tmp_path, compression="snappy")
        return load_parquet_to_bq(
            client=client,
            parquet_path=tmp_path,
            dataset_id=dataset_id,
            table_id=table_id,
            write_disposition=write_disposition,
        )
    finally:
        tmp_path.unlink(missing_ok=True)
