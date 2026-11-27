import json
import os
import dlt

def configure_dlt_bigquery() -> None:
    key_path = os.environ["GCP_KEYFILE_PATH"]
    with open(key_path, "r", encoding="utf-8") as f:
        sa = json.load(f)
    dlt.secrets["destination.bigquery.credentials.project_id"] = os.environ["GCP_PROJECT_ID"]
    dlt.secrets["destination.bigquery.credentials.private_key"] = sa["private_key"]
    dlt.secrets["destination.bigquery.credentials.client_email"] = sa["client_email"]
    dlt.config["destination.bigquery.location"] = os.environ.get("BQ_LOCATION","australia-southeast1")