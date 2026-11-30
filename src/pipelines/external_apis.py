import os
from datetime import date, timedelta

import httpx
import pandas as pd
import pyarrow as pa
from google.cloud import bigquery
from tenacity import retry, stop_after_attempt, wait_exponential

from src.pipelines.bq_auth import get_bq_client, load_df_to_bq

CITY_GEO = [
    {
        "city": "Sydney",
        "country": "AU",
        "state": "AU-NSW",
        "lat": -33.8688,
        "lon": 151.2093,
        "tz": "Australia/Sydney",
    },
    {
        "city": "Melbourne",
        "country": "AU",
        "state": "AU-VIC",
        "lat": -37.8136,
        "lon": 144.9631,
        "tz": "Australia/Melbourne",
    },
    {
        "city": "Singapore",
        "country": "SG",
        "state": None,
        "lat": 1.3521,
        "lon": 103.8198,
        "tz": "Asia/Singapore",
    },
]

HOLIDAYS_SCHEMA = pa.schema(
    [
        ("holiday_date", pa.string()),
        ("country_code", pa.string()),
        ("holiday_name", pa.string()),
        ("is_global", pa.bool_()),
        ("counties_csv", pa.string()),
    ]
)

WEATHER_SCHEMA = pa.schema(
    [
        ("city", pa.string()),
        ("observed_date", pa.string()),
        ("temp_max_c", pa.float64()),
        ("temp_min_c", pa.float64()),
        ("precipitation_mm", pa.float64()),
        ("weather_code", pa.int64()),
    ]
)

FX_SCHEMA = pa.schema(
    [
        ("currency_code", pa.string()),
        ("local_to_usd_rate", pa.float64()),
        ("usd_to_local_rate", pa.float64()),
        ("rate_date", pa.string()),
    ]
)


@retry(stop=stop_after_attempt(3), wait=wait_exponential(min=2, max=10))
def fetch_json(url: str, params: dict | None = None):
    with httpx.Client(timeout=30.0, follow_redirects=True) as client:
        resp = client.get(url, params=params)
        resp.raise_for_status()
        return resp.json()


def fetch_holidays() -> pd.DataFrame:
    current_year = date.today().year
    records = []
    for year in (current_year, current_year + 1):
        for country in ("AU", "SG"):
            rows = fetch_json(
                f"https://date.nager.at/api/v3/PublicHolidays/{year}/{country}"
            )
            for item in rows:
                counties = item.get("counties") or []
                records.append(
                    {
                        "holiday_date": item["date"],
                        "country_code": country,
                        "holiday_name": item["name"],
                        "is_global": bool(item.get("global", False)),
                        "counties_csv": ",".join(counties),
                    }
                )
    return pd.DataFrame(records)


def fetch_weather_baseline() -> pd.DataFrame:
    # Ambil 365 hari historis penuh (H-370 s/d H-5) sebagai Seasonal Weather Baseline
    end_dt = date.today() - timedelta(days=5)
    start_dt = end_dt - timedelta(days=364)

    records = []
    for cfg in CITY_GEO:
        payload = fetch_json(
            "https://archive-api.open-meteo.com/v1/archive",
            params={
                "latitude": cfg["lat"],
                "longitude": cfg["lon"],
                "start_date": start_dt.isoformat(),
                "end_date": end_dt.isoformat(),
                "daily": "temperature_2m_max,temperature_2m_min,precipitation_sum,weather_code",
                "timezone": cfg["tz"],
            },
        )
        daily = payload.get("daily", {})
        times = daily.get("time", [])
        temp_max = daily.get("temperature_2m_max", [])
        temp_min = daily.get("temperature_2m_min", [])
        precip = daily.get("precipitation_sum", [])
        wcode = daily.get("weather_code", [])

        for i, obs_date in enumerate(times):
            records.append(
                {
                    "city": cfg["city"],
                    "observed_date": obs_date,
                    "temp_max_c": temp_max[i] if i < len(temp_max) else None,
                    "temp_min_c": temp_min[i] if i < len(temp_min) else None,
                    "precipitation_mm": precip[i] if i < len(precip) else None,
                    "weather_code": wcode[i] if i < len(wcode) else None,
                }
            )
    return pd.DataFrame(records)


def fetch_fx_rates() -> pd.DataFrame:
    payload = fetch_json(
        "https://api.frankfurter.dev/v1/latest",
        params={"base": "USD", "symbols": "AUD,SGD"},
    )
    rate_date = payload.get("date", date.today().isoformat())
    rates = payload.get("rates", {})

    records = []
    for currency, usd_to_local in rates.items():
        records.append(
            {
                "currency_code": currency,
                "local_to_usd_rate": round(1.0 / float(usd_to_local), 6),
                "usd_to_local_rate": float(usd_to_local),
                "rate_date": rate_date,
            }
        )

    records.append(
        {
            "currency_code": "USD",
            "local_to_usd_rate": 1.0,
            "usd_to_local_rate": 1.0,
            "rate_date": rate_date,
        }
    )
    return pd.DataFrame(records)


def main() -> None:
    client = get_bq_client()
    dataset_id = os.environ["BQ_DATASET_RAW"]

    datasets = [
        ("raw_au_sg_holidays", fetch_holidays(), HOLIDAYS_SCHEMA),
        ("raw_weather_baseline", fetch_weather_baseline(), WEATHER_SCHEMA),
        ("raw_fx_rates", fetch_fx_rates(), FX_SCHEMA),
    ]
    for table_id, df, schema in datasets:
        total = load_df_to_bq(
            client=client,
            df=df,
            dataset_id=dataset_id,
            table_id=table_id,
            schema=schema,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )
        print(f"[INGEST-API] {table_id}: loaded {total:,} rows (WRITE_TRUNCATE).")


if __name__ == "__main__":
    main()
