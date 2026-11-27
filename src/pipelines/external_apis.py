import os
from datetime import date, timedelta

import dlt
import httpx
from tenacity import retry, stop_after_attempt, wait_exponential

from src.pipelines.bq_auth import configure_dlt_bigquery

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


@retry(stop=stop_after_attempt(3), wait=wait_exponential(min=2, max=10))
def fetch_json(url: str, params: dict | None = None):
    with httpx.Client(timeout=30.0) as client:
        resp = client.get(url, params=params)
        resp.raise_for_status()
        return resp.json()


@dlt.resource(name="raw_au_sg_holidays", write_disposition="replace")
def fetch_holidays():
    current_year = date.today().year
    for year in (current_year, current_year + 1):
        for country in ("AU", "SG"):
            rows = fetch_json(
                f"https://date.nager.at/api/v3/PublicHolidays/{year}/{country}"
            )
            for item in rows:
                counties = item.get("counties") or []
                yield {
                    "holiday_date": item["date"],
                    "country_code": country,
                    "holiday_name": item["name"],
                    "is_global": bool(item.get("global", False)),
                    "counties_csv": ",".join(counties),
                }


@dlt.resource(name="raw_weather_baseline", write_disposition="replace")
def fetch_weather_baseline():
    # Ambil 365 hari historis penuh (H-370 s/d H-5) sebagai Seasonal Weather Baseline
    end_dt = date.today() - timedelta(days=5)
    start_dt = end_dt - timedelta(days=364)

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
            yield {
                "city": cfg["city"],
                "observed_date": obs_date,
                "temp_max_c": temp_max[i] if i < len(temp_max) else None,
                "temp_min_c": temp_min[i] if i < len(temp_min) else None,
                "precipitation_mm": precip[i] if i < len(precip) else None,
                "weather_code": wcode[i] if i < len(wcode) else None,
            }


@dlt.resource(name="raw_fx_rates", write_disposition="replace")
def fetch_fx_rates():
    payload = fetch_json(
        "https://api.frankfurter.app/latest",
        params={"from": "USD", "to": "AUD,SGD"},
    )
    rate_date = payload.get("date", date.today().isoformat())
    rates = payload.get("rates", {})

    for currency, usd_to_local in rates.items():
        yield {
            "currency_code": currency,
            "local_to_usd_rate": round(1.0 / float(usd_to_local), 6),
            "usd_to_local_rate": float(usd_to_local),
            "rate_date": rate_date,
        }

    yield {
        "currency_code": "USD",
        "local_to_usd_rate": 1.0,
        "usd_to_local_rate": 1.0,
        "rate_date": rate_date,
    }


def main() -> None:
    configure_dlt_bigquery()
    pipeline = dlt.pipeline(
        pipeline_name="proptech_external_apis",
        destination="bigquery",
        dataset_name=os.environ["BQ_DATASET_RAW"],
    )
    load_info = pipeline.run(
        [
            fetch_holidays(),
            fetch_weather_baseline(),
            fetch_fx_rates(),
        ]
    )
    print(load_info)


if __name__ == "__main__":
    main()