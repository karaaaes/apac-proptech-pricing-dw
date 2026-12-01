# APAC PropTech Dynamic Pricing Data Warehouse

[![PropTech DW CI](https://github.com/karaaaes/apac-proptech-pricing-dw/actions/workflows/ci.yml/badge.svg)](https://github.com/karaaaes/apac-proptech-pricing-dw/actions/workflows/ci.yml)
![BigQuery](https://img.shields.io/badge/Google_BigQuery-Sandbox_$0-4285F4?logo=googlebigquery&logoColor=white)
![dbt](https://img.shields.io/badge/dbt--bigquery-1.9.1-FF694B?logo=dbt&logoColor=white)
![Docker](https://img.shields.io/badge/Docker_Compose-Multi--Stage-2496ED?logo=docker&logoColor=white)
![SQLFluff](https://img.shields.io/badge/SQLFluff-3.3.1_BigQuery-2E7D32)
![Looker Studio](https://img.shields.io/badge/Looker_Studio-Live_Dashboard-4285F4?logo=looker&logoColor=white)

An end-to-end **Modern Data Warehouse (ELT)** platform analyzing short-term rental pricing, occupancy, and **RevPAR (Revenue Per Available Room)** across three major APAC markets — **Sydney, Melbourne, and Singapore** — engineered to run at **$0 cloud cost** on **Google BigQuery Sandbox** with Dockerized pipelines, **SCD Type 2** price-history tracking, automated SQL quality checks (GitHub Actions + SQLFluff), and a live Looker Studio executive dashboard.

---

## Live Interactive Dashboard

> **[Open Live Dashboard in Looker Studio](https://lookerstudio.google.com/reporting/9930e7ec-68d7-40db-9f24-ea400a146549)** *(Filterable by Date Range, City, and Room Type)*

### Page 1 — Executive Pricing & RevPAR Overview
![Executive Pricing & RevPAR Overview](docs/images/dashboard_overview.png)

### Page 2 — SCD Type 2 Property Price Revision Audit Log
![SCD Type 2 Price Revision Audit Log](docs/images/dashboard_scd2_audit.png)

---

## Key Business Insights

From **39,453 active properties** and **2.98M property-night records** across a 90-day forward booking window (`Sep 17 – Dec 23, 2026`):

| KPI | Regional Value (APAC) |
| :--- | :---: |
| **Active Properties** | `39,453` |
| **Avg Nightly Price (USD)** | `$283.08` |
| **Regional Occupancy Rate** | `35.08%` |
| **Regional RevPAR (USD)** | `$105.17` |

- **Top Performing Suburbs (RevPAR):** **Mosman (`$296.28/night`)**, **Woollahra (`$269.37`)**, and **Pittwater (`$227.84`)** lead APAC in revenue per available room-night, with Singapore's **Marina South (`$205.77`)** ranking in the regional top 6.
- **Consistent Weekend Demand Lift:** Weekend RevPAR outperforms weekdays across **all three cities** — Sydney (`$151.18` vs `$136.20`, **+11.0%**), Melbourne (`$91.18` vs `$80.70`, **+13.0%**), and Singapore (`$36.17` vs `$30.25`, **+19.6%**).
- **Divergent Public Holiday Dynamics:** **Sydney** sees a strong public holiday RevPAR surge (`$169.16` vs `$140.21`, **+20.6%**), whereas **Melbourne** (`$75.57` vs `$83.88`) and **Singapore** (`$18.36` vs `$32.13`) dip on public holidays.
- **Seasonal Weather Sensitivity:** Rainy-season days (`≥ 5.0 mm` historical baseline rainfall) reduce RevPAR in tropical **Singapore** (`$29.92` vs `$34.27`, **-12.7%**), while Sydney and Melbourne remain resilient.

---

## System Architecture

```mermaid
flowchart LR
    subgraph Sources["Data Sources"]
        CSV["Inside Airbnb CSVs<br/>(Sydney, Melbourne, Singapore)"]
        API1["Nager.Date API<br/>(AU & SG Public Holidays)"]
        API2["Open-Meteo Archive API<br/>(365-Day Weather Baseline)"]
        API3["Frankfurter API<br/>(AUD/SGD to USD FX Rates)"]
    end

    subgraph OLTP["Dockerized OLTP & Extractor"]
        PG["PostgreSQL 16<br/>public.listings & public.calendar<br/>(+ updated_at Trigger)"]
        EXT["Python Extractor Container<br/>Incremental Watermark + Parquet Load"]
    end

    subgraph BQ["Google BigQuery (australia-southeast1)"]
        RAW["Bronze: raw_proptech<br/>raw_pg_listings (append CDC)<br/>raw_pg_calendar<br/>raw_au_sg_holidays<br/>raw_weather_baseline<br/>raw_fx_rates"]
        SILVER["Silver: silver_proptech<br/>stg_calendar_daily (View)<br/>snap_listings_pricing (Snapshot)"]
        GOLD["Gold: gold_proptech (Star Schema)<br/>dim_property_scd2<br/>dim_date_apac<br/>fct_daily_rental_pricing"]
    end

    subgraph Consume["BI & Engineering Quality"]
        BI["Looker Studio<br/>2-Page Executive Dashboard"]
        CI["GitHub Actions CI<br/>Docker Build + Offline SQLFluff"]
    end

    CSV -->|"make seed"| PG
    PG -->|"make ingest-pg<br/>(Watermark + Parquet)"| EXT
    API1 & API2 & API3 -->|"make ingest-api<br/>(httpx + tenacity)"| EXT
    EXT -->|"Batch Load (Zero DML)"| RAW
    RAW -->|"dbt snapshot / dbt run"| SILVER
    RAW & SILVER -->|"dbt run + dbt test"| GOLD
    GOLD --> BI
    CI -.->|"Validates Build & BigQuery SQL"| GOLD
```

---

## Key Data Engineering Highlights

1. **Incremental Watermark Extraction (CDC Append-Only):**
   - `src/pipelines/postgres_to_bq.py` queries BigQuery's `MAX(updated_at)` watermark and extracts only newly mutated rows from PostgreSQL via server-side cursors in 100k-row chunks compressed to Snappy Parquet.
   - On Day-2 price simulations (`make simulate-day2`, mutating 5% of listings with `MOD(listing_id, 20) = 0`), only **~5% of `listings`** are extracted and `WRITE_APPEND`ed, while unchanged `calendar` records are automatically skipped.
2. **Zero-DML SCD Type 2 for BigQuery Sandbox ($0 Tier):**
   - BigQuery Sandbox disables paid DML (`MERGE`) statements. Instead of breaking on Sandbox limits, `gold_proptech.dim_property_scd2` reconstructs complete SCD Type 2 history (`property_scd_sk`, `valid_from`, `valid_to`, `is_current`) deterministically using window functions (`ROW_NUMBER`, `LAG`, `LEAD`, `IS DISTINCT FROM`) over the append-only `raw_pg_listings` CDC log.
3. **Partitioned & Clustered Star Schema:**
   - `gold_proptech.fct_daily_rental_pricing` is **partitioned by `calendar_date`** and **clustered by `city, neighbourhood, room_type`**, minimizing bytes scanned by Looker Studio queries and keeping monthly usage well within BigQuery's 1 TiB free query tier.
4. **Real-World Data Quirk Handling:**
   - Newer Inside Airbnb `calendar.csv.gz` releases omit the `price` column. `src/seed_postgres.py` detects this dynamically and falls back to each listing's `base_price_local`, while the BI layer focuses Holiday/Weekend/Rainy-Season lift analysis on **Occupancy Rate** and **RevPAR (USD)** — which genuinely vary day-by-day via `is_available`.
5. **Zero-Secret Offline CI/CD Quality Gate:**
   - `.github/workflows/ci.yml` verifies clean multi-stage Docker builds (`extractor` & `dbt`) and runs **SQLFluff 3.3.1** (BigQuery dialect, 67+ rules) offline using `dbt/.sqlfluff` and a lightweight `dbt/sqlfluff_libs/dbt_utils.py` stub — zero GCP secrets exposed in CI.

---

## Medallion Data Model & Quality Tests

| Layer (BigQuery Dataset) | Model / Table | Materialization | Grain & Purpose |
| :--- | :--- | :--- | :--- |
| **Bronze** (`raw_proptech`) | `raw_pg_listings` | Table (Append CDC) | Property master + incremental Day-2 price mutation log |
| **Bronze** (`raw_proptech`) | `raw_pg_calendar` | Table (Truncate) | 90-day forward daily availability schedule across 3 cities |
| **Bronze** (`raw_proptech`) | `raw_au_sg_holidays` | Table (Truncate) | National & state-level public holidays (`AU-NSW`, `AU-VIC`, `SG`) |
| **Bronze** (`raw_proptech`) | `raw_weather_baseline` | Table (Truncate) | 365-day historical temperature & precipitation baseline |
| **Bronze** (`raw_proptech`) | `raw_fx_rates` | Table (Truncate) | Live `AUD` & `SGD` → `USD` currency conversion rates |
| **Silver** (`silver_proptech`) | `stg_calendar_daily` | View | Standardized types, renamed fields, derived `is_booked` flag |
| **Silver** (`silver_proptech`) | `snap_listings_pricing` | Snapshot Table | dbt `check` strategy snapshot on price, min nights, superhost |
| **Gold** (`gold_proptech`) | `dim_property_scd2` | Table | SCD Type 2 property dimension with `property_scd_sk` & `is_current` |
| **Gold** (`gold_proptech`) | `dim_date_apac` | Table | `1 City × 1 Date` enriched with weekend, holiday & rainy flags |
| **Gold** (`gold_proptech`) | `fct_daily_rental_pricing` | Partitioned Table | `1 Listing × 1 Date` with USD pricing & estimated revenue |

**Automated dbt Tests (`make dbt-test`):**
- `not_null` & `unique` on `dim_property_scd2.property_scd_sk` and `fct_daily_rental_pricing.calendar_pk`
- `accepted_values` on `city` (`Sydney`, `Melbourne`, `Singapore`)
- `relationships` referential integrity from `fct_daily_rental_pricing.property_scd_sk` → `dim_property_scd2.property_scd_sk`
- `dbt_utils.expression_is_true` verifying `effective_price_usd > 0`

### Verified Day-2 Incremental Run & SCD Type 2 Proof

#### Day-2 Incremental Ingestion Log (Only 2,472 Changed Listings Appended; 4.45M Calendar Rows Skipped)
![Day-2 Incremental Terminal Log](docs/images/day2_incremental_terminal.png)

#### BigQuery Studio Verification (`gold_proptech.dim_property_scd2` in `australia-southeast1`)
![BigQuery Studio SCD Type 2 Verification](docs/images/bq_scd2_query_and_results.png)

| `listing_id` | `city` | `neighbourhood` | `base_price_local` | `minimum_nights` | `valid_from` (UTC) | `valid_to` (UTC) | `is_current` |
| :--- | :--- | :--- | :---: | :---: | :--- | :--- | :---: |
| `1584760` | Sydney | Manly | `287.33` | `2` | `2026-11-30 03:36:52` | `2026-11-30 08:56:51` | `false` |
| `1584760` | Sydney | Manly | `330.43` *(+15%)* | `3` *(+1)* | `2026-11-30 08:56:51` | `NULL` | `true` |
| `6369380` | Melbourne | Yarra Ranges | `480.00` | `1` | `2026-11-30 03:36:52` | `2026-11-30 08:56:51` | `false` |
| `6369380` | Melbourne | Yarra Ranges | `552.00` *(+15%)* | `2` *(+1)* | `2026-11-30 08:56:51` | `NULL` | `true` |
| `12261620` | Singapore | Jurong West | `138.11` | `92` | `2026-11-30 03:36:52` | `2026-11-30 08:56:51` | `false` |
| `12261620` | Singapore | Jurong West | `158.83` *(+15%)* | `14` | `2026-11-30 08:56:51` | `NULL` | `true` |

---

## Tech Stack

- **Infrastructure & Containers:** Docker, Docker Compose (multi-stage non-root builds), Makefile
- **OLTP Simulation:** PostgreSQL 16 (`alpine`) with `BEFORE UPDATE` timestamp trigger
- **Ingestion & Pipelines:** Python 3.11, `psycopg2`, `pandas`, `pyarrow` (Parquet), `httpx`, `tenacity`, `google-cloud-bigquery`
- **Cloud Data Warehouse:** Google BigQuery (`australia-southeast1`, Sandbox $0 tier)
- **Transformation & Testing:** `dbt-bigquery==1.9.1`, `dbt-labs/dbt_utils==1.3.0`
- **CI & SQL Linting:** GitHub Actions, `sqlfluff==3.3.1` (BigQuery dialect + offline Jinja stubs)
- **Business Intelligence:** Google Looker Studio

---

## Project Structure

```text
apac-proptech-pricing-dw/
├── .github/workflows/ci.yml       # GitHub Actions CI (Docker build + SQLFluff lint)
├── docker/
│   ├── extractor.Dockerfile       # Multi-stage Python 3.11 extractor image
│   ├── dbt.Dockerfile             # dbt-bigquery + SQLFluff image
│   └── postgres/init/01_schema.sql# OLTP tables, indexes & updated_at trigger
├── src/
│   ├── seed_postgres.py           # Seeds Inside Airbnb CSVs (90-day forward window)
│   ├── simulate_price_changes.py  # Day-2 simulation (+15% price on 5% of listings)
│   └── pipelines/
│       ├── bq_auth.py             # BigQuery auth & Parquet batch load utilities
│       ├── postgres_to_bq.py      # Incremental watermark Postgres -> BigQuery loader
│       └── external_apis.py       # Holidays, Weather & FX APIs -> BigQuery loader
├── dbt/
│   ├── .sqlfluff                  # Offline BigQuery/Jinja SQLFluff configuration
│   ├── sqlfluff_libs/dbt_utils.py # Lightweight dbt_utils stub for offline CI linting
│   ├── dbt_project.yml            # Medallion schema & materialization config
│   ├── profiles.yml               # BigQuery service-account profile
│   ├── macros/generate_schema_name.sql
│   ├── snapshots/snap_listings_pricing.sql
│   └── models/
│       ├── staging/
│       │   ├── sources.yml
│       │   └── stg_calendar_daily.sql
│       └── marts/
│           ├── schema.yml
│           ├── dim_property_scd2.sql
│           ├── dim_date_apac.sql
│           └── fct_daily_rental_pricing.sql
├── docs/images/                   # Dashboard screenshots for documentation
├── docker-compose.yml
├── Makefile
└── requirements-extractor.txt
```

---

## Quickstart — How to Run Locally

### Prerequisites
- Docker & Docker Compose
- A Google Cloud Project with BigQuery enabled (`raw_proptech`, `silver_proptech`, `gold_proptech` datasets in `australia-southeast1`) and a Service Account JSON key placed at `credentials/gcp-key.json`
- Inside Airbnb `listings.csv.gz` & `calendar.csv.gz` placed under `data/raw/{sydney,melbourne,singapore}/`

### Execution Workflow
```bash
# 1. Configure environment variables
cp .env.example .env

# 2. Build containers & start PostgreSQL OLTP
make build
make up

# 3. Day-1: Seed OLTP, ingest Postgres + External APIs to BigQuery raw_proptech
make seed
make ingest

# 4. Run dbt transformations & data quality tests (Silver & Gold)
make dbt-deps
make dbt-snapshot
make dbt-run
make dbt-test

# 5. Day-2 Simulation: Mutate 5% of listing prices (+15%) & verify incremental SCD2
make simulate-day2
make ingest-pg
make dbt-run
make dbt-test

# 6. Run SQLFluff BigQuery linting locally (identical to GitHub Actions CI)
make lint
```

---

## CI/CD Documentation

Every push and pull request to `main` automatically runs [`.github/workflows/ci.yml`](.github/workflows/ci.yml) to verify:
1. Clean Docker builds for both `extractor` and `dbt` images.
2. Zero-violation BigQuery SQL linting across all dbt models via SQLFluff (offline, `$0` cost).

For a complete technical deep dive into the CI/CD architecture, troubleshooting, and CD roadmap, see [`Dokumentasi_CICD_APAC_PropTech_DW.pdf`](Dokumentasi_CICD_APAC_PropTech_DW.pdf).
