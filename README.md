# XKCD Data Pipeline

An end-to-end data pipeline that pulls every XKCD comic from the public API, loads it into BigQuery, and transforms it into a dimensional model using dbt. The whole thing runs on Airflow and only triggers when a new comic has actually been published.

---

## How it works

1. An Airflow DAG runs on Monday, Wednesday, and Friday to match XKCD's publish schedule
2. Before doing anything, it checks whether a new comic exists. If not, the rest of the DAG is skipped
3. If there is a new comic, the ingestion script fetches everything since the last load and upserts it into BigQuery
4. dbt then runs to rebuild the staging and mart models
5. dbt tests run last to validate the data

```
XKCD API
    |
    v
ingestion/fetch.py          incremental load into BigQuery
    |
    v
xkcd_raw.raw_comics         raw table in BigQuery
    |
    v
stg_comics                  view: clean types, rename columns, derive fields
    |
    +---> dim_date           one row per publish date
    |
    +---> dim_comic          one row per comic with surrogate key
               |
               v
        fct_comic_metrics    incremental fact table with metrics per comic
```

---

## Project structure

```
xkcd-pipeline/
├── ingestion/
│   ├── api.py          XKCD API client with retry logic
│   ├── loader.py       BigQuery helpers: table setup and upserts
│   ├── fetch.py        incremental run, picks up from last loaded comic
│   └── backfill.py     full load from comic #1, safe to re-run
├── dags/
│   └── xkcd_dag.py     Airflow DAG wiring everything together
├── xkcd_dbt/
│   ├── models/
│   │   ├── staging/    source declaration, stg_comics view
│   │   └── marts/      dim_date, dim_comic, fct_comic_metrics
│   ├── dbt_project.yml
│   └── packages.yml
├── requirements.txt
└── .env                not committed, see setup below
```

---

## Tech stack

| Layer | Tool |
|---|---|
| Ingestion | Python, requests |
| Warehouse | Google BigQuery |
| Transformation | dbt Core + dbt-bigquery |
| Orchestration | Apache Airflow |
| Utilities | dbt_utils 1.3.0 (surrogate keys) |

---

## Setup

### Prerequisites

- Python 3.9+
- A GCP project with BigQuery enabled
- A service account with BigQuery Data Editor and Job User roles
- Apache Airflow installed
- dbt Core and dbt-bigquery installed

### Install dependencies

```bash
pip install -r requirements.txt
pip install dbt-bigquery
```

### Environment variables

Create a `.env` file in the project root:

```
GOOGLE_APPLICATION_CREDENTIALS=xkcd-gcp-key.json
PROJECT_ID=your-gcp-project-id
DATASET=xkcd_raw
TABLE=raw_comics
```

Put your service account key file in the project root and name it `xkcd-gcp-key.json`. It is already in `.gitignore`.

### BigQuery datasets

Create two datasets in your GCP project:

- `xkcd_raw` — landing zone for raw comic data
- `xkcd_dwh` — dbt transformation output

### dbt profile

Create `~/.dbt/profiles.yml`:

```yaml
xkcd_dbt:
  target: dev
  outputs:
    dev:
      type: bigquery
      method: service-account
      project: your-gcp-project-id
      dataset: xkcd_dwh
      keyfile: /path/to/xkcd-gcp-key.json
      threads: 4
      timeout_seconds: 300
      location: US
```

### Airflow variable

Set the project root path in Airflow so the DAG knows where to find the scripts:

```bash
airflow variables set project_root /path/to/xkcd-pipeline
```

---

## Running the ingestion

**Incremental run** (normal use, picks up from where the last run left off):

```bash
cd ingestion
python fetch.py
```

**Full backfill** (first time setup or if you need to reload everything):

```bash
cd ingestion
python backfill.py
```

The backfill logs progress every 100 comics and reports a final count of inserted, skipped, and failed records. Comic #404 is skipped on every run as it is a known missing comic.

---

## Running dbt

```bash
cd xkcd_dbt
dbt deps          # install packages
dbt run           # build all models
dbt test          # run all tests
dbt build         # run + test in one command
```

---

## Orchestration

The Airflow DAG at `dags/xkcd_dag.py` runs hourly on Mon/Wed/Fri. The first task uses a `ShortCircuitOperator` to compare the latest comic on XKCD against what is in BigQuery. If nothing is new, all downstream tasks are skipped. If there is a new comic, the pipeline runs in order: ingest, dbt run, dbt test.

The DAG retries failed tasks up to 3 times with a 5-minute delay.

---

## Data models

### `stg_comics` (view)

Reads from `xkcd_raw.raw_comics`. Key transformations:
- Combines the three raw date strings (`year`, `month`, `day`) into a proper `DATE` field
- Renames fields to cleaner names (`num` to `comic_num`, `alt` to `alt_text`, `img` to `img_url`)
- Derives `has_transcript` (boolean) and letter/character count fields from the title

### `dim_date` (table)

One row per distinct comic publish date with year, quarter, month, week, day-of-week, and day name fields. The `is_xkcd_publish_day` flag is true for Monday, Wednesday, and Friday.

### `dim_comic` (table)

One row per comic. The surrogate key `comic_key` is an MD5 hash of `comic_num` generated via `dbt_utils.generate_surrogate_key`. Carries all comic attributes from staging plus a foreign key to `dim_date`.

### `fct_comic_metrics` (incremental table)

One row per comic. Appends only new comics on each run. Contains:
- `cost_eur`: title letter count multiplied by a fixed rate of 5 EUR per letter
- `views`: randomly generated integer 0-10,000 (placeholder)
- `customer_review_score`: randomly generated float 1.0-10.0 (placeholder)

Because the model is incremental, these values are fixed at insert time and do not change on re-runs.

---

## Tests

Tests are defined in `__sources.yml`, `stg_comics.yml`, and `marts.yml` and cover:

- `unique` and `not_null` on all key columns at the source, staging, and mart layers
- Foreign key relationships between `dim_comic`, `dim_date`, and `fct_comic_metrics`

```bash
dbt test
```

---

## Known limitations

- `views` and `customer_review_score` are randomly generated placeholders. Real engagement data is not available from the XKCD API.
- `dim_comic` is a point-in-time snapshot. If XKCD edits a comic, changes are not versioned.
- Comic #404 does not exist on XKCD and is excluded from every run.
- The dbt profile and Airflow variable must be configured manually per environment.
