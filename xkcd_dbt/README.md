# xkcd dbt Project

dbt transformation layer that sits on top of raw XKCD comic data in BigQuery and produces a dimensional model ready for analysis.

---

## What it does

The XKCD API returns flat JSON with the publish date split across three string fields and no derived metrics. This project cleans that up — builds a proper date type, generates surrogate keys, and produces a fact table with cost and engagement metrics per comic.

---

## Data flow

```
xkcd_raw.raw_comics  (written by ingestion layer)
        │
        ▼
  stg_comics          view — clean, rename, derive publish_date
        │
        ├──▶  dim_date            table — one row per publish date
        │
        ├──▶  dim_comic           table — one row per comic with surrogate key
                │
                ▼
        fct_comic_metrics         incremental — metrics per comic
```

---

## Models

### `stg_comics` (view)

Reads directly from `xkcd_raw.raw_comics`. Key changes from raw:

- `num` → `comic_num`, `alt` → `alt_text`, `img` → `img_url`
- Combines `year`, `month`, `day` strings into a proper `DATE` as `publish_date`
- `has_transcript` — boolean, true when transcript is non-empty
- `title_letter_count` — letters only via `REGEXP_REPLACE`, excludes punctuation
- `title_total_char_count` — raw character count including spaces and punctuation

---

### `dim_date` (table)

One row per distinct comic publish date. Includes year, quarter, month, week, day-of-week, and human-readable labels. The `is_xkcd_publish_day` flag is `TRUE` for Monday, Wednesday, and Friday — XKCD's standard schedule — which makes it easy to filter off-schedule comics downstream.

---

### `dim_comic` (table)

One row per comic. Surrogate key (`comic_key`) is an MD5 hash of `comic_num` generated via `dbt_utils.generate_surrogate_key`. Carries the full set of comic attributes from staging plus a `date_id` foreign key to `dim_date`.

---

### `fct_comic_metrics` (incremental)

One row per comic. Appends only new comics on each run (`unique_key = 'comic_key'`).

| Column | Notes |
|---|---|
| `cost_eur` | `title_letter_count * 5` — fixed rate of 5 EUR per letter |
| `views` | Random integer 0–10,000 — placeholder, fixed at insert time |
| `customer_review_score` | Random float 1.0–10.0 — placeholder, fixed at insert time |

Because the model is incremental, `views` and `customer_review_score` do not change on re-runs once a comic is inserted.

---

## Materialisation

| Model | Type | Why |
|---|---|---|
| `stg_comics` | View | Always reflects latest raw data, no storage cost |
| `dim_date`, `dim_comic` | Table | Stable, queried often |
| `fct_comic_metrics` | Incremental | Grows as new comics arrive; avoids full rebuilds |

---

## Tests

Tests are defined in `__sources.yml`, `stg_comics.yml`, and `marts.yml`.

- Source `raw_comics` — `unique` + `not_null` on `num`, `title`, date fields, `ingested_at`
- `stg_comics` — `unique` + `not_null` on `comic_num`, `title`, `publish_date`, `title_letter_count`
- `dim_date` — `unique` + `not_null` on key columns
- `dim_comic` — `unique` + `not_null` + FK relationship to `dim_date`
- `fct_comic_metrics` — `unique` + `not_null` + FK to both `dim_comic` and `dim_date`

---

## Setup

**Requirements:** Python 3.9+, a GCP project with BigQuery, a service account with BigQuery Data Editor and Job User roles.

```bash
pip install dbt-bigquery
cd xkcd_dbt
dbt deps
```

Create `~/.dbt/profiles.yml`:

```yaml
xkcd_dbt:
  target: dev
  outputs:
    dev:
      type: bigquery
      method: service-account
      project: xkcd-pipeline
      dataset: xkcd_dbt_dev
      keyfile: /path/to/xkcd-gcp-key.json
      threads: 4
      timeout_seconds: 300
      location: US
```

---

## Running

```bash
dbt build          # run all models then test
dbt run            # models only
dbt test           # tests only
dbt run --select staging
dbt run --select marts
dbt compile        # preview SQL without executing
```

---

## Orchestration

An Airflow DAG at `dags/xkcd_dag.py` orchestrates the full pipeline on a 
Monday/Wednesday/Friday schedule, mirroring XKCD's publish cadence. 
The DAG runs ingestion first, then `dbt run`, then `dbt test` — 
ensuring data quality gates are enforced on every run.

---

## Known limitations

- `views` and `customer_review_score` are randomly generated — they stand in for real engagement data that isn't available from the XKCD API.
- `dim_comic` is not versioned. If XKCD edits a comic, the dimension won't track the change.
- Comic #404 is excluded by the ingestion layer and will never appear in any mart.
