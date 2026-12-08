# Retail Clickstream Lakehouse

![CI](https://github.com/riya1408/retail-lakehouse/actions/workflows/ci.yml/badge.svg)

A medallion lakehouse on **Databricks (PySpark + Delta Lake)** built on **110 million real e-commerce events**,
with an **SCD Type 2 price history** loaded incrementally via **Delta MERGE**, a **dbt** gold layer, an **Airflow**
DAG that loads one month per run, **data-quality gates**, and **CI on every push**. It answers one business question:

> **Did price changes change what customers bought?**

**Short answer:** yes, strongly. Measured against a control group of unchanged products, a 10%+ price drop lifted
daily purchases **1.43x** in October and about **2x** on Black Friday. A metric that looked at conversion alone
suggested the opposite, which is part of the story below.

![Dashboard](docs/dashboard.png)

---

## Architecture

```mermaid
flowchart LR
    A["Kaggle CSVs<br/>Oct + Nov 2019<br/>(5.7 GB + 9 GB)"] -->|"to_bronze.py<br/>DuckDB, row-count gate"| B["Bronze<br/>Parquet by day<br/>(Unity Catalog volume)"]
    B -->|"clean_events(): 5 rules<br/>replaceWhere per month<br/>completeness gate"| C["Silver<br/>silver_events<br/>Delta, liquid clustered"]
    C -->|"daily price, 1% threshold<br/>MERGE (staged updates)"| D["SCD2<br/>dim_product_price"]
    C -->|"dbt models + tests"| E["Gold<br/>daily metrics, purchases,<br/>category growth, price effect"]
    D -->|"point-in-time join"| E
    F["Airflow DAG<br/>one run = one month"] -.->|orchestrates| B
    F -.-> C
    F -.-> D
    F -.-> E
```

| Layer | Table / location | What it holds |
|---|---|---|
| **Bronze** | `/Volumes/workspace/retail/landing/bronze/events/event_date=...` | Raw events exactly as received, as Parquet partitioned by day, plus `_source_file` and `_ingested_at` |
| **Silver** | `workspace.retail.silver_events` | Deduplicated, typed and cleaned events (Delta, liquid clustering on `event_date`) |
| **SCD2** | `workspace.retail.dim_product_price` | One row per product price version: `valid_from`, `valid_to`, `is_current`, surrogate `price_key` |
| **Gold (dbt)** | `workspace.retail_dbt.gold_daily_metrics`, `fct_purchases`, `gold_category_monthly` | Daily traffic and conversion, purchases with the price valid that day, Oct vs Nov per category |
| **Gold (notebooks)** | `gold_price_changes`, `gold_product_daily`, `gold_price_effect_did` | The difference-in-differences price-effect analysis |

---

## Key results

### Pipeline

| Step | Result |
|---|---|
| Bronze (October) | 42,448,764 rows, CSV **5.7 GB to 925 MB** (6x smaller) in 88 s; row-count gate in = out |
| Silver (both months) | **109.8M** rows after removing **130,739** exact duplicates (30,220 Oct + 100,519 Nov); 0 null timestamps |
| Silver file layout | `OPTIMIZE` with liquid clustering: 49 small files to 28 |
| SCD2 (October build) | 2.28M product-days to **251,549 versions** for 165,647 products (1% change threshold) |
| SCD2 (November MERGE) | **51,087 versions closed, 168,330 inserted** (39,768 new products) in one MERGE, about 9 s |
| SCD2 checks | 1 current row per product, unique keys, no gaps or overlaps: **0 violations** |
| Point-in-time join | **All 1,659,703 purchases** (Oct + Nov) match exactly one price version (no fan-out, no gaps) |
| Idempotency | Rerunning the November load leaves silver at exactly 67,401,460 rows; October untouched |
| Two implementations agree | The SCD2 MERGE written in PySpark (notebook) and in SQL (Airflow) produce the same 51,087 / 168,330 |
| dbt | 3 gold models, **14 data tests**: 12 must pass, 2 plausibility tests warn on the Nov 15-17 incident |
| CI | pytest, `dbt parse` and an Airflow DAG import check run on every push (GitHub Actions) |

### Analysis

**Price changes vs purchases (October, difference-in-differences).** For 16,034 price changes with enough
traffic, purchases per day in the 7 days before vs after the change, compared with unchanged products in the
same category over the same days:

| Price change | Product's purchases/day | Unchanged neighbours | Lift |
|---|---|---|---|
| Drop 10%+ | +42.1% | -0.3% | **1.43** |
| Drop 1-10% | +6.8% | -0.8% | 1.08 |
| Rise 1-10% | -8.2% | +1.4% | 0.91 |
| Rise 10%+ | -26.0% | +1.3% | **0.73** |

**Black Friday (Nov 29) vs the clean week before.** Only 8% of products were discounted:

| Group | Lift (Black Friday / normal day) |
|---|---|
| Dropped 10%+ | **2.40** |
| Dropped 1-10% | 1.50 |
| Unchanged (control) | 1.18 |
| Rose | 1.11 |

Discounted products were 14% of the products selling that week but drove about **65% of Black Friday's extra
purchases**. In total volume, though, Black Friday was only a small bump (see the dashboard): its effect was on
*which* products sold, not on overall traffic.

---

## Findings worth knowing

- **The first metric gave the wrong answer.** Measured by conversion (purchases / views), discounts seemed not to
  work: conversion fell after price drops. Discounts attract far more viewers than buyers, so the ratio falls even
  while purchases rise 42%. Switching to purchases per day with a control group reversed the conclusion.
- **44% of discounts reverse**, mostly within about a week. Many products flip between two prices (one product
  changed price 11 times in November), so "sale on, sale off" is a large part of the pricing behaviour.
- **Testing a hypothesis, and dropping it.** I suspected the biggest drops (up to 97%) were glitches. They turned
  out to be rare (27 of 21,810), unique and persistent rather than quick reversals, so they were kept as real data.
- **A tracking outage that passed every structural check.** Nov 15 has **5.7M views and 0 purchases**, and the
  next days show about **7x normal purchases**. Row counts, deduplication, schema and SCD2 checks all passed: the
  data was *correct* but not *plausible*. Two plausibility tests now flag it (below). The data alone cannot tell
  whether Nov 16-17 was a real sale or Nov 15's purchases logged late; checking event time against arrival time
  would settle it. The Black Friday baseline avoids Nov 14-17.
- **Profiling drove the cleaning rules:** 31.8% of events have no category and 14.4% no brand. Those rows are kept
  as `"unknown"` rather than dropped; dropping them would have removed 26% of all purchases.

---

## Data quality

| Check | Where | On failure |
|---|---|---|
| Row count in = out, raw to bronze | `to_bronze.py` | Fails the load |
| Rows exist, no null timestamps, **every day of the month present** | Airflow silver task | Fails the run |
| SCD2 rules: one current row per product, no gaps or overlaps | dbt tests (and `scd2_violations()`) | Fails |
| Every purchase finds a price version (point-in-time join) | dbt `relationships` test | Fails |
| **Plausibility:** a day with 100K+ views must have purchases | dbt test, `severity: warn` | Warns (flagged Nov 15) |
| **Anomaly ceiling:** daily views above 3x the median day | dbt test, `severity: warn` | Warns (flagged Nov 15-17 at 3.9-4.1x) |

- The anomaly test compares against the **median** day, not the average, because the spikes it looks for would
  pull an average up and hide themselves.
- The plausibility tests only **warn**: an odd day can be a real event or bad data, so a person decides; they
  should not block a load.
- **One source of truth for the rules.** The notebooks import `clean_events()`, `daily_prices()`,
  `build_price_scd2()` and `scd2_violations()` from the tested `transforms.py` instead of repeating the logic.
  Before switching, a two-way `exceptAll` on a full day (1,540,670 rows) found **0 differences**.

---

## Engineering decisions

- **Bronze changes nothing, only adds** (`event_date`, `_source_file`, `_ingested_at`), so silver can always be
  rebuilt without re-ingesting.
- **Idempotent loads everywhere:** `to_bronze.py` replaces a month's day-folders; silver uses Delta
  `replaceWhere` on the month's date range; the SCD2 MERGE is guarded so a rerun skips instead of duplicating.
- **SCD2 via the staged-updates MERGE pattern:** each incoming row can trigger only one action, so a changed product
  enters twice: once with its real key (matches the current row and closes it) and once with a NULL key (cannot
  match, so the new version is inserted). Unchanged products are not sent at all.
- **Liquid clustering instead of date partitioning** for silver: about 110M rows is too small to justify folder
  partitions, while clustering still lets date filters skip data.
- **Airflow owns one month per run:** the run's logical date decides the month, `max_active_runs=1` keeps SCD2
  in date order, and backfills reprocess months safely because every task is idempotent.
- **Rules in a tested module:** cleaning and SCD2 logic live in `src/retail_lakehouse/transforms.py` with
  14 pytest unit tests. Breaking the code on purpose (swapping `lag` for `lead`) still passed the first 13 tests,
  which exposed a gap; test 14 now catches it.
- **Portable tests:** test DataFrames are built through Arrow, so no PySpark Python workers are needed (they crashed
  on a Windows laptop), and timestamps are formatted inside Spark so results don't depend on the machine's timezone.
- **CI without secrets:** GitHub Actions runs pytest on local Spark, `dbt parse` with dummy credentials, and an
  Airflow `DagBag` import check on a throwaway SQLite database. Nothing in CI touches the warehouse.

---

## How to run

**Local: bronze and tests** (Python 3.12, Java 17)
```bash
python -m venv .venv
.venv/Scripts/python -m pip install -r requirements-dev.txt     # Windows; use .venv/bin/python on Linux/macOS
.venv/Scripts/python to_bronze.py data/raw/2019-Oct.csv         # writes data/bronze/events/event_date=.../
.venv/Scripts/python -m pytest -q                               # 14 tests
```

**Databricks (Free Edition works)**
1. Create the schema and volume: `CREATE SCHEMA workspace.retail; CREATE VOLUME workspace.retail.landing;`
2. Add this repo as a **Git folder** (Workspace > Create > Git folder), so the notebooks can import `src/`.
3. Upload bronze with the Databricks CLI:
   `databricks fs cp -r data/bronze/events dbfs:/Volumes/workspace/retail/landing/bronze/events`
4. Run the notebooks in order:

| Notebook | Does |
|---|---|
| `01_profile_bronze` | Profiling: event mix, nulls, duplicates, price changes |
| `02_silver_events` | Silver build with `clean_events()`, liquid clustering, checks |
| `03_dim_product_price` | SCD2 price dimension for October (`daily_prices()`, `build_price_scd2()`), invariants, point-in-time join |
| `04_gold_price_effect` | First (conversion-based) analysis |
| `05_price_outliers` | Glitch-or-real investigation of the biggest drops |
| `06_gold_did` | Difference-in-differences with a control group |
| `07_silver_incremental` | November into silver with `replaceWhere`, idempotency test |
| `08_scd2_merge_november` | November SCD2 MERGE (staged updates), checks |
| `09_black_friday` | Daily trend, Black Friday discount lift, tracking outage |

**dbt** (gold layer and tests)
```bash
cd dbt
dbt build            # 3 models + 14 data tests on the SQL warehouse
dbt docs generate    # lineage graph: docs/dbt_lineage.png
```

**Airflow** (Docker, Airflow 3.1)
```bash
docker run -d --name airflow -p 8080:8080 \
  -v "$PWD/airflow/dags:/opt/airflow/dags" -v "$PWD:/opt/project" \
  -e _PIP_ADDITIONAL_REQUIREMENTS="duckdb databricks-sdk databricks-sql-connector" \
  -e DATABRICKS_HOST=... -e DATABRICKS_HTTP_PATH=... -e DATABRICKS_TOKEN=... \
  apache/airflow:3.1.8 standalone
airflow backfill create --dag-id retail_monthly_load --from-date 2019-10-01 --to-date 2019-11-30 --max-active-runs 1
```
The token is passed as an environment variable when the container starts; it is never stored in the repo.

---

## Repository structure

```
retail-lakehouse/
├── to_bronze.py                     # raw CSV -> day-partitioned Parquet, row-count gate
├── src/retail_lakehouse/
│   └── transforms.py                # cleaning rules, daily prices, SCD2 build, SCD2 invariant checks
├── tests/
│   ├── conftest.py                  # local Spark session (UTC, Arrow)
│   └── test_transforms.py           # 14 unit tests
├── notebooks/                       # Databricks notebooks 01-09 (source format, no outputs)
├── dbt/                             # gold models, schema tests, custom tests (SCD2, plausibility, anomaly)
├── airflow/
│   ├── dags/retail_monthly.py       # bronze -> upload -> silver -> SCD2 MERGE -> dbt build
│   ├── dags/scd2_sql.py             # the SCD2 MERGE in SQL
│   └── tests/check_dag_imports.py   # CI: DAG imports and has all 6 tasks
├── .github/workflows/ci.yml         # pytest, dbt parse, Airflow import check
├── docs/                            # dashboard and dbt lineage images
├── requirements-dev.txt
└── pytest.ini
```

---

## Roadmap

- [x] Gold layer as **dbt** models with dbt tests (unique, not null, relationships, SCD2 rules)
- [x] **Airflow** DAG: bronze, upload, silver, SCD2 MERGE, dbt, with monthly backfills
- [x] **GitHub Actions CI** running pytest, dbt parse and a DAG import check on every push
- [x] **Data-quality gates**: completeness, plausibility and an anomaly ceiling that flag the Nov 15-17 incident
- [x] Notebooks import the tested `transforms.py` instead of repeating the rules
- [ ] Move the incremental SCD2 logic (notebook 08) into `transforms.py` with its own unit tests
- [ ] Check event time against arrival time to tell a real Nov 16-17 sale from late-logged events

---

## Data

"eCommerce behavior data from multi category store" (Kaggle), collected by the Open CDP project.
© original authors, used here for non-commercial learning. **Raw data is not included in this repository**;
only code and aggregated results are published.
