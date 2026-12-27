# Procurement data pipeline

[![Tests](https://github.com/Akshaya-kumarjaishankar/procurement-pipeline/actions/workflows/tests.yml/badge.svg)](https://github.com/Akshaya-kumarjaishankar/procurement-pipeline/actions/workflows/tests.yml)

A Databricks pipeline that turns raw public purchase-order data into clean tables and supplier KPIs, using PySpark and SQL.

| Part | Status |
|---|---|
| Raw table (bronze) | Done |
| Clean table with standard supplier names (silver) | Done |
| Data-quality checks | Done |
| Supplier KPIs (gold) | Done |
| One Databricks job that runs the steps in order | Done |
| Feed the [procurement agent](https://github.com/Akshaya-kumarjaishankar/procurement-agent) | Done |

## The data

[Purchasing Commodity Data](https://data.sf.gov/d/ebsh-uavg), published by the City and County of San Francisco under the [Public Domain Dedication and License](http://opendatacommons.org/licenses/pddl/1.0/). This project uses fiscal year 2026: July 1, 2025 to June 30, 2026. The file is not stored here.

## How it works

| Step | Notebook | Code | What it does |
|---|---|---|---|
| 1. Bronze | `notebooks/01_bronze.py` | `pipeline/bronze.py` | Saves the file as a table, unchanged |
| 2. Silver | `notebooks/02_silver.py` | `pipeline/silver.py` | Cleans dates, amounts and names |
| 3. Quality | `notebooks/03_quality.py` | `pipeline/quality.py` | Stops the pipeline when the data looks wrong |
| 4. Gold | `notebooks/04_gold.py` | `pipeline/gold.py` | Calculates the supplier KPIs with SQL |
| 5. Export | `notebooks/05_export.py` | `pipeline/export.py` | Saves the clean table as one Parquet file |

The job runs these steps in this order. Each step starts only when the one before it has succeeded, so bad data stops at the quality checks. The job has no schedule, because the uploaded file does not change by itself. The first four steps took about 75 seconds on December 27, 2026.

The notebooks are short. The rules are in normal Python files, so they can be tested without Databricks.

## Results

Measured in Databricks Free Edition on December 27, 2026. The first three rows match totals calculated on the city's own site.

| Check | Result |
|---|---|
| Order lines | 538,783 |
| Orders | 105,066 |
| Ordered amount | $9,156,636,525.41 |
| Supplier names before and after cleaning | 5,138 and 5,119 |
| Quality checks passed | 10 of 10 |
| Share of the ordered amount that goes to the 10 largest suppliers | 22.9% |

## Used by the procurement agent

The [procurement agent](https://github.com/Akshaya-kumarjaishankar/procurement-agent) answers questions from the clean table. The exported file is published by hand as a [release](https://github.com/Akshaya-kumarjaishankar/procurement-pipeline/releases) with a fixed version, and the agent checks its fingerprint before using it.

## Quality checks

Seven checks **stop** the pipeline, for example when the total differs from the raw data or a line has no supplier. Three only **warn**: lines without a date (0.1%), without a quantity (7.46%) and with a negative amount (0.02%). Every run is saved in the table `quality_results`.

## Supplier KPIs

For each supplier: ordered amount, share of the total, number of orders, average order, number of departments, share under contract, and first and last order date.

## Run it

1. Download the [raw data for fiscal year 2026](https://data.sf.gov/resource/ebsh-uavg.csv?fiscal_year=2026&$limit=2000000) (about 150 MB) and name the file `sf_purchase_orders_2026.csv`.
2. In Databricks, create the schema `procurement` in the catalog `workspace`, and a volume named `raw` in that schema.
3. Upload the file to the volume.
4. Clone this repository as a Git folder and create a job with the five notebooks in order, or run them one by one.

The names of the catalog, schema and tables are in `pipeline/tables.py`.

## Tests

```
pip install -r requirements-dev.txt
python -m pytest -q
```

Spark needs Java 17 or newer. The tests also run on GitHub after every push to `main`. They use small made-up examples, including data that must stop the pipeline.

## Known limits

- Amounts are what the city ordered, not what it paid.
- 40,170 lines have no quantity, so unit prices should not be calculated.
- Removing legal endings can join two related but separate companies. The original name is kept in `supplier_original`.
- Only capitals, punctuation and legal endings are standardised. Other spelling differences are not merged.
