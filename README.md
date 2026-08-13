# Customer & Transactions ETL Pipeline (Databricks)

An end-to-end data engineering project built on Databricks using PySpark, Delta Live Tables (DLT), and Unity Catalog. The pipeline ingests raw customer and transaction data from Amazon S3, cleans and validates it, and produces analytics-ready gold tables that power an interactive dashboard.

## Overview

The project follows a **bronze → silver → gold** (medallion) architecture and is split into two pipelines:

1. **Customer pipeline** — plain PySpark notebooks that clean signup data and generate signup insights.
2. **Transactions pipeline** — a Delta Live Tables (DLT) pipeline that ingests, validates, and aggregates transaction data using declarative data quality expectations.

## Architecture

```
S3 (raw CSVs)
   │
   ▼
Bronze  ── raw data ingested as-is
   │
   ▼
Silver  ── cleaned, deduplicated, validated
   │
   ▼
Gold    ── aggregated, analytics-ready tables
   │
   ▼
Dashboard (Databricks SQL)
```

## Customer Pipeline

**Files:** `customer_pipeline/BronzeToSilver.ipynb`, `customer_pipeline/SilverToGold.ipynb`

- **Bronze → Silver** (`BronzeToSilver.ipynb`): Reads raw signup data (user ID, email, signup date, country, referral source) from S3. Applies explicit, counted data quality checks — invalid/missing email, missing user ID, duplicate emails, and unparseable signup dates — before dropping bad records and writing the cleaned table. Each check is printed with its row count as an auditable data quality report (e.g. "Duplicate emails: 1", "Rows dropped due to failed quality checks: 1").
- **Silver → Gold** (`SilverToGold.ipynb`): Aggregates the cleaned signup data into:
  - Signups by day of week
  - Signups by referral source (with distinct country reach)
  - A combined day-of-week × referral-source breakdown

## Transactions Pipeline

**File:** `transactions_pipeline/my_transformation.py`

Built as a Delta Live Tables (DLT) pipeline using declarative `@dp.table` and `@dp.materialized_view` definitions:

- **Bronze** (`bronze_transactions`): Ingests raw transaction records (transaction ID, date, customer, product, quantity, pricing, store location, payment method).
- **Silver** (`silver_transactions_clean`): Cleans and standardizes the data — trims whitespace, normalizes casing on product/category/store/payment fields — while enforcing data quality expectations declaratively:
  - `valid_transaction_id`: transaction_id must not be null
  - `valid_quantity`: quantity must be greater than 0
  - `valid_amounts`: unit price and total amount must be greater than 0
  - `valid_transaction_date`: transaction date must not be null
  - `amount_consistency`: total_amount must equal quantity × unit_price
- **Gold** (`gold_daily_transactions_summary`): A materialized view aggregating daily metrics — total transactions, total revenue, average transaction value, items sold, category-level breakdowns (Electronics, Apparel, Food, Office Supplies), unique store locations, unique customers, and payment method usage.

## Dashboard

An interactive Databricks SQL dashboard built on top of the gold tables, showing:
- Daily revenue trend
- Daily transaction volume
- Total transactions summary
- A detailed daily breakdown table

![Dashboard screenshot](dashboard/dashboard_screenshot.png)

## Tools & Technologies

- **Databricks** (Serverless SQL Warehouse, Unity Catalog)
- **PySpark** (DataFrame API, `pyspark.sql.functions`)
- **Delta Live Tables** (declarative pipelines, data quality expectations)
- **Delta Lake** (managed tables, schema evolution)
- **Databricks SQL / Dashboards** (visualization)
- **AWS S3** (raw data source, external location + storage credential via Unity Catalog)

## Data Quality Approach

Both pipelines enforce data quality, using two different but equivalent techniques appropriate to how each was built:

- The **customer pipeline** (plain PySpark) performs explicit checks before cleaning, counts how many rows fail each rule, and reports the results as printed output — useful for ad hoc auditing.
- The **transactions pipeline** (DLT) uses declarative `@dp.expect_or_drop` and `@dp.expect` constraints, which Databricks tracks and reports automatically in the pipeline's run history and event log.

## Notes

- Raw data used in this project is synthetic/sample data intended for demonstration purposes.
- Table and schema names reflect an active learning project and may not follow a single fixed naming convention throughout.
