# E-commerce DLT dbt Lakehouse

End-to-end e-commerce lakehouse pipeline built with Databricks Lakeflow Declarative Pipelines, PySpark, Delta Lake, dbt, SQL, and Power BI-ready analytics tables.

## Business Problem

Online retailers need reliable sales, customer, product, and delivery metrics from raw transactional data. This project turns raw Olist Brazilian e-commerce CSV files into governed Bronze, Silver, and Gold lakehouse tables that can be modeled with dbt and consumed by Power BI.

The pipeline answers practical business questions:

- How much revenue is generated each month?
- Which products and categories drive the most sales?
- Which customers have the highest lifetime value?
- Are deliveries arriving on time?

## Architecture

```mermaid
flowchart LR
    A["Olist CSV files"] --> B["Bronze tables<br/>Raw loaded data"]
    B --> C["Silver tables<br/>Cleaned and typed data"]
    C --> D["Gold tables<br/>Business KPIs"]
    D --> E["dbt staging and marts"]
    E --> F["Power BI dashboards"]
```

Raw CSV -> Bronze -> Silver -> Gold -> dbt -> Power BI

## Tech Stack

- Databricks Free Edition
- Databricks Lakeflow Declarative Pipelines / Delta Live Tables
- PySpark
- Delta Lake
- dbt Core
- dbt Databricks adapter
- SQL
- Power BI
- GitHub

## Dataset

This project uses the [Olist Brazilian E-commerce Public Dataset on Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).

The actual CSV files are not committed to this repository. Download them from Kaggle and upload the required files to Databricks. See [data/README.md](data/README.md) for the exact file list and upload guidance.

## Repository Structure

```text
ecommerce-dlt-dbt-lakehouse/
├── README.md
├── requirements.txt
├── .gitignore
├── data/
│   └── README.md
├── dlt_pipelines/
│   └── bronze_silver_gold.py
├── dbt_project/
│   ├── dbt_project.yml
│   └── models/
│       ├── staging/
│       │   ├── stg_orders.sql
│       │   ├── stg_customers.sql
│       │   └── stg_payments.sql
│       ├── marts/
│       │   ├── fct_monthly_revenue.sql
│       │   └── dim_customers.sql
│       └── schema.yml
├── notebooks/
│   └── upload_and_validate_data.py
├── docs/
│   └── architecture.md
├── screenshots/
│   └── README.md
└── dashboards/
    └── powerbi_dashboard_notes.md
```

## Local Setup

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

On Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## Data Setup

1. Download the Olist dataset from Kaggle.
2. Upload the required CSV files to a Databricks Volume or DBFS path.
3. Recommended path:

```text
/Volumes/main/default/olist_raw/
```

4. Validate the files with:

```text
notebooks/upload_and_validate_data.py
```

The DLT/Lakeflow pipeline reads the source location from this Databricks pipeline configuration key:

```text
pipeline.raw_data_path
```

If the key is not set, the pipeline defaults to:

```text
/Volumes/main/default/olist_raw
```

## Run the Databricks Pipeline

1. In Databricks, create a new Lakeflow Declarative Pipeline.
2. Add this file as the pipeline source:

```text
dlt_pipelines/bronze_silver_gold.py
```

3. Set the target catalog and schema, for example:

```text
Catalog: main
Schema: ecommerce_lakehouse
```

4. Add the pipeline configuration:

```text
pipeline.raw_data_path = /Volumes/main/default/olist_raw
```

5. Start the pipeline.

The pipeline creates:

- Bronze: raw loaded tables
- Silver: cleaned, typed, deduplicated tables
- Gold: KPI-ready analytics tables

## Lakehouse Tables

Bronze tables:

- `bronze_orders`
- `bronze_customers`
- `bronze_payments`
- `bronze_order_items`
- `bronze_products`
- `bronze_sellers`

Silver tables:

- `silver_orders`
- `silver_customers`
- `silver_payments`
- `silver_order_items`
- `silver_products`
- `silver_sellers`

Gold tables:

- `gold_monthly_revenue`
- `gold_top_products`
- `gold_customer_lifetime_value`
- `gold_delivery_performance`

## Run dbt

Create a dbt profile outside the repository at `~/.dbt/profiles.yml`.

Example Databricks profile:

```yaml
ecommerce_lakehouse:
  target: dev
  outputs:
    dev:
      type: databricks
      catalog: main
      schema: ecommerce_dbt
      host: <your-databricks-workspace-host>
      http_path: <your-sql-warehouse-http-path>
      token: <your-databricks-token>
      threads: 4
```

Run dbt:

```bash
cd dbt_project
dbt debug
dbt run --vars '{source_catalog: main, source_schema: ecommerce_lakehouse}'
dbt test --vars '{source_catalog: main, source_schema: ecommerce_lakehouse}'
```

On Windows PowerShell, quote the variables like this:

```powershell
dbt run --vars "{source_catalog: main, source_schema: ecommerce_lakehouse}"
dbt test --vars "{source_catalog: main, source_schema: ecommerce_lakehouse}"
```

## Power BI Dashboard Ideas

Recommended dashboard pages are documented in [dashboards/powerbi_dashboard_notes.md](dashboards/powerbi_dashboard_notes.md).

Suggested pages:

- Executive Sales Overview
- Product Performance
- Customer Analytics
- Delivery Performance

Connect Power BI to Databricks SQL Warehouse and use the dbt marts or Gold tables as semantic reporting sources.

## Screenshots

Add project screenshots to the [screenshots](screenshots) folder:

- Databricks pipeline graph
- Successful pipeline run
- dbt run and test output
- Power BI dashboard pages

## Interview Talking Points

- Designed a medallion architecture from raw CSV ingestion to analytics-ready marts.
- Used Lakeflow Declarative Pipelines / DLT expectations to enforce data quality.
- Built PySpark transformations for deduplication, type casting, joins, null handling, and KPI aggregation.
- Separated lakehouse transformation logic from dbt semantic modeling.
- Prepared business-ready Gold tables for Power BI reporting.
- Documented production improvements such as incremental ingestion, orchestration, monitoring, and CI checks.

## CV Bullet Points

- Built an end-to-end e-commerce lakehouse pipeline using Databricks Delta Live Tables, PySpark, Delta Lake, dbt, and Power BI-ready analytics tables across Bronze, Silver, and Gold layers.
- Modeled revenue, product performance, customer lifetime value, and delivery performance KPIs from raw marketplace transactions.
- Implemented dbt models and tests to improve trust in analytics-ready Databricks tables.

## References

- [Databricks Lakeflow Declarative Pipelines Python reference](https://docs.databricks.com/aws/en/dlt-ref/python-ref)
- [Databricks expectations documentation](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-expectations)
- [dbt Databricks adapter documentation](https://docs.getdbt.com/reference/resource-configs/databricks-configs)
