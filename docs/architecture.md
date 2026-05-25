# Architecture

This project follows a medallion lakehouse architecture:

```text
Raw CSV -> Bronze -> Silver -> Gold -> dbt -> Power BI
```

The goal is to separate raw ingestion, data cleaning, business aggregation, semantic modeling, and dashboard consumption into clear layers.

## Raw CSV Layer

The raw layer contains the original Olist CSV files downloaded from Kaggle and uploaded to Databricks.

Required source files:

- `olist_orders_dataset.csv`
- `olist_customers_dataset.csv`
- `olist_order_payments_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_products_dataset.csv`
- `olist_sellers_dataset.csv`

Recommended Databricks path:

```text
/Volumes/main/default/olist_raw
```

The pipeline reads this path from the Lakeflow pipeline configuration value:

```text
pipeline.raw_data_path
```

## Bronze Layer

The Bronze layer stores raw loaded data from the CSV files with minimal transformation.

Bronze responsibilities:

- Load each source CSV into a managed Databricks table.
- Preserve the raw source structure.
- Add ingestion metadata such as `_source_file` and `_ingested_at`.
- Apply basic data quality expectations for required identifiers.

Bronze tables:

- `bronze_orders`
- `bronze_customers`
- `bronze_payments`
- `bronze_order_items`
- `bronze_products`
- `bronze_sellers`

## Silver Layer

The Silver layer cleans, types, and standardizes data so it can be safely joined and analyzed.

Silver responsibilities:

- Drop duplicate business keys.
- Cast timestamps, dates, integers, and numeric values.
- Trim string fields.
- Standardize text values such as city, state, status, and category.
- Handle selected null values with defaults such as `unknown`.
- Filter invalid records, such as payments with non-positive values.

Silver tables:

- `silver_orders`
- `silver_customers`
- `silver_payments`
- `silver_order_items`
- `silver_products`
- `silver_sellers`

## Gold Layer

The Gold layer contains business-ready analytics tables. These tables are designed for BI tools, analytics consumers, and downstream dbt models.

Gold tables:

- `gold_monthly_revenue`
- `gold_top_products`
- `gold_customer_lifetime_value`
- `gold_delivery_performance`

Example KPIs:

- Monthly revenue
- Total orders
- Average order value
- Product revenue rank
- Items sold
- Customer lifetime value
- Orders per customer
- Average delivery time
- Late delivery counts

## dbt Layer

dbt models provide an additional analytics engineering layer on top of Databricks tables.

Staging models:

- `stg_orders`
- `stg_customers`
- `stg_payments`

Mart models:

- `fct_monthly_revenue`
- `dim_customers`

dbt adds:

- Reusable SQL transformations
- Source definitions
- Data tests
- Documentation-friendly model structure
- A clear contract between lakehouse engineering and BI reporting

## Data Quality Checks

Lakeflow expectations are used in the pipeline where possible:

- `order_id IS NOT NULL`
- `customer_id IS NOT NULL`
- `payment_value > 0`
- `order_item_id IS NOT NULL`
- `product_id IS NOT NULL`

dbt tests add another validation layer:

- `unique`
- `not_null`
- `relationships`

This creates layered validation: pipeline expectations catch bad data during lakehouse processing, while dbt tests validate the analytics contract before reporting.

## Production Improvement Ideas

This portfolio project is intentionally simple enough to run in Databricks Free Edition. In a production environment, it could be improved with:

- Auto Loader for incremental file ingestion.
- Unity Catalog permissions and table ownership standards.
- Quarantine tables for rejected records.
- More detailed expectation metrics and alerting.
- Orchestration with Databricks Workflows.
- CI checks for dbt models on pull requests.
- Source freshness checks in dbt.
- Slowly changing dimensions for customer and product attributes.
- Partitioning and clustering for high-volume Gold tables.
- Power BI certified datasets and row-level security.
- Cost monitoring and job-level observability.
