# Data Setup

This repository does not include the Olist CSV files. Download the dataset from Kaggle and upload only the required CSV files to Databricks.

Dataset:

- [Olist Brazilian E-commerce Public Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

Required files:

- `olist_orders_dataset.csv`
- `olist_customers_dataset.csv`
- `olist_order_payments_dataset.csv`
- `olist_order_items_dataset.csv`
- `olist_products_dataset.csv`
- `olist_sellers_dataset.csv`

Recommended Databricks location:

```text
/Volumes/main/default/olist_raw/
```

Expected layout:

```text
/Volumes/main/default/olist_raw/olist_orders_dataset.csv
/Volumes/main/default/olist_raw/olist_customers_dataset.csv
/Volumes/main/default/olist_raw/olist_order_payments_dataset.csv
/Volumes/main/default/olist_raw/olist_order_items_dataset.csv
/Volumes/main/default/olist_raw/olist_products_dataset.csv
/Volumes/main/default/olist_raw/olist_sellers_dataset.csv
```

In the Databricks pipeline settings, set:

```text
pipeline.raw_data_path = /Volumes/main/default/olist_raw
```

You can run `notebooks/upload_and_validate_data.py` in Databricks to verify that all expected files are present and readable.
