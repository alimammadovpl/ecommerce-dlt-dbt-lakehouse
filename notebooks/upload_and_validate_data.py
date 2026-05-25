# Databricks notebook source
"""
Validate uploaded Olist CSV files before running the Lakeflow pipeline.

Upload the files listed below to a Databricks Volume or DBFS path, then run this
notebook to confirm the files are present, readable, and have rows.
"""

# COMMAND ----------

from pyspark.sql.functions import lit

EXPECTED_FILES = [
    "olist_orders_dataset.csv",
    "olist_customers_dataset.csv",
    "olist_order_payments_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_products_dataset.csv",
    "olist_sellers_dataset.csv",
]

dbutils.widgets.text("raw_data_path", "/Volumes/main/default/olist_raw")
RAW_DATA_PATH = dbutils.widgets.get("raw_data_path").rstrip("/")

print(f"Validating Olist CSV files in: {RAW_DATA_PATH}")

# COMMAND ----------

available_files = {item.name for item in dbutils.fs.ls(RAW_DATA_PATH)}
missing_files = [file_name for file_name in EXPECTED_FILES if file_name not in available_files]

if missing_files:
    raise FileNotFoundError(
        "Missing required files: " + ", ".join(missing_files)
    )

print("All required files are present.")

# COMMAND ----------

validation_rows = []

for file_name in EXPECTED_FILES:
    file_path = f"{RAW_DATA_PATH}/{file_name}"
    df = (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "false")
        .load(file_path)
    )

    validation_rows.append(
        {
            "file_name": file_name,
            "row_count": df.count(),
            "column_count": len(df.columns),
            "columns": ", ".join(df.columns),
        }
    )

validation_df = spark.createDataFrame(validation_rows)
display(validation_df.orderBy("file_name"))

# COMMAND ----------

sample_df = (
    spark.read.format("csv")
    .option("header", "true")
    .option("inferSchema", "false")
    .load(f"{RAW_DATA_PATH}/olist_orders_dataset.csv")
    .withColumn("source_file", lit("olist_orders_dataset.csv"))
)

display(sample_df.limit(10))
