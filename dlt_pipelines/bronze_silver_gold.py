"""
Databricks Lakeflow Declarative Pipelines / Delta Live Tables pipeline.

Databricks now recommends the modern import:

    from pyspark import pipelines as dp

Some older Delta Live Tables examples use:

    import dlt

This file uses the modern import and falls back to the legacy module name so the
pipeline is easier to adapt across Databricks workspace versions.
"""

try:
    from pyspark import pipelines as dp
except ImportError:
    import dlt as dp  # type: ignore

from pyspark.sql import DataFrame
from pyspark.sql.functions import (
    avg,
    coalesce,
    col,
    count,
    countDistinct,
    current_timestamp,
    date_trunc,
    datediff,
    dense_rank,
    lit,
    lower,
    max as spark_max,
    min as spark_min,
    round as spark_round,
    sum as spark_sum,
    to_date,
    to_timestamp,
    trim,
    upper,
    when,
)
from pyspark.sql.window import Window


RAW_DATA_PATH_CONF = "pipeline.raw_data_path"
DEFAULT_RAW_DATA_PATH = "/Volumes/main/default/olist_raw"


def _dataset(name: str, quality: str, comment: str):
    """Create a Lakeflow materialized view decorator with a legacy DLT fallback."""
    decorator = getattr(dp, "materialized_view", dp.table)
    return decorator(
        name=name,
        comment=comment,
        table_properties={"quality": quality},
    )


def _raw_path(file_name: str) -> str:
    """Build a source file path from the pipeline configuration."""
    base_path = spark.conf.get(RAW_DATA_PATH_CONF, DEFAULT_RAW_DATA_PATH).rstrip("/")
    return f"{base_path}/{file_name}"


def _read_csv(file_name: str) -> DataFrame:
    """Read a source CSV as strings so Bronze preserves the raw payload."""
    return (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "PERMISSIVE")
        .load(_raw_path(file_name))
        .withColumn("_source_file", lit(file_name))
        .withColumn("_ingested_at", current_timestamp())
    )


def _read_table(table_name: str) -> DataFrame:
    """Read an upstream pipeline table using modern or legacy syntax."""
    if hasattr(dp, "read"):
        return dp.read(table_name)
    return spark.read.table(table_name)


def _trim_strings(df: DataFrame) -> DataFrame:
    """Trim leading and trailing whitespace from all string columns."""
    for field in df.schema.fields:
        if field.dataType.simpleString() == "string":
            df = df.withColumn(field.name, trim(col(field.name)))
    return df


# ---------------------------------------------------------------------------
# Bronze layer
# ---------------------------------------------------------------------------


@_dataset("bronze_orders", "bronze", "Raw Olist orders loaded from CSV.")
@dp.expect_or_drop("order_id_not_null", "order_id IS NOT NULL")
@dp.expect_or_drop("customer_id_not_null", "customer_id IS NOT NULL")
def bronze_orders() -> DataFrame:
    return _read_csv("olist_orders_dataset.csv")


@_dataset("bronze_customers", "bronze", "Raw Olist customers loaded from CSV.")
@dp.expect_or_drop("customer_id_not_null", "customer_id IS NOT NULL")
def bronze_customers() -> DataFrame:
    return _read_csv("olist_customers_dataset.csv")


@_dataset("bronze_payments", "bronze", "Raw Olist order payments loaded from CSV.")
@dp.expect_or_drop("order_id_not_null", "order_id IS NOT NULL")
@dp.expect_or_drop("payment_value_positive", "CAST(payment_value AS DOUBLE) > 0")
def bronze_payments() -> DataFrame:
    return _read_csv("olist_order_payments_dataset.csv")


@_dataset("bronze_order_items", "bronze", "Raw Olist order items loaded from CSV.")
@dp.expect_or_drop("order_id_not_null", "order_id IS NOT NULL")
@dp.expect_or_drop("order_item_id_not_null", "order_item_id IS NOT NULL")
@dp.expect_or_drop("product_id_not_null", "product_id IS NOT NULL")
def bronze_order_items() -> DataFrame:
    return _read_csv("olist_order_items_dataset.csv")


@_dataset("bronze_products", "bronze", "Raw Olist products loaded from CSV.")
@dp.expect_or_drop("product_id_not_null", "product_id IS NOT NULL")
def bronze_products() -> DataFrame:
    return _read_csv("olist_products_dataset.csv")


@_dataset("bronze_sellers", "bronze", "Raw Olist sellers loaded from CSV.")
@dp.expect_or_drop("seller_id_not_null", "seller_id IS NOT NULL")
def bronze_sellers() -> DataFrame:
    return _read_csv("olist_sellers_dataset.csv")


# ---------------------------------------------------------------------------
# Silver layer
# ---------------------------------------------------------------------------


@_dataset("silver_orders", "silver", "Cleaned and typed orders.")
@dp.expect_or_drop("order_id_not_null", "order_id IS NOT NULL")
@dp.expect_or_drop("customer_id_not_null", "customer_id IS NOT NULL")
def silver_orders() -> DataFrame:
    return (
        _read_table("bronze_orders")
        .transform(_trim_strings)
        .select(
            col("order_id").cast("string").alias("order_id"),
            col("customer_id").cast("string").alias("customer_id"),
            lower(coalesce(col("order_status"), lit("unknown"))).alias("order_status"),
            to_timestamp(col("order_purchase_timestamp")).alias("order_purchase_timestamp"),
            to_timestamp(col("order_approved_at")).alias("order_approved_at"),
            to_timestamp(col("order_delivered_carrier_date")).alias("order_delivered_carrier_date"),
            to_timestamp(col("order_delivered_customer_date")).alias("order_delivered_customer_date"),
            to_date(to_timestamp(col("order_estimated_delivery_date"))).alias("order_estimated_delivery_date"),
        )
        .dropDuplicates(["order_id"])
        .filter(col("order_purchase_timestamp").isNotNull())
    )


@_dataset("silver_customers", "silver", "Cleaned and typed customers.")
@dp.expect_or_drop("customer_id_not_null", "customer_id IS NOT NULL")
def silver_customers() -> DataFrame:
    return (
        _read_table("bronze_customers")
        .transform(_trim_strings)
        .select(
            col("customer_id").cast("string").alias("customer_id"),
            col("customer_unique_id").cast("string").alias("customer_unique_id"),
            col("customer_zip_code_prefix").cast("string").alias("customer_zip_code_prefix"),
            lower(coalesce(col("customer_city"), lit("unknown"))).alias("customer_city"),
            upper(coalesce(col("customer_state"), lit("unknown"))).alias("customer_state"),
        )
        .dropDuplicates(["customer_id"])
    )


@_dataset("silver_payments", "silver", "Cleaned and typed order payments.")
@dp.expect_or_drop("order_id_not_null", "order_id IS NOT NULL")
@dp.expect_or_drop("payment_value_positive", "payment_value > 0")
def silver_payments() -> DataFrame:
    return (
        _read_table("bronze_payments")
        .transform(_trim_strings)
        .select(
            col("order_id").cast("string").alias("order_id"),
            coalesce(col("payment_sequential").cast("int"), lit(0)).alias("payment_sequential"),
            lower(coalesce(col("payment_type"), lit("unknown"))).alias("payment_type"),
            coalesce(col("payment_installments").cast("int"), lit(0)).alias("payment_installments"),
            col("payment_value").cast("double").alias("payment_value"),
        )
        .filter(col("payment_value").isNotNull())
        .filter(col("payment_value") > 0)
        .dropDuplicates(["order_id", "payment_sequential", "payment_type", "payment_value"])
    )


@_dataset("silver_order_items", "silver", "Cleaned and typed order items.")
@dp.expect_or_drop("order_id_not_null", "order_id IS NOT NULL")
@dp.expect_or_drop("order_item_id_not_null", "order_item_id IS NOT NULL")
@dp.expect_or_drop("product_id_not_null", "product_id IS NOT NULL")
def silver_order_items() -> DataFrame:
    return (
        _read_table("bronze_order_items")
        .transform(_trim_strings)
        .select(
            col("order_id").cast("string").alias("order_id"),
            col("order_item_id").cast("int").alias("order_item_id"),
            col("product_id").cast("string").alias("product_id"),
            col("seller_id").cast("string").alias("seller_id"),
            to_timestamp(col("shipping_limit_date")).alias("shipping_limit_date"),
            coalesce(col("price").cast("double"), lit(0.0)).alias("price"),
            coalesce(col("freight_value").cast("double"), lit(0.0)).alias("freight_value"),
        )
        .filter(col("order_item_id").isNotNull())
        .filter(col("price") >= 0)
        .dropDuplicates(["order_id", "order_item_id", "product_id", "seller_id"])
    )


@_dataset("silver_products", "silver", "Cleaned and typed products.")
@dp.expect_or_drop("product_id_not_null", "product_id IS NOT NULL")
def silver_products() -> DataFrame:
    return (
        _read_table("bronze_products")
        .transform(_trim_strings)
        .select(
            col("product_id").cast("string").alias("product_id"),
            lower(coalesce(col("product_category_name"), lit("unknown"))).alias("product_category_name"),
            col("product_name_lenght").cast("int").alias("product_name_length"),
            col("product_description_lenght").cast("int").alias("product_description_length"),
            col("product_photos_qty").cast("int").alias("product_photos_qty"),
            col("product_weight_g").cast("double").alias("product_weight_g"),
            col("product_length_cm").cast("double").alias("product_length_cm"),
            col("product_height_cm").cast("double").alias("product_height_cm"),
            col("product_width_cm").cast("double").alias("product_width_cm"),
        )
        .dropDuplicates(["product_id"])
    )


@_dataset("silver_sellers", "silver", "Cleaned and typed sellers.")
@dp.expect_or_drop("seller_id_not_null", "seller_id IS NOT NULL")
def silver_sellers() -> DataFrame:
    return (
        _read_table("bronze_sellers")
        .transform(_trim_strings)
        .select(
            col("seller_id").cast("string").alias("seller_id"),
            col("seller_zip_code_prefix").cast("string").alias("seller_zip_code_prefix"),
            lower(coalesce(col("seller_city"), lit("unknown"))).alias("seller_city"),
            upper(coalesce(col("seller_state"), lit("unknown"))).alias("seller_state"),
        )
        .dropDuplicates(["seller_id"])
    )


# ---------------------------------------------------------------------------
# Gold layer
# ---------------------------------------------------------------------------


@_dataset("gold_monthly_revenue", "gold", "Monthly revenue and order KPIs.")
def gold_monthly_revenue() -> DataFrame:
    orders = _read_table("silver_orders")
    payments = _read_table("silver_payments")

    base = (
        orders.join(payments, on="order_id", how="inner")
        .filter(~col("order_status").isin("canceled", "unavailable"))
        .withColumn("order_purchase_month", date_trunc("month", col("order_purchase_timestamp")).cast("date"))
    )

    return (
        base.groupBy("order_purchase_month")
        .agg(
            spark_round(spark_sum("payment_value"), 2).alias("monthly_revenue"),
            countDistinct("order_id").alias("total_orders"),
            count("*").alias("payment_transactions"),
            spark_round(avg("payment_value"), 2).alias("average_payment_value"),
        )
        .withColumn(
            "average_order_value",
            spark_round(col("monthly_revenue") / col("total_orders"), 2),
        )
    )


@_dataset("gold_top_products", "gold", "Product revenue and ranking KPIs.")
def gold_top_products() -> DataFrame:
    order_items = _read_table("silver_order_items")
    products = _read_table("silver_products")
    orders = _read_table("silver_orders")

    base = (
        order_items.join(products, on="product_id", how="left")
        .join(orders.select("order_id", "order_status"), on="order_id", how="inner")
        .filter(~col("order_status").isin("canceled", "unavailable"))
        .withColumn("item_total_value", col("price") + col("freight_value"))
    )

    product_metrics = (
        base.groupBy("product_id", "product_category_name")
        .agg(
            count("*").alias("items_sold"),
            countDistinct("order_id").alias("orders_count"),
            spark_round(spark_sum("price"), 2).alias("item_revenue"),
            spark_round(spark_sum("freight_value"), 2).alias("freight_revenue"),
            spark_round(spark_sum("item_total_value"), 2).alias("total_product_value"),
        )
    )

    ranking_window = Window.orderBy(col("item_revenue").desc(), col("items_sold").desc())
    return product_metrics.withColumn("product_revenue_rank", dense_rank().over(ranking_window))


@_dataset("gold_customer_lifetime_value", "gold", "Customer lifetime value KPIs.")
def gold_customer_lifetime_value() -> DataFrame:
    orders = _read_table("silver_orders")
    customers = _read_table("silver_customers")
    payments = _read_table("silver_payments")

    base = (
        orders.join(customers, on="customer_id", how="inner")
        .join(payments, on="order_id", how="inner")
        .filter(~col("order_status").isin("canceled", "unavailable"))
    )

    return (
        base.groupBy("customer_unique_id")
        .agg(
            countDistinct("order_id").alias("orders_count"),
            spark_round(spark_sum("payment_value"), 2).alias("customer_lifetime_value"),
            spark_round(spark_sum("payment_value") / countDistinct("order_id"), 2).alias("average_order_value"),
            spark_min(to_date(col("order_purchase_timestamp"))).alias("first_order_date"),
            spark_max(to_date(col("order_purchase_timestamp"))).alias("last_order_date"),
            spark_max("customer_city").alias("customer_city"),
            spark_max("customer_state").alias("customer_state"),
        )
    )


@_dataset("gold_delivery_performance", "gold", "Monthly delivery performance KPIs.")
def gold_delivery_performance() -> DataFrame:
    orders = _read_table("silver_orders")
    customers = _read_table("silver_customers").select("customer_id", "customer_state")

    base = (
        orders.join(customers, on="customer_id", how="left")
        .withColumn("order_purchase_month", date_trunc("month", col("order_purchase_timestamp")).cast("date"))
        .withColumn(
            "actual_delivery_days",
            when(
                col("order_delivered_customer_date").isNotNull(),
                datediff(to_date(col("order_delivered_customer_date")), to_date(col("order_purchase_timestamp"))),
            ),
        )
        .withColumn(
            "delivery_delay_days",
            when(
                col("order_delivered_customer_date").isNotNull()
                & col("order_estimated_delivery_date").isNotNull(),
                datediff(to_date(col("order_delivered_customer_date")), col("order_estimated_delivery_date")),
            ),
        )
        .withColumn(
            "delivery_status",
            when(col("order_delivered_customer_date").isNull(), lit("not_delivered"))
            .when(col("delivery_delay_days") > 0, lit("late"))
            .otherwise(lit("on_time")),
        )
    )

    return (
        base.groupBy("order_purchase_month", "customer_state", "delivery_status")
        .agg(
            countDistinct("order_id").alias("total_orders"),
            spark_sum(when(col("order_delivered_customer_date").isNotNull(), 1).otherwise(0)).alias("delivered_orders"),
            spark_sum(when(col("delivery_status") == "late", 1).otherwise(0)).alias("late_deliveries"),
            spark_round(avg("actual_delivery_days"), 2).alias("average_delivery_days"),
            spark_round(avg("delivery_delay_days"), 2).alias("average_delivery_delay_days"),
        )
    )
