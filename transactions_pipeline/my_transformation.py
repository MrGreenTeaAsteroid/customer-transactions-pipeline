from pyspark import pipelines as dp
from pyspark.sql import functions as F
@dp.table(
    comment="Bronze layer - Raw transactions data ingested from source table"
)
def bronze_transactions():
    return spark.read.table("customer_analytics.part1.transactions_raw")


@dp.table(
    comment="Silver layer - Cleaned and standardized transactions data"
)
@dp.expect_or_drop("valid_transaction_id", "transaction_id IS NOT NULL")
@dp.expect_or_drop("valid_quantity", "quantity > 0")
@dp.expect_or_drop("valid_amounts", "unit_price > 0 AND total_amount > 0")
@dp.expect_or_drop("valid_transaction_date", "transaction_date IS NOT NULL")
@dp.expect("amount_consistency", "total_amount = quantity * unit_price")
def silver_transactions_clean():
    df = spark.read.table("bronze_transactions")
    return df.select(
        F.col("transaction_id"),
        F.col("transaction_date"),
        F.col("customer_id"),
        F.col("product_id"),
        F.trim(F.initcap(F.regexp_replace(F.col("product_name"), "\\s+", " "))).alias("product_name"),
        F.trim(F.initcap(F.col("category"))).alias("category"),
        F.col("quantity"),
        F.col("unit_price"),
        F.col("total_amount"),
        F.trim(F.initcap(F.col("store_location"))).alias("store_location"),
        F.trim(F.initcap(F.col("payment_method"))).alias("payment_method"),
    )
@dp.materialized_view(
    comment="Gold layer - Daily transaction summary metrics",
    cluster_by=["transaction_date"]
)
def gold_daily_transactions_summary():
    df = spark.read.table("silver_transactions_clean")
    return df.groupBy(
        F.to_date(F.col("transaction_date")).alias("transaction_date")
    ).agg(
        # Overall metrics
        F.count("*").alias("total_transactions"),
        F.sum("total_amount").alias("total_revenue"),
        F.avg("total_amount").alias("avg_transaction_value"),
        F.sum("quantity").alias("total_items_sold"),

        # Category breakdown - using sum(when()) pattern
        F.sum(F.when(F.col("category") == "Electronics", 1).otherwise(0)).alias("electronics_transactions"),
        F.sum(F.when(F.col("category") == "Electronics", F.col("total_amount")).otherwise(0)).alias("electronics_revenue"),
        F.sum(F.when(F.col("category") == "Apparel", 1).otherwise(0)).alias("apparel_transactions"),
        F.sum(F.when(F.col("category") == "Apparel", F.col("total_amount")).otherwise(0)).alias("apparel_revenue"),
        F.sum(F.when(F.col("category") == "Food", 1).otherwise(0)).alias("food_transactions"),
        F.sum(F.when(F.col("category") == "Food", F.col("total_amount")).otherwise(0)).alias("food_revenue"),
        F.sum(F.when(F.col("category") == "Office Supplies", 1).otherwise(0)).alias("office_transactions"),
        F.sum(F.when(F.col("category") == "Office Supplies", F.col("total_amount")).otherwise(0)).alias("office_revenue"),

        # Store location breakdown
        F.countDistinct("store_location").alias("unique_store_locations"),
        F.countDistinct("customer_id").alias("unique_customers"),

        # Payment method summary
        F.collect_set("payment_method").alias("payment_methods_used"),

        # Additional metrics
        F.min("total_amount").alias("min_transaction_amount"),
        F.max("total_amount").alias("max_transaction_amount"),
    )