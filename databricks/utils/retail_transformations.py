"""Silver and gold transformations for the retail pipeline."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def clean_transactions(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("transaction_id").cast("int"),
        F.col("customer_id").cast("int"),
        F.col("product_id").cast("int"),
        F.col("store_id").cast("int"),
        F.col("quantity").cast("int"),
        F.col("transaction_date").cast("date"),
    )


def clean_products(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("product_id").cast("int"),
        F.col("product_name"),
        F.col("category"),
        F.col("price").cast("double"),
    )


def clean_stores(df: DataFrame) -> DataFrame:
    return df.select(
        F.col("store_id").cast("int"),
        F.col("store_name"),
        F.col("location"),
    )


def clean_customers(df: DataFrame) -> DataFrame:
    """Keep the columns needed downstream (phone is dropped) and one row per customer."""
    return df.select(
        F.col("customer_id").cast("int"),
        "first_name",
        "last_name",
        "email",
        "city",
        F.col("registration_date").cast("date"),
    ).dropDuplicates(["customer_id"])


def split_valid_transactions(df: DataFrame):
    """Separate rows that are safe to load from rows that need checking.

    A row is rejected if any key or the date is missing, or the quantity is not positive.
    Returns (valid, rejected); rejected has a reject_reason column.
    """
    reason = (
        F.when(F.col("transaction_id").isNull(), "missing transaction_id")
        .when(F.col("customer_id").isNull(), "missing customer_id")
        .when(F.col("product_id").isNull(), "missing product_id")
        .when(F.col("store_id").isNull(), "missing store_id")
        .when(F.col("transaction_date").isNull(), "missing transaction_date")
        .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "quantity not positive")
    )
    tagged = df.withColumn("reject_reason", reason)
    valid = tagged.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    rejected = tagged.filter(F.col("reject_reason").isNotNull())
    return valid, rejected


def unmatched_transactions(transactions: DataFrame, customers: DataFrame,
                           products: DataFrame, stores: DataFrame) -> DataFrame:
    """Transactions that an inner join would silently drop, with the key that didn't match."""
    no_customer = transactions.join(customers.select("customer_id"), "customer_id", "left_anti") \
        .withColumn("missing_in", F.lit("customers"))
    no_product = transactions.join(products.select("product_id"), "product_id", "left_anti") \
        .withColumn("missing_in", F.lit("products"))
    no_store = transactions.join(stores.select("store_id"), "store_id", "left_anti") \
        .withColumn("missing_in", F.lit("stores"))
    return no_customer.unionByName(no_product).unionByName(no_store)


def build_silver(transactions: DataFrame, customers: DataFrame,
                 products: DataFrame, stores: DataFrame) -> DataFrame:
    return (
        transactions
        .join(customers, "customer_id")
        .join(products, "product_id")
        .join(stores, "store_id")
        .withColumn("total_amount", F.round(F.col("quantity") * F.col("price"), 2))
    )


def build_gold_daily_sales(silver: DataFrame) -> DataFrame:
    return silver.groupBy(
        "transaction_date",
        "product_id", "product_name", "category",
        "store_id", "store_name", "location",
    ).agg(
        F.sum("quantity").alias("total_quantity_sold"),
        F.round(F.sum("total_amount"), 2).alias("total_sales_amount"),
        F.countDistinct("transaction_id").alias("number_of_transactions"),
        F.round(F.avg("total_amount"), 2).alias("average_transaction_value"),
    )


def build_gold_customer_summary(silver: DataFrame) -> DataFrame:
    """One row per customer: spend, order count, favourite category and last purchase."""
    per_category = silver.groupBy("customer_id", "category").agg(F.sum("total_amount").alias("cat_spend"))
    top_category = (
        per_category
        .withColumn("rn", F.row_number().over(
            Window.partitionBy("customer_id").orderBy(F.desc("cat_spend"), F.asc("category"))))
        .filter("rn = 1")
        .select("customer_id", F.col("category").alias("top_category"))
    )
    totals = silver.groupBy("customer_id", "first_name", "last_name", "city").agg(
        F.countDistinct("transaction_id").alias("number_of_orders"),
        F.round(F.sum("total_amount"), 2).alias("total_spend"),
        F.max("transaction_date").alias("last_purchase_date"),
    )
    return totals.join(top_category, "customer_id")
