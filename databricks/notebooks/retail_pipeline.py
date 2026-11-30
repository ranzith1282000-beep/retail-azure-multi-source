# Databricks notebook source
# MAGIC %md
# MAGIC # Retail pipeline: bronze to silver to gold
# MAGIC Bronze holds parquet files that Azure Data Factory copied from two sources:
# MAGIC transactions, products and stores from Azure SQL Database, and customers from a JSON file over HTTP.
# MAGIC This notebook cleans and validates them, joins them into one silver table and builds two gold tables.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.join(os.getcwd(), ".."))

from utils.retail_transformations import (
    clean_transactions, clean_products, clean_stores, clean_customers,
    split_valid_transactions, unmatched_transactions,
    build_silver, build_gold_daily_sales, build_gold_customer_summary,
)

# COMMAND ----------

# Settings. The storage account key is read from a Databricks secret scope, never written in the notebook.
dbutils.widgets.text("storage_account", "<your-storage-account>")
dbutils.widgets.text("container", "retail")
dbutils.widgets.text("secret_scope", "retail-scope")
dbutils.widgets.text("secret_key_name", "storage-account-key")

storage_account = dbutils.widgets.get("storage_account")
container = dbutils.widgets.get("container")

spark.conf.set(
    f"fs.azure.account.key.{storage_account}.dfs.core.windows.net",
    dbutils.secrets.get(dbutils.widgets.get("secret_scope"), dbutils.widgets.get("secret_key_name")),
)

base = f"abfss://{container}@{storage_account}.dfs.core.windows.net"
bronze, silver, gold = f"{base}/bronze", f"{base}/silver", f"{base}/gold"

# COMMAND ----------

# DBTITLE 1,Read the bronze layer
df_transactions = spark.read.parquet(f"{bronze}/transaction/")
df_products = spark.read.parquet(f"{bronze}/product/")
df_stores = spark.read.parquet(f"{bronze}/store/")
df_customers = spark.read.parquet(f"{bronze}/customer/")

# COMMAND ----------

# DBTITLE 1,Clean and validate
transactions = clean_transactions(df_transactions)
products = clean_products(df_products)
stores = clean_stores(df_stores)
customers = clean_customers(df_customers)

transactions, rejected = split_valid_transactions(transactions)
unmatched = unmatched_transactions(transactions, customers, products, stores)

print(f"Rejected rows: {rejected.count()}")
print(f"Transactions with no matching customer, product or store: {unmatched.count()}")

# Keep the problem rows so they can be checked later instead of losing them in the join
rejected.write.mode("overwrite").format("delta").save(f"{silver}/quarantine/rejected/")
unmatched.write.mode("overwrite").format("delta").save(f"{silver}/quarantine/unmatched/")

# COMMAND ----------

# DBTITLE 1,Build the silver table
df_silver = build_silver(transactions, customers, products, stores)
df_silver.write.mode("overwrite").format("delta").save(f"{silver}/sales/")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS retail_silver_cleaned
USING DELTA
LOCATION '{silver}/sales/'
""")
display(spark.table("retail_silver_cleaned"))

# COMMAND ----------

# DBTITLE 1,Gold: daily sales by product and store
silver_df = spark.read.format("delta").load(f"{silver}/sales/")

gold_daily = build_gold_daily_sales(silver_df)
gold_daily.write.mode("overwrite").format("delta").save(f"{gold}/daily_sales/")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS retail_gold_sales_summary
USING DELTA
LOCATION '{gold}/daily_sales/'
""")
display(spark.table("retail_gold_sales_summary"))

# COMMAND ----------

# DBTITLE 1,Gold: customer summary
gold_customers = build_gold_customer_summary(silver_df)
gold_customers.write.mode("overwrite").format("delta").save(f"{gold}/customer_summary/")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS retail_gold_customer_summary
USING DELTA
LOCATION '{gold}/customer_summary/'
""")
display(spark.table("retail_gold_customer_summary").orderBy("total_spend", ascending=False))
