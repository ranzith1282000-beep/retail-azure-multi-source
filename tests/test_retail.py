"""Local tests for the retail transformations, using the sample data in this repo.

Run with:  pip install -r requirements.txt  then  pytest tests/
"""

import os
import re
import sys

import pytest
from pyspark.sql import SparkSession

ROOT = os.path.join(os.path.dirname(__file__), "..")
sys.path.append(os.path.join(ROOT, "databricks"))

from utils.retail_transformations import (
    clean_transactions, clean_products, clean_stores, clean_customers,
    split_valid_transactions, unmatched_transactions,
    build_silver, build_gold_daily_sales, build_gold_customer_summary,
)


@pytest.fixture(scope="session")
def spark():
    s = SparkSession.builder.master("local[1]").appName("tests").getOrCreate()
    yield s
    s.stop()


def _rows_from_sql(table):
    """Pull the VALUES rows for one table out of sql/source_tables.sql."""
    sql = open(os.path.join(ROOT, "sql", "source_tables.sql")).read()
    rows = []
    for block in re.findall(rf"INSERT INTO {table} VALUES\s*(.*?);", sql, re.S):
        for tup in re.findall(r"\(([^()]*)\)", block):
            rows.append([v.strip().strip("'") for v in tup.split(",")])
    return rows


@pytest.fixture(scope="session")
def sources(spark):
    tx = spark.createDataFrame(_rows_from_sql("transactions"),
                               ["transaction_id", "customer_id", "product_id", "store_id", "quantity", "transaction_date"])
    pr = spark.createDataFrame(_rows_from_sql("products"), ["product_id", "product_name", "category", "price"])
    st = spark.createDataFrame(_rows_from_sql("stores"), ["store_id", "store_name", "location"])
    cu = spark.read.option("multiLine", True).json(os.path.join(ROOT, "data", "customers.json"))
    return clean_transactions(tx), clean_products(pr), clean_stores(st), clean_customers(cu)


def test_sample_data_loads(sources):
    tx, pr, st, cu = sources
    assert (tx.count(), pr.count(), st.count(), cu.count()) == (30, 10, 5, 50)


def test_sample_data_is_clean(sources):
    tx, pr, st, cu = sources
    valid, rejected = split_valid_transactions(tx)
    assert rejected.count() == 0
    assert unmatched_transactions(valid, cu, pr, st).count() == 0


def test_bad_rows_are_rejected(spark):
    df = spark.createDataFrame(
        [(1, 101, 1, 1, 2, "2025-01-01"), (2, None, 1, 1, 2, "2025-01-01"), (3, 101, 1, 1, 0, "2025-01-01")],
        "transaction_id int, customer_id int, product_id int, store_id int, quantity int, transaction_date string",
    )
    valid, rejected = split_valid_transactions(clean_transactions(df))
    assert [r.transaction_id for r in valid.collect()] == [1]
    assert sorted(r.reject_reason for r in rejected.collect()) == ["missing customer_id", "quantity not positive"]


def test_unmatched_finds_missing_store(spark, sources):
    _, pr, st, cu = sources
    tx = clean_transactions(spark.createDataFrame(
        [(1, 101, 1, 99, 1, "2025-01-01")],
        "transaction_id int, customer_id int, product_id int, store_id int, quantity int, transaction_date string"))
    assert [r.missing_in for r in unmatched_transactions(tx, cu, pr, st).collect()] == ["stores"]


def test_silver_and_gold_totals_match(sources):
    tx, pr, st, cu = sources
    silver = build_silver(tx, cu, pr, st)
    assert silver.count() == 30
    silver_total = round(sum(r.total_amount for r in silver.collect()), 2)
    gold_total = round(sum(r.total_sales_amount for r in build_gold_daily_sales(silver).collect()), 2)
    cust_total = round(sum(r.total_spend for r in build_gold_customer_summary(silver).collect()), 2)
    assert silver_total == gold_total == cust_total


def test_customer_summary_one_row_per_customer(sources):
    tx, pr, st, cu = sources
    summary = build_gold_customer_summary(build_silver(tx, cu, pr, st))
    assert summary.count() == summary.select("customer_id").distinct().count()
