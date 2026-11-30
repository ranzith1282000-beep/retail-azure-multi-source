# Retail sales pipeline on Azure (multiple sources)

A batch pipeline that brings retail data together from two different sources, cleans it in Azure Databricks and produces reporting tables for sales and customers.

- Transactions, products and stores come from an Azure SQL Database.
- Customers come from a JSON file read over HTTP.

Azure Data Factory copies both sources into the bronze layer of an ADLS Gen2 container as parquet. A Databricks notebook then builds the silver and gold layers as Delta tables.

## Architecture

```
Azure SQL Database                 customers.json (HTTP)
(transactions, products, stores)          |
            \                             /
             Azure Data Factory copy activities
                          |
                          v
           ADLS Gen2  retail/bronze  (parquet)
                          |
                          |  Databricks: clean, validate, join
                          v
           retail/silver  (sales table + quarantine for bad rows)
                          |
                          v
           retail/gold    (daily sales summary, customer summary)
```

## What's in the repo

| Path | Contents |
|---|---|
| `sql/source_tables.sql` | Creates and fills the `products`, `stores` and `transactions` tables in Azure SQL Database. |
| `data/customers.json` | 50 customer records, the second source. ADF reads it over HTTP. |
| `databricks/notebooks/retail_pipeline.py` | The Databricks notebook that runs bronze to silver to gold. |
| `databricks/utils/retail_transformations.py` | Cleaning, validation and aggregation functions used by the notebook. |
| `tests/test_retail.py` | PySpark tests that run the whole transformation on the sample data locally. |

## What the notebook does

Silver layer
1. Casts every column to the right type and keeps one row per customer. The phone number is dropped because nothing downstream needs it.
2. Rejects transactions with a missing key or date, or a quantity of zero or less.
3. Finds transactions whose customer, product or store doesn't exist. An inner join would drop these rows without warning, so they're written to a quarantine folder with the reason.
4. Joins transactions to customers, products and stores and calculates `total_amount` (quantity × price).

Gold layer
- `retail_gold_sales_summary`: quantity, sales, number of transactions and average transaction value by date, product and store
- `retail_gold_customer_summary`: each customer's number of orders, total spend, last purchase date and the category they spend most on

## Changes I made to the tutorial version

- The original notebook mounted storage with the account key typed into the code. I removed the mount and read the key from a Databricks secret scope instead, using `abfss://` paths. Mounts are also a legacy feature and aren't supported with Unity Catalog.
- Moved the storage account and container names into notebook widgets.
- Fixed the bronze customer path, which pointed to a folder named after the original author's GitHub repo.
- Changed `CREATE TABLE` to `CREATE TABLE IF NOT EXISTS` so the notebook can be rerun without failing.
- Added the validation and quarantine step for bad and unmatched transactions.
- Added the customer summary gold table.
- Moved the logic into functions and added tests. Against the sample data, the tests check that all 30 transactions survive the joins and that total sales match across silver and both gold tables.
- Removed an empty `products.json` file. Products come from the SQL database.

## Running it

1. Create an Azure SQL Database and run `sql/source_tables.sql`.
2. Create an ADLS Gen2 account with a `retail` container.
3. In ADF, create one copy activity per SQL table into `bronze/transaction/`, `bronze/product/` and `bronze/store/`, and an HTTP copy activity for `data/customers.json` (use the raw GitHub URL) into `bronze/customer/`. Save all of them as parquet.
4. In Databricks, create a secret scope that holds the storage account key, set the notebook widgets and run `retail_pipeline.py`.

To run the tests locally (needs Java):

```
pip install -r requirements.txt
pytest tests/
```

## Tech used

Azure SQL Database, Azure Data Factory, ADLS Gen2, Azure Databricks, PySpark, Delta Lake, pytest

## Credit

This project started from a YouTube tutorial and its repository, [manish040596/azure-data-engineer---multi-source](https://github.com/manish040596/azure-data-engineer---multi-source). I then made the changes listed above.
