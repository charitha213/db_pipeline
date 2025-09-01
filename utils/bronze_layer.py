# Databricks notebook source
import dlt
from pyspark.sql.functions import col, current_timestamp

RAW_CUSTOMERS_PATH = "/Volumes/apparel_store/00_landing/streaming/customers"

@dlt.table(
    name="bronze_customers",
    comment="Raw customers data from landing zone",
    table_properties={"quality": "bronze"}
)
@dlt.expect_or_fail("customer_id_not_null", "customer_id IS NOT NULL")
def bronze_customers():
    return (
        spark.readStream
            .format("delta")
            .load(RAW_CUSTOMERS_PATH)
            .withColumn("ingest_timestamp", current_timestamp())
            .withColumn("source_file_path", col("_metadata.file_path"))
    )

