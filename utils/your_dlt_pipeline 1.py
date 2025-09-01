from variables import *
from pyspark.sql.functions import col, current_timestamp
import dlt

# -----------------------------------------
# 01 BRONZE: Raw Layer
# -----------------------------------------

# -------------------------------
# bronze_customers
# -------------------------------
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
            .withColumn("customer_id", col("customer_id").cast("int"))
            .withColumn("name", col("name").cast("string"))
            .withColumn("email", col("email").cast("string"))
            .withColumn("address", col("address").cast("string"))
            .withColumn("join_date", col("join_date").cast("timestamp"))
            .withColumn("loyalty_points", col("loyalty_points").cast("int"))
            .withColumn("phone_number", col("phone_number").cast("string"))
            .withColumn("age", col("age").cast("int"))
            .withColumn("gender", col("gender").cast("string"))
            .withColumn("last_update_time", col("last_update_time").cast("timestamp"))
            .withColumn("ingest_timestamp", current_timestamp())
            .withColumn("source_file_path", col("_metadata.file_path"))
    )

# -------------------------------
# bronze_sales
# -------------------------------
@dlt.table(
    name="bronze_sales",
    comment="Raw sales data",
    table_properties={"quality": "bronze"}
)
@dlt.expect_or_fail("transaction_id_not_null", "transaction_id IS NOT NULL")
def bronze_sales():
    return (
        spark.readStream
            .format("delta")
            .load(RAW_SALES_PATH)
            .withColumn("transaction_id", col("transaction_id").cast("int"))
            .withColumn("store_id", col("store_id").cast("int"))
            .withColumn("event_time", col("event_time").cast("timestamp"))
            .withColumn("customer_id", col("customer_id").cast("int"))
            .withColumn("product_id", col("product_id").cast("int"))
            .withColumn("quantity", col("quantity").cast("int"))
            .withColumn("unit_price", col("unit_price").cast("double"))
            .withColumn("total_amount", col("total_amount").cast("double"))
            .withColumn("payment_method", col("payment_method").cast("string"))
            .withColumn("discount_applied", col("discount_applied").cast("double"))
            .withColumn("tax_amount", col("tax_amount").cast("double"))
            .withColumn("ingest_timestamp", current_timestamp())
            .withColumn("source_file_path", col("_metadata.file_path"))
    )

# -------------------------------
# bronze_products
# -------------------------------
@dlt.table(
    name="bronze_products",
    comment="Raw products data",
    table_properties={"quality": "bronze"}
)
@dlt.expect_or_fail("product_id_not_null", "product_id IS NOT NULL")
def bronze_products():
    return (
        spark.readStream
            .format("delta")
            .load(RAW_PRODUCTS_PATH)
            .withColumn("product_id", col("product_id").cast("int"))
            .withColumn("name", col("name").cast("string"))
            .withColumn("category", col("category").cast("string"))
            .withColumn("brand", col("brand").cast("string"))
            .withColumn("price", col("price").cast("double"))
            .withColumn("stock_quantity", col("stock_quantity").cast("int"))
            .withColumn("size", col("size").cast("string"))
            .withColumn("color", col("color").cast("string"))
            .withColumn("description", col("description").cast("string"))
            .withColumn("last_update_time", col("last_update_time").cast("timestamp"))
            .withColumn("ingest_timestamp", current_timestamp())
            .withColumn("source_file_path", col("_metadata.file_path"))
    )

# -------------------------------
# bronze_stores
# -------------------------------
@dlt.table(
    name="bronze_stores",
    comment="Raw stores data",
    table_properties={"quality": "bronze"}
)
@dlt.expect_or_fail("store_id_not_null", "store_id IS NOT NULL")
def bronze_stores():
    return (
        spark.readStream
            .format("delta")
            .load(RAW_STORES_PATH)
            .withColumn("store_id", col("store_id").cast("int"))
            .withColumn("name", col("name").cast("string"))
            .withColumn("address", col("address").cast("string"))
            .withColumn("manager", col("manager").cast("string"))
            .withColumn("open_date", col("open_date").cast("timestamp"))
            .withColumn("status", col("status").cast("string"))
            .withColumn("phone_number", col("phone_number").cast("string"))
            .withColumn("last_update_time", col("last_update_time").cast("timestamp"))
            .withColumn("ingest_timestamp", current_timestamp())
            .withColumn("source_file_path", col("_metadata.file_path"))
    )


#-----------------------------------------------------------------------
#   CLEANED VIEWS
#-----------------------------------------------------------------------

# -------------------------------
# customers_view
# -------------------------------

@dlt.view(
    name="customers_cleaned_stream",
    comment="QC for customers stream"
)
@dlt.expect_or_drop("customer_id_not_null", "customer_id IS NOT NULL")
@dlt.expect("valid_email_format", "email IS NOT NULL OR email LIKE '%@%.%'")
@dlt.expect("valid_age_range", "age BETWEEN 18 AND 100")
@dlt.expect("non_negative_loyalty", "loyalty_points >= 0")
@dlt.expect("valid_gender", "gender IN ('Male', 'Female', 'Other')")
def customers_cleaned_stream():
    return (
        dlt.read_stream("bronze_customers")
            .withColumn("ingested_at", current_timestamp())
    )


# -------------------------------
# products_view
# -------------------------------

@dlt.view(
    name="products_cleaned_stream",
    comment="QC for products stream"
)
@dlt.expect_or_drop("product_id_not_null", "product_id IS NOT NULL")
@dlt.expect_or_drop("valid_price_range", "price > 0 AND price < 10000")
@dlt.expect("non_negative_stock", "stock_quantity >= 0")
@dlt.expect("valid_category", "category IN ('Casual Wear', 'Formal Wear', 'Sportswear', 'Accessories', 'Footwear')")
@dlt.expect("brand_not_null", "brand IS NOT NULL")
def products_cleaned_stream():
    return (
        dlt.read_stream("bronze_products")
            .withColumn("ingested_at", current_timestamp())
    )

# -------------------------------
# stores_view
# -------------------------------
from pyspark.sql.functions import when

@dlt.view(
    name="stores_cleaned_stream",
    comment="QC for stores stream"
)
@dlt.expect_or_drop("store_id_not_null", "store_id IS NOT NULL")
@dlt.expect("manager_not_null", "manager IS NOT NULL")
@dlt.expect("valid_status", "status IN ('Open', 'Under Renovation')")
def stores_cleaned_stream():
    return (
        dlt.read_stream("bronze_stores")
            .withColumn("manager", when(col("manager").isNull(), "Unknown").otherwise(col("manager")))
            .withColumn("ingested_at", current_timestamp())
    )


#--------------------------------------------------------------
#   sales_view
#--------------------------------------------------------------

from pyspark.sql.functions import to_date

@dlt.view(
    name="sales_cleaned_stream",
    comment="QC for sales stream (fact)"
)
@dlt.expect("valid_payment_method", "payment_method IN ('Cash', 'Credit Card', 'Debit Card', 'Mobile Pay', 'Gift Card')")
@dlt.expect("non_negative_discount", "discount_applied >= 0")
def sales_cleaned_stream():
    return (
        dlt.read_stream("bronze_sales")
            .withWatermark("event_time", "10 minutes")
            .withColumn("date", to_date(col("event_time")))
            .withColumn("ingested_at", current_timestamp())
    )

#--------------------------------------------------------------
#   SILVER TEST
#--------------------------------------------------------------

# @dlt.table(
#     name="02_silver.silver_test",
#     comment="Cleaned customers data",
#     table_properties={"quality": "silver"}
# )
# def silver_customers():
#     return dlt.readStream("customers_cleaned_stream")


# -----------------------------------------
# 02 SILVER: SCD2 Dimension Tables
# -----------------------------------------


# silver_customers(SCD2)
dlt.create_streaming_table("02_silver.silver_customers")
dlt.create_auto_cdc_flow(
    target="02_silver.silver_customers",
    source="customers_cleaned_stream",
    keys=["customer_id"],
    sequence_by="last_update_time",
    track_history_column_list=["name", "email", "address", "phone_number", "gender"],
    except_column_list=["ingest_timestamp", "source_file_path"],
    stored_as_scd_type=2
)



# silver_products (SCD2)
dlt.create_streaming_table("02_silver.silver_products")
dlt.create_auto_cdc_flow(
    target="02_silver.silver_products",
    source="products_cleaned_stream",
    keys=["product_id"],
    sequence_by="last_update_time",
    track_history_column_list=["name", "category", "brand", "price", "description", "color", "size"],
    except_column_list=["ingest_timestamp", "source_file_path"],
    stored_as_scd_type=2
)

# silver_stores (SCD2)
dlt.create_streaming_table("02_silver.silver_stores")
dlt.create_auto_cdc_flow(
    target="02_silver.silver_stores",
    source="stores_cleaned_stream",
    keys=["store_id"],
    sequence_by="last_update_time",
    track_history_column_list=["name", "address", "manager", "status"],
    except_column_list=["ingest_timestamp", "source_file_path"],
    stored_as_scd_type=2
)


#-------------------------------------------------------------------------------------
# Creating Materialized Fact Tables
#-------------------------------------------------------------------------------------


#-------------------------------------------------------------------------------------
# silver_sales_transactions -- valid sales transactions
#-------------------------------------------------------------------------------------
@dlt.table(
    name="02_silver.silver_sales_transactions",
    comment="Filtered and cleaned valid sales transactions",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("non_negative_discount", "discount_applied >= 0")
@dlt.expect_or_drop("store_id_not_null", "store_id IS NOT NULL")
@dlt.expect_or_drop("customer_id_not_null", "customer_id IS NOT NULL")
@dlt.expect_or_drop("product_id_not_null", "product_id IS NOT NULL")
def silver_sales_transactions():
    return (
        dlt.read_stream("sales_cleaned_stream")
            .filter(col("quantity") > 0)
    )



#---------------------------------------------------------------------------------
# silver_returns_transactions -- returns are tracked separately and accurately
#---------------------------------------------------------------------------------

from pyspark.sql.functions import abs as sql_abs

@dlt.table(
    name="02_silver.silver_returns_transactions",
    comment="Processed and cleaned returns transactions",
    table_properties={"quality": "silver"}
)
@dlt.expect_or_drop("non_negative_discount", "discount_applied >= 0")
@dlt.expect_or_drop("store_id_not_null", "store_id IS NOT NULL")
@dlt.expect_or_drop("customer_id_not_null", "customer_id IS NOT NULL")
@dlt.expect_or_drop("product_id_not_null", "product_id IS NOT NULL")
def silver_returns_transactions():
    return (
        dlt.read_stream("sales_cleaned_stream")
            .filter(col("quantity") < 0)
            .withColumn("returned_quantity", sql_abs(col("quantity")))
            .withColumn("returned_amount", sql_abs(col("total_amount")))
            .drop("quantity", "total_amount")
    )



# -----------------------------------------------------
# CURRENT DATA VIEWS
# -----------------------------------------------------

# -----------------------------------------------------
# Task 14: silver_customers_current
# -----------------------------------------------------
@dlt.view(
    name="silver_customers_current",
    comment="Current records from silver_customers with historical fields removed"
)
def silver_customers_current():
    return (
        dlt.read("02_silver.silver_customers")
            .filter(col("__END_AT").isNull())
            .drop("__START_AT", "__END_AT")
    )


# -----------------------------------------------------
# Task 15: silver_products_current
# -----------------------------------------------------
@dlt.view(
    name="silver_products_current",
    comment="Current records from silver_products with historical fields removed"
)
def silver_products_current():
    return (
        dlt.read("02_silver.silver_products")
            .filter(col("__END_AT").isNull())
            .drop("__START_AT", "__END_AT")
    )


# -----------------------------------------------------
# Task 16: silver_stores_current
# -----------------------------------------------------
@dlt.view(
    name="silver_stores_current",
    comment="Current records from silver_stores with historical fields removed"
)
def silver_stores_current():
    return (
        dlt.read("02_silver.silver_stores")
            .filter(col("__END_AT").isNull())
            .drop("__START_AT", "__END_AT")
    )














# -----------------------------------------------------
# Task 17: 03_gold.denormalized_sales_facts
# -----------------------------------------------------
import dlt
from pyspark.sql.functions import col
import dlt
from pyspark.sql.functions import col

@dlt.table(
    name="03_gold.denormalized_sales_facts",
    comment="Sales transactions enriched with current customer, product, and store attributes",
    table_properties={"quality": "gold"}
)
def denormalized_sales_facts():
    #read from silver table
    sales_df = dlt.read_stream("02_silver.silver_sales_transactions")

    # static lookup tables
    customers_df = dlt.read("silver_customers_current").drop("__START_AT", "__END_AT").alias("customers")
    products_df = dlt.read("silver_products_current").drop("__START_AT", "__END_AT").alias("products")
    stores_df = dlt.read("silver_stores_current").drop("__START_AT", "__END_AT").alias("stores")

    # joining all tables
    joined_df = (
        sales_df.alias("sales")
        .join(stores_df, col("sales.store_id") == col("stores.store_id"), "left")
        .join(customers_df, col("sales.customer_id") == col("customers.customer_id"), "left")
        .join(products_df, col("sales.product_id") == col("products.product_id"), "left")
    )

    # final select columns
    return joined_df.select(
        col("sales.transaction_id"),
        col("sales.event_time"),
        col("sales.customer_id"),
        col("customers.name").alias("customer_name"),
        col("customers.email").alias("customer_email"),
        col("sales.product_id"),
        col("products.name").alias("product_name"),
        col("products.category").alias("product_category"),
        col("sales.store_id"),
        col("stores.name").alias("store_name"),
        col("sales.quantity"),
        col("products.price"),
        (col("sales.quantity") * col("products.price")).alias("total_amount")
    )


# -----------------------------------------------------
# Task 18: 03_gold.gold_daily_sales_by_store
# -----------------------------------------------------


@dlt.table(
    name="03_gold.gold_daily_sales_by_store",
    comment="Daily aggregated sales metrics per store",
    table_properties={"quality": "gold"}
)
def gold_daily_sales_by_store():
    from pyspark.sql.functions import window, col, count, sum, countDistinct, round, to_date

    df = dlt.read("03_gold.denormalized_sales_facts")

    return (
        df.groupBy(
            window("event_time", "1 day"),
            "store_id",
            "store_name"
        )
        .agg(
            round(sum("total_amount"), 2).alias("total_revenue"),
            count("transaction_id").alias("total_transactions"),
            sum("quantity").alias("total_items_sold"),
            countDistinct("customer_id").alias("unique_customers")
        )
        .select(
            to_date(col("window.start")).alias("sale_date"),
            col("store_id"),
            col("store_name"),
            "total_revenue",
            "total_transactions",
            "total_items_sold",
            "unique_customers"
        )
    )


# -----------------------------------------------------
# Task 19: 03_gold.gold_product_performance
# -----------------------------------------------------


@dlt.table(
    name="03_gold.gold_product_performance",
    comment="Aggregated product performance metrics",
    table_properties={"quality": "gold"}
)
def gold_product_performance():
    from pyspark.sql.functions import col, round, count, sum

    df = dlt.read("03_gold.denormalized_sales_facts")

    return (
        df.groupBy("product_id", "product_name", "product_category")
        .agg(
            round(sum("total_amount"), 2).alias("total_revenue"),
            round(sum("quantity"), 2).alias("total_quantity_sold"),
            count("transaction_id").alias("total_orders")
        )
    )


# -----------------------------------------------------
# Task 19: 03_gold.gold_customer_lifetime_value
# -----------------------------------------------------

@dlt.table(
    name="03_gold.gold_customer_lifetime_value",
    comment="Customer lifetime value metrics",
    table_properties={"quality": "gold"}
)
def gold_customer_lifetime_value():
    from pyspark.sql.functions import col, round, countDistinct, min, max, avg, to_date,sum

    df = dlt.read("03_gold.denormalized_sales_facts")

    return (
        df.groupBy("customer_id", "customer_name")
        .agg(
            round(sum(col("total_amount").cast("double")), 2).alias("total_spend"),
            countDistinct("transaction_id").alias("total_orders"),
            to_date(min("event_time")).alias("first_purchase_date"),
            to_date(max("event_time")).alias("last_purchase_date"),
            round(avg("total_amount"), 2).alias("avg_order_value")
        )
    )

