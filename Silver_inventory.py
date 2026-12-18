# Databricks notebook source

from pyspark.sql.functions import (
    col, lit, trim, upper, to_timestamp, count
)
from pyspark.sql.types import IntegerType, DecimalType

BRONZE_TABLE = "workspace.retail_inventory_kafka.bronze_inventory_events"
SILVER_TABLE = "workspace.retail_inventory_kafka.silver_inventory_events"

VALID_EVENT_TYPES = ("SALE", "RETURN", "RESTOCK")

# 1. Read Bronze table
bronze_raw = spark.table(BRONZE_TABLE)

bronze_df = bronze_raw.select(
    "event_id",
    "product_id",
    "category",
    "store_id",
    "warehouse_id",
    "event_type",
    "quantity",
    "unit_price",
    "event_timestamp",
    col("raw_record") if "raw_record" in bronze_raw.columns
    else lit(None).cast("string").alias("raw_record"),
    "source_file",
    "ingestion_timestamp"
)

print("Bronze records:", bronze_df.count())

# 2. Clean and convert data types
silver_df = (
    bronze_df
    .withColumn("event_id", trim(col("event_id")))
    .withColumn("product_id", trim(col("product_id")))
    .withColumn("category", trim(col("category")))
    .withColumn("store_id", trim(col("store_id")))
    .withColumn("warehouse_id", trim(col("warehouse_id")))
    .withColumn("event_type", upper(trim(col("event_type"))))
    .withColumn("quantity", col("quantity").cast(IntegerType()))
    .withColumn("unit_price", col("unit_price").cast(DecimalType(12, 2)))
    .withColumn(
        "event_timestamp",
        to_timestamp(
            col("event_timestamp"),
            "yyyy-MM-dd'T'HH:mm:ss"
        )
    )
)

# 2b. Drop duplicate event IDs (keep one row per event)
silver_df = silver_df.dropDuplicates(["event_id"])

# 3. Check duplicate event IDs
duplicate_df = (
    silver_df
    .groupBy("event_id")
    .agg(count("*").alias("record_count"))
    .filter(
        (col("record_count") > 1) |
        col("event_id").isNull() |
        (col("event_id") == "")
    )
)

duplicate_count = duplicate_df.count()

if duplicate_count > 0:
    print("DUPLICATE EVENT ID FAILURE")
    print("Duplicate groups found:", duplicate_count)

    display(duplicate_df)

    raise ValueError(
        f"DATA QUALITY FAILURE: Found {duplicate_count} duplicate or invalid event ID groups."
    )

print("Duplicate event ID validation passed.")

# 4. Identify invalid records
invalid_df = silver_df.filter(
    col("event_id").isNull() |
    (col("event_id") == "") |
    col("product_id").isNull() |
    (col("product_id") == "") |
    col("category").isNull() |
    (col("category") == "") |
    col("store_id").isNull() |
    (col("store_id") == "") |
    col("warehouse_id").isNull() |
    (col("warehouse_id") == "") |
    col("event_type").isNull() |
    (~col("event_type").isin(*VALID_EVENT_TYPES)) |
    col("quantity").isNull() |
    (col("quantity") <= 0) |
    col("unit_price").isNull() |
    (col("unit_price") < 0) |
    col("event_timestamp").isNull()
)

invalid_count = invalid_df.count()

# 5. Fail job if invalid records exist
if invalid_count > 0:
    print("INVALID RECORD FAILURE")
    print("Invalid records:", invalid_count)

    display(invalid_df)

    raise ValueError(
        f"DATA QUALITY FAILURE: Found {invalid_count} invalid inventory records."
    )

print("All data quality validations passed.")

# 6. Write to Silver only after all validations pass
silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(SILVER_TABLE)

# 7. Verify Silver
final_silver = spark.table(SILVER_TABLE)

print("Silver records:", final_silver.count())

display(final_silver.limit(10))

print("SILVER JOB COMPLETED SUCCESSFULLY")


# COMMAND ----------

display(
    spark.table("workspace.retail_inventory_kafka.bronze_inventory_events")
    .filter("trim(event_id) = 'EVT1001'")
    .orderBy("ingestion_timestamp")
)