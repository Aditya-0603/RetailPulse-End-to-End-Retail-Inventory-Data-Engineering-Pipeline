# Databricks notebook source

from pyspark.sql.functions import (
    split, col, current_timestamp
)

# --------------------------------------------------
# 1. Existing Kafka Connect TXT files in S3
# --------------------------------------------------

source_path = (
    "s3://retail-inventory-data-2026/"
    "databricks/inventory_events/inventory-events/"
)

# --------------------------------------------------
# 2. Auto Loader schema and checkpoint locations
# Use a fresh checkpoint because the Bronze table
# was deleted. Preserve the previous checkpoint.
# --------------------------------------------------

schema_path = (
    "/Volumes/workspace/retail_inventory_kafka/"
    "autoloader_state/schema"
)

checkpoint_path = (
    "/Volumes/workspace/retail_inventory_kafka/"
    "autoloader_state/checkpoint_rebuild_01"
)

# --------------------------------------------------
# 3. Read existing TXT files using Auto Loader
# --------------------------------------------------

raw_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "text")
    .option("cloudFiles.schemaLocation", schema_path)
    .option("cloudFiles.includeExistingFiles", "true")
    .option("pathGlobFilter", "*.text")
    .load(source_path)
)

# --------------------------------------------------
# 4. Split each TXT record into inventory columns
# --------------------------------------------------

inventory_stream = raw_stream.select(
    split(col("value"), ",").alias("fields"),
    col("value").alias("raw_record"),
    col("_metadata.file_path").alias("source_file")
).select(
    col("fields")[0].alias("event_id"),
    col("fields")[1].alias("product_id"),
    col("fields")[2].alias("category"),
    col("fields")[3].alias("store_id"),
    col("fields")[4].alias("warehouse_id"),
    col("fields")[5].alias("event_type"),
    col("fields")[6].alias("quantity"),
    col("fields")[7].alias("unit_price"),
    col("fields")[8].alias("event_timestamp"),
    col("raw_record"),
    col("source_file")
).withColumn(
    "ingestion_timestamp", current_timestamp()
)

# --------------------------------------------------
# 5. Write to the original Bronze Delta table
# --------------------------------------------------

bronze_query = (
    inventory_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .toTable(
        "workspace.retail_inventory_kafka.bronze_inventory_events"
    )
)

bronze_query.awaitTermination()

# --------------------------------------------------
# 6. Verify Bronze records
# --------------------------------------------------

bronze_df = spark.table(
    "workspace.retail_inventory_kafka.bronze_inventory_events"
)

print("Bronze record count:", bronze_df.count())

display(bronze_df.limit(10))


# COMMAND ----------

bronze_df = spark.table(
    "workspace.retail_inventory_kafka.bronze_inventory_events"
)

print("Total Bronze records:", bronze_df.count())

print("Distinct event IDs:", 
      bronze_df.select("event_id").distinct().count())

display(bronze_df.groupBy("source_file").count())

# COMMAND ----------

