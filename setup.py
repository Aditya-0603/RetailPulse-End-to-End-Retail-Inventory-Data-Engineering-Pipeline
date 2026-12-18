# Databricks notebook source

# Step 1: Define the Kafka S3 bucket
bucket_path = "s3a://retail-inventory-data-2026/"

# Step 2: List files and folders in the bucket
try:
    files = dbutils.fs.ls(bucket_path)

    print("S3 connection successful!")
    print("Bucket contents:")

    for file in files:
        print(file.path, "|", file.size, "bytes")

except Exception as e:
    print("S3 connection failed.")
    print(str(e))


# COMMAND ----------

#Open the topic folder
display(
    dbutils.fs.ls(
        "s3a://retail-inventory-data-2026/databricks/inventory_events/inventory-events/"
    )
)

# COMMAND ----------

#Find the actual data files
display(
    dbutils.fs.ls(
        "s3a://retail-inventory-data-2026/databricks/inventory_events/inventory-events/0/"
    )
)


# COMMAND ----------

# Read the actual inventory records
partition_0_path = "s3a://retail-inventory-data-2026/databricks/inventory_events/inventory-events/0/*.text"

raw_df = spark.read.text(partition_0_path)

display(raw_df.limit(10))


# COMMAND ----------

#Convert Kafka TEXT records into columns
from pyspark.sql.functions import split, col

inventory_df = raw_df.select(
    split(col("value"), ",").alias("fields")
).select(
    col("fields")[0].alias("event_id"),
    col("fields")[1].alias("product_id"),
    col("fields")[2].alias("category"),
    col("fields")[3].alias("store_id"),
    col("fields")[4].alias("warehouse_id"),
    col("fields")[5].alias("event_type"),
    col("fields")[6].alias("quantity"),
    col("fields")[7].alias("unit_price"),
    col("fields")[8].alias("event_timestamp")
)

display(inventory_df.limit(10))

# COMMAND ----------


# Read all Kafka partitions
from pyspark.sql.functions import split, col, current_timestamp

# Read all three Kafka partitions from S3
raw_df = spark.read.text(
    "s3a://retail-inventory-data-2026/databricks/inventory_events/inventory-events/*/*.text"
)

# Split each record into nine columns
inventory_df = raw_df.select(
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

display(inventory_df.limit(10))


# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.retail_inventory_kafka;

# COMMAND ----------

inventory_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        "workspace.retail_inventory_kafka.bronze_inventory_events"
    )

# COMMAND ----------

bronze_df = spark.table(
    "workspace.retail_inventory_kafka.bronze_inventory_events"
)

print("Total Bronze records:", bronze_df.count())

display(bronze_df.limit(10))

# COMMAND ----------

bronze_df.printSchema()

# COMMAND ----------

