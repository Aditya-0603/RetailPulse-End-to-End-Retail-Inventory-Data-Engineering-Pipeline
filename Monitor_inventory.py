# Databricks notebook source

from pyspark.sql.functions import col, current_timestamp
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType
)

# 1. Read all three layers
bronze_df = spark.table(
    "workspace.retail_inventory_kafka.bronze_inventory_events"
)

silver_df = spark.table(
    "workspace.retail_inventory_kafka.silver_inventory_events"
)

gold_df = spark.table(
    "workspace.retail_inventory_kafka.gold_inventory_summary"
)

# 2. Calculate counts
bronze_count = bronze_df.count()
silver_count = silver_df.count()
gold_count = gold_df.count()

# 3. Check duplicates and null IDs
duplicate_count = (
    bronze_df.groupBy("event_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

null_event_ids = bronze_df.filter(
    col("event_id").isNull()
).count()

# 4. Prepare metrics in the existing table format
metrics = [
    ("Bronze", "total_records", bronze_count),
    ("Silver", "total_records", silver_count),
    ("Gold", "total_records", gold_count),
    ("Bronze", "duplicate_event_ids", duplicate_count),
    ("Bronze", "null_event_ids", null_event_ids),
    ("Pipeline", "bronze_minus_silver", bronze_count - silver_count)
]

schema = StructType([
    StructField("layer", StringType(), True),
    StructField("metric_name", StringType(), True),
    StructField("metric_value", LongType(), True)
])

metrics_df = spark.createDataFrame(metrics, schema)

metrics_df = metrics_df.withColumn(
    "checked_at", current_timestamp()
)

# 5. Append to existing monitoring table
metrics_df.write \
    .format("delta") \
    .mode("append") \
    .saveAsTable(
        "workspace.retail_inventory_kafka.dataops_inventory_quality_metrics"
    )

# 6. Display results
display(metrics_df)


# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.retail_inventory_kafka.dataops_inventory_quality_metrics
# MAGIC ORDER BY checked_at DESC;

# COMMAND ----------

