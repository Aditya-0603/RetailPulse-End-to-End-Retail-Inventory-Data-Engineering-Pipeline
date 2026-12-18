# Databricks notebook source

from pyspark.sql.functions import (
    col, sum, count, when, round
)

# 1. Read Silver table
silver_df = spark.table(
    "workspace.retail_inventory_kafka.silver_inventory_events"
)

# 2. Aggregate inventory events by product
gold_df = (
    silver_df
    .groupBy("product_id", "category")
    .agg(
        count("*").alias("total_events"),

        sum(
            when(col("event_type") == "SALE", col("quantity"))
            .otherwise(0)
        ).alias("total_sold_quantity"),

        sum(
            when(col("event_type") == "RETURN", col("quantity"))
            .otherwise(0)
        ).alias("total_returned_quantity"),

        round(
            sum(
                when(
                    col("event_type") == "SALE",
                    col("quantity") * col("unit_price")
                ).otherwise(0)
            ), 2
        ).alias("total_sales_value")
    )
)

# 3. Save to existing Gold table
gold_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable(
        "workspace.retail_inventory_kafka.gold_inventory_summary"
    )

# 4. Verify
print("Gold product records:", gold_df.count())
display(gold_df.orderBy("product_id"))


# COMMAND ----------

