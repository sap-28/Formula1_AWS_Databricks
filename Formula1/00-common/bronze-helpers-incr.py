# Databricks notebook source
from pyspark.sql import functions as F
def write_to_bronze(input_df, target_name, batch_id):
    
    final_df = input_df.withColumn("batch_id", F.lit(batch_id))
    (
        final_df.write
        .mode("overwrite")
        .format("delta")
        .partitionBy("batch_id")
        .option("replaceWhere", f"batch_id = '{batch_id}'")
        .saveAsTable(target_name)
    )
