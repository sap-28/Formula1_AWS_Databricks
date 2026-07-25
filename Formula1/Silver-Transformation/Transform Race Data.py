# Databricks notebook source
# MAGIC %md
# MAGIC ## Transform Races Data 

# COMMAND ----------

# MAGIC %run ../00-common/Environment-config

# COMMAND ----------

# MAGIC %run ../00-common/bronze-helpers

# COMMAND ----------

bronze_table = f"{catalog_name}.{bronze_schema}.races"
silver_table = f"{catalog_name}.{silver_schema}.races"

# COMMAND ----------

# MAGIC %md Read data from the bronze races table

# COMMAND ----------

races_df = spark.read.table(bronze_table)

# COMMAND ----------

# MAGIC %md
# MAGIC Keep only the columns required columns

# COMMAND ----------

races_selected_df = races_df.select(
    F.col("season"),
    F.col("round"),
    F.col("racename"),
    F.col("date"),
    F.col("circuitId"),
    F.col("ingestion_timestamp"),
    F.col("source_file")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Standardize column names to snake_case
# MAGIC

# COMMAND ----------

#### Standardize column names to snake_case (`racename` -> `race_name`,`circuitId` -> `circuit_id`, `date` -> `race_date`)
races_renamed_df = races_selected_df.withColumnsRenamed({
    "racename": "race_name",
    "circuitId": "circuit_id",
    "date": "race_date"
})

# COMMAND ----------

# MAGIC %md Remove duplicates using the **composite key** (`season`, `round`)

# COMMAND ----------

## Standardize column names to snake_case (`racename` -> `race_name`,`circuitId` -> `circuit_id`, `date` -> `race_date`)
print(f"Record count before dedup: {races_renamed_df.count()}")

# COMMAND ----------

races_distinct_df = races_renamed_df.dropDuplicates(["season", "round"])

# COMMAND ----------

print(f"Record count after dedup: {races_distinct_df.count()}")


# COMMAND ----------

# MAGIC %md
# MAGIC ### Convert race_name to title case

# COMMAND ----------

races_final_df = races_distinct_df.withColumn(
    "race_name", F.initcap(F.col("race_name"))
)

# COMMAND ----------

display(races_final_df)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Write the transformed data to the silver layer

# COMMAND ----------

races_final_df.write.mode("overwrite").format("delta").saveAsTable(silver_table)
