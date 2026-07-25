# Databricks notebook source
# MAGIC %md
# MAGIC ## Transform Circuit Data

# COMMAND ----------

# MAGIC %run ../00-common/Environment-config

# COMMAND ----------

# MAGIC %run ../00-common/bronze-helpers

# COMMAND ----------

bronze_table = f"{catalog_name}.{bronze_schema}.circuits"
silver_table = f"{catalog_name}.{silver_schema}.circuits"

# COMMAND ----------

# MAGIC %md
# MAGIC #### Read bronze circuit table
# MAGIC
# MAGIC

# COMMAND ----------

circuits_df = spark.read.table(bronze_table)

# COMMAND ----------

# MAGIC %md
# MAGIC #### Keep only the columns required for analytics(drop url column)
# MAGIC

# COMMAND ----------

circuits_selected_df = circuits_df.select(
    F.col("circuitId"),
    F.col("circuitName"),
    F.col("lat"),
    F.col("long"),
    F.col("location"),
    F.col("country").alias("country_name"),
    F.col("ingestion_timestamp"),
    F.col("source_file").alias("source_file_name")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Standardize column names
# MAGIC ##### Rename columns to snake_case (e.g. `circuitId` -> `circuit_id`)
# MAGIC ##### Rename columns to be more meaningful (e.g. `lat` -> `latitude` `lng` -> `longitude`)
# MAGIC

# COMMAND ----------

circuits_renamed_df = circuits_selected_df.withColumnsRenamed({
    "circuitId": "circuit_id",
    "CircuitName": "circuit_name",
    "lat": "latitude",
    "long": "longitude"
})


# COMMAND ----------

# MAGIC %md
# MAGIC ### Handle data quality issues
# MAGIC ##### Some records have a null `circuit_id` (our business key) — these must be removed since they're unusable for joins/downstream modeling
# MAGIC ##### Some records are duplicated — these must be deduplicated to avoid incorrect aggregations later on

# COMMAND ----------

from pyspark.sql import functions as F
circuits_valid_df = circuits_renamed_df.filter(F.col("circuit_id").isNotNull())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Remove duplicate records

# COMMAND ----------

circuits_distinct_df = circuits_valid_df.dropDuplicates(["circuit_id"])

# COMMAND ----------

# MAGIC %md
# MAGIC ### Apply transformations - convert to title case
# MAGIC #### `circuit_name` and `location` are stored in lowercase.

# COMMAND ----------

circuits_final_df = (
    circuits_distinct_df
    .withColumn("circuit_name", F.initcap(F.col("circuit_name")))
    .withColumn("location", F.initcap(F.col("location")))
)


# COMMAND ----------

# MAGIC %md
# MAGIC ### Write the transformed data to the silver layer

# COMMAND ----------

circuits_final_df.write.mode("overwrite").format("delta").saveAsTable(silver_table)


# COMMAND ----------

display(spark.table(silver_table))
