# Databricks notebook source
# MAGIC %md
# MAGIC ##  Ingest Race.csv file
# MAGIC ### 1.Read the file using spark dataframe reader API
# MAGIC ### 2.Add Metadata Columns
# MAGIC - ###     Source File
# MAGIC - ###     Ingestion Timestamp
# MAGIC ### 3.Write to bronze delta table

# COMMAND ----------

# MAGIC %run ../00-common/Environment-config

# COMMAND ----------

# MAGIC %run ../00-common/bronze-helpers

# COMMAND ----------

source_file = f"{landing_folder_path}/races.csv"
table_name  = f"{catalog_name}.{bronze_schema}.races"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read the csv file using the dataframe reader API

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DateType

races_schema = StructType([
    StructField("season", IntegerType()),
    StructField("round", IntegerType()),
    StructField("url", StringType()),
    StructField("racename", StringType()),
    StructField("date", DateType()),
    StructField("circuitId", StringType())
])

# COMMAND ----------

races_df = (spark.read
    .format("csv")
    .option("header", True)
    .schema(races_schema)
    .load("/Volumes/formula1/landing/files/races.csv")
)

# COMMAND ----------

display(races_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add Metadata Columns
# MAGIC ### - source File
# MAGIC ### - Ingestion Timestamp

# COMMAND ----------

from pyspark.sql import functions as F

races_final_df = add_ingestion_metadata(races_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Bronze delta table

# COMMAND ----------

(races_final_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(table_name))

# COMMAND ----------

# MAGIC %sql
# MAGIC select * 
# MAGIC from formula1.bronze.races;

# COMMAND ----------


