# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "2"
# ///
# MAGIC %md
# MAGIC ##  Ingest Circuit.csv file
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

source_file = f"{landing_folder_path}/circuits.csv"
table_name  = f"{catalog_name}.{bronze_schema}.circuits"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read the csv file using the dataframe reader API

# COMMAND ----------

# DBTITLE 1,Cell 3
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType

circuits_schema = StructType([
    StructField("circuitId", StringType()),
    StructField("url", StringType()),
    StructField("circuitName", StringType()),
    StructField("lat", DoubleType()),
    StructField("long", DoubleType()),
    StructField("location", StringType()),
    StructField("country", StringType())
])


# COMMAND ----------

circuits_df = (spark.read
    .format("csv")
    .option("header", True)
    .schema(circuits_schema)
    .load(source_file)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add Metadata Columns
# MAGIC ### - source File
# MAGIC ### - Ingestion Timestamp

# COMMAND ----------

from pyspark.sql import functions as F

circuits_final_df = add_ingestion_metadata(circuits_df)

# COMMAND ----------

# Verify the result
display(circuits_final_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Bronze delta table

# COMMAND ----------

circuits_final_df.write.mode("overwrite").format("delta").saveAsTable(table_name)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from formula1.bronze.circuits;
