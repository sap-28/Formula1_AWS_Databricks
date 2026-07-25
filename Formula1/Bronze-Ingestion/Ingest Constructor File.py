# Databricks notebook source
# MAGIC %md
# MAGIC ##  Ingest Constructor.json file
# MAGIC #### 1.Read the file using spark dataframe reader API
# MAGIC #### 2.Add Metadata Columns
# MAGIC - #### Source File
# MAGIC - #### Ingestion Timestamp
# MAGIC #### 3.Write to bronze delta table

# COMMAND ----------

# MAGIC %run ../00-common/Environment-config

# COMMAND ----------

# MAGIC %run ../00-common/bronze-helpers

# COMMAND ----------

source_file = f"{landing_folder_path}/constructors.json"
table_name  = f"{catalog_name}.{bronze_schema}.constructor"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read the json file using the dataframe reader API

# COMMAND ----------

# Define the Schema
constructors_schema = """
    constructorId String,
    name STRING,
    nationality STRING,
    url STRING
"""

# COMMAND ----------

constructors_df = (
    spark.read
    .format("json")
    .schema(constructors_schema)
    .option("mode", "FAILFAST")
    .load(source_file)
)

# COMMAND ----------

display(constructors_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add Metadata Columns
# MAGIC ### - source File
# MAGIC ### - Ingestion Timestamp

# COMMAND ----------

constructors_final_df = add_ingestion_metadata(constructors_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Bronze delta table

# COMMAND ----------

constructors_final_df.write.mode("overwrite").format("delta").saveAsTable(table_name)
