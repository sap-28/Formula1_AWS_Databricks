# Databricks notebook source
# MAGIC %md
# MAGIC ## Ingest Driver.json file
# MAGIC #### 1.Read the file using spark dataframe reader API
# MAGIC #### 2.Define and enforce schema(preserve nested structure)
# MAGIC #### 3.Add Metadata Columns
# MAGIC - #### Source File
# MAGIC - #### Ingestion Timestamp
# MAGIC ####3.Write to bronze delta table

# COMMAND ----------

# MAGIC %run ../00-common/Environment-config

# COMMAND ----------

# MAGIC %run ../00-common/bronze-helpers

# COMMAND ----------

source_file = f"{landing_folder_path}/drivers.json"
table_name  = f"{catalog_name}.{bronze_schema}.drivers"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read the json file using the dataframe reader API

# COMMAND ----------

from pyspark.sql.types import StructType, StructField, StringType, DateType

# Inner schema for the nested "name" struct
name_schema = StructType([
    StructField("givenName", StringType()),
    StructField("familyName", StringType())
])

# Outer schema for the drivers file, referencing name_schema for the nested field
drivers_schema = StructType([
    StructField("driverId", StringType()),
    StructField("name", name_schema),
    StructField("dateOfBirth", DateType()),
     StructField("nationality", StringType()),
    StructField("url", StringType())
])

# COMMAND ----------

drivers_df = (
    spark.read
    .format("json")
    .schema(drivers_schema)
    .option("mode", "FAILFAST")
    .load(source_file)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add Metadata Columns
# MAGIC ### - source File
# MAGIC ### - Ingestion Timestamp

# COMMAND ----------

drivers_final_df = add_ingestion_metadata(drivers_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Bronze delta table

# COMMAND ----------

# DBTITLE 1,Cell 11
drivers_final_df.write.mode("overwrite").format("delta").option("overwriteSchema", "true").saveAsTable(table_name)

# COMMAND ----------

display(spark.table(table_name))

# COMMAND ----------

display(spark.table(table_name))

# COMMAND ----------

display(spark.table(table_name))
