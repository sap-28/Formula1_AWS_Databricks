# Databricks notebook source
# MAGIC %md
# MAGIC ## Ingest Sprint.json file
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

# MAGIC %run ../00-common/bronze-helpers-incr

# COMMAND ----------

dbutils.widgets.text("p_batch_id", "")
v_batch_id = dbutils.widgets.get("p_batch_id")

# COMMAND ----------

# source_file = f"{landing_folder_path}/sprints"
# table_name  = f"{catalog_name}.{bronze_schema}.sprints"

# COMMAND ----------

source_file = f"{incr_landing_folder_path}/{v_batch_id}/sprints"
table_name  = f"{catalog_name}.{bronze_schema}.sprints"

# COMMAND ----------

print(source_file)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read the json file using the dataframe reader API

# COMMAND ----------


from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DateType,FloatType
)

sprint_schema = StructType([
    StructField("date", DateType()),
    StructField("raceName", StringType()),
    StructField("round", IntegerType()),
    StructField("season", IntegerType()),
    StructField("url",StringType()),
    StructField("constructorId", StringType()),
    StructField("driverId", StringType()),
    StructField("grid", IntegerType()),
    StructField("laps", IntegerType()),
    StructField("number", IntegerType()),
    StructField("points", FloatType()),
    StructField("position", IntegerType()),
    StructField("positionText", StringType()),
    StructField("status", StringType())
])


# COMMAND ----------

sprints_df = (
    spark.read
    .format("json")
    .schema(sprint_schema)
    .option("mode", "FAILFAST")
    .option("multiLine", True)
    .load(source_file)
)

# COMMAND ----------

display(sprints_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add Metadata Columns
# MAGIC ### - source File
# MAGIC ### - Ingestion Timestamp

# COMMAND ----------

sprints_final_df = add_ingestion_metadata(sprints_df)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Bronze delta table

# COMMAND ----------

# sprints_final_df.write.mode("overwrite").format("delta").saveAsTable(table_name)

# COMMAND ----------

write_to_bronze(
    input_df= sprints_final_df,
    target_name=table_name,
    batch_id=v_batch_id
)

# COMMAND ----------

display(spark.table(table_name))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT season,COUNT(*) AS number_of_records
# MAGIC FROM formula1.bronze.sprints
# MAGIC GROUP BY season
# MAGIC ORDER BY season

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT batch_id, COUNT(*) 
# MAGIC FROM formula1.bronze.sprints
# MAGIC GROUP BY batch_id
# MAGIC ORDER BY batch_id;
