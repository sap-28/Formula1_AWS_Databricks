# Databricks notebook source
# MAGIC %md
# MAGIC ## Ingest Result.json files
# MAGIC #### 1.Read the file using spark dataframe reader API
# MAGIC #### 2.Add Metadata Columns
# MAGIC - #### Source File
# MAGIC - #### Ingestion Timestamp
# MAGIC #### 3.Write to bronze delta table

# COMMAND ----------

# MAGIC %run ../00-common/Environment-config

# COMMAND ----------

# MAGIC %run ../00-common/bronze-helpers-incr

# COMMAND ----------

# MAGIC %run ../00-common/bronze-helpers

# COMMAND ----------

dbutils.widgets.text("p_batch_id", "")
v_batch_id = dbutils.widgets.get("p_batch_id")


# COMMAND ----------

# print(v_batch_id)

# COMMAND ----------

source_file = f"{incr_landing_folder_path}/{v_batch_id}/results"
table_name  = f"{catalog_name}.{bronze_schema}.results"

# COMMAND ----------

print(source_file)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Read the json file using the dataframe reader API

# COMMAND ----------


from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DateType,FloatType
)

results_schema = StructType([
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

# Note: source_file is now a FOLDER path, not a single file.
# Spark's DataFrame Reader automatically reads and combines all files
# inside the folder into a single DataFrame.
results_df = (
    spark.read
    .format("json")
    .schema(results_schema)
    .option("mode", "FAILFAST")
    .load(source_file)
)


# COMMAND ----------

display(results_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Add Metadata Columns
# MAGIC ### - source File
# MAGIC ### - Ingestion Timestamp

# COMMAND ----------

results_final_df = add_ingestion_metadata(results_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Bronze delta table

# COMMAND ----------

#results_final_df.write.mode("overwrite").format("delta").saveAsTable#(table_name)


# COMMAND ----------

# DBTITLE 1,Write results to bronze table
write_to_bronze(
    input_df=results_final_df,
    target_name=table_name,
    batch_id=v_batch_id
)

# COMMAND ----------

display(spark.table(table_name))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT batch_id, COUNT(*) 
# MAGIC FROM formula1.bronze.results
# MAGIC GROUP BY batch_id
# MAGIC ORDER BY batch_id;
