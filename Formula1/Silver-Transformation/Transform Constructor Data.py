# Databricks notebook source
# MAGIC %md
# MAGIC ## Transform Constructor Data 

# COMMAND ----------

# MAGIC %run ../00-common/Environment-config

# COMMAND ----------

# MAGIC %run ../00-common/bronze-helpers

# COMMAND ----------

bronze_table = f"{catalog_name}.{bronze_schema}.constructor"
silver_table = f"{catalog_name}.{silver_schema}.constructor"

# COMMAND ----------

# MAGIC %md
# MAGIC #### Read bronze Constructor table
# MAGIC
# MAGIC

# COMMAND ----------

constructors_df = spark.table(bronze_table)

# COMMAND ----------

# MAGIC %md
# MAGIC Drop the columns not required (url)

# COMMAND ----------

constructors_dropped_df = constructors_df.drop("url")

# COMMAND ----------

# MAGIC %md
# MAGIC Standardize column names to snake_case

# COMMAND ----------

constructors_renamed_df = (constructors_dropped_df
    .withColumnRenamed("constructorId", "constructor_id")
    .withColumnRenamed("name", "constructor_name")
)

# COMMAND ----------

# MAGIC %md
# MAGIC Remove duplicate records (future-proofing, keyed on primary key)

# COMMAND ----------

constructors_deduped_df = constructors_renamed_df.dropDuplicates(["constructor_id"])

# COMMAND ----------

# MAGIC %md
# MAGIC Transform nationality to title case

# COMMAND ----------

constructors_final_df = constructors_deduped_df.withColumn(
    "nationality", F.initcap(F.col("nationality"))
)


# COMMAND ----------

# MAGIC %md
# MAGIC Write to silver table

# COMMAND ----------

constructors_final_df.write.mode("overwrite").saveAsTable(silver_table)

# COMMAND ----------

display(spark.table(silver_table))
