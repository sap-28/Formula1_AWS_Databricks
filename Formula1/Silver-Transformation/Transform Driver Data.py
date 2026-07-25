# Databricks notebook source
# MAGIC %md
# MAGIC ## Transform Driver Data 

# COMMAND ----------

# MAGIC %run ../00-common/Environment-config

# COMMAND ----------

# MAGIC %run ../00-common/bronze-helpers

# COMMAND ----------

bronze_table = f"{catalog_name}.{bronze_schema}.drivers"
silver_table = f"{catalog_name}.{silver_schema}.drivers"

# COMMAND ----------

# MAGIC %md
# MAGIC #### Read bronze Drivers table
# MAGIC
# MAGIC

# COMMAND ----------

drivers_df = spark.read.table(bronze_table)

# COMMAND ----------

# MAGIC %md #### Drop the url column

# COMMAND ----------

drivers_df = drivers_df.drop("url")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Standardize column names to snake_case
# MAGIC

# COMMAND ----------

from pyspark.sql import functions as F
drivers_renamed_df = drivers_df.withColumnsRenamed({
    "driverId": "driver_id",
    "dateOfBirth": "date_of_birth"
})


# COMMAND ----------

display(drivers_renamed_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Concatenate given name + family name into driver_name

# COMMAND ----------

drivers_concatenated_df = (
    drivers_renamed_df
    .withColumn(
        "driver_name",
        F.initcap(
            F.concat_ws(" ", F.col("name.givenName"), F.col("name.familyName"))
        )
    )
    .drop("name")
)

# COMMAND ----------

# MAGIC %md 
# MAGIC #### Remove duplicate records

# COMMAND ----------

drivers_distinct_df = drivers_concatenated_df.dropDuplicates(["driver_id"])

# COMMAND ----------

display(drivers_distinct_df)

# COMMAND ----------

# MAGIC %md Transform nationality to title case

# COMMAND ----------

drivers_final_df = drivers_distinct_df.withColumn(
    "nationality", F.initcap(F.col("nationality"))
)

# COMMAND ----------

display(drivers_final_df)

# COMMAND ----------

# MAGIC %md
# MAGIC  Write the transformed data to the silver drivers table

# COMMAND ----------

drivers_final_df.write.mode("overwrite").format("delta").saveAsTable(silver_table)


# COMMAND ----------


display(spark.table(silver_table))
