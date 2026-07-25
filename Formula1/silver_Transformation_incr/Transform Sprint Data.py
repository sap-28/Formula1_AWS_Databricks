# Databricks notebook source
# MAGIC %md
# MAGIC %md
# MAGIC ## Transform Results Data

# COMMAND ----------

# MAGIC %run "../00-common/Environment-config"

# COMMAND ----------

# MAGIC %run "../00-common/silver-helpers-incr"

# COMMAND ----------

dbutils.widgets.text("p_batch_id", "")
v_batch_id = dbutils.widgets.get("p_batch_id")

# COMMAND ----------

from pyspark.sql import functions as F

bronze_table = f"{catalog_name}.{bronze_schema}.sprints"
silver_table = f"{catalog_name}.{silver_schema}.sprints"


# COMMAND ----------

# MAGIC %md
# MAGIC  Read only this batch's data from the bronze table

# COMMAND ----------

sprint_df = (
    spark.table(bronze_table)
    .filter(F.col("batch_id") == v_batch_id)
)

# COMMAND ----------

# MAGIC %md
# MAGIC  Select required columns (drop url, keep batch_id + metadata)

# COMMAND ----------

sprint_selected_df = sprint_df.select(
    F.col("date"),
    F.col("raceName"),
    F.col("round"),
    F.col("season"),
    F.col("constructorId"),
    F.col("driverId"),
    F.col("grid"),
    F.col("laps"),
    F.col("number"),
    F.col("points"),
    F.col("position"),
    F.col("positionText"),
    F.col("status"),
    F.col("ingestion_timestamp"),
    F.col("source_file"),
    F.col("batch_id")
)


# COMMAND ----------

# MAGIC %md
# MAGIC Standardize column names to snake_case

# COMMAND ----------

sprint_renamed_df = sprint_selected_df.withColumnsRenamed({
    "raceName": "race_name",
    "driverId": "driver_id",
    "constructorId": "constructor_id",
    "positionText": "position_text",
    "positionOrder": "position_order",
    "date" : "race_date",
    "number" : "car_number",
    
})


# COMMAND ----------

display(sprint_renamed_df)

# COMMAND ----------

# MAGIC %md
# MAGIC Remove records with a null business key Composite key: season, round, constructor_id, driver_id

# COMMAND ----------

sprint_valid_df = sprint_renamed_df.filter(
      F.col("season").isNotNull()
    & F.col("round").isNotNull()
    & F.col("constructor_id").isNotNull()
    & F.col("driver_id").isNotNull()
)

# COMMAND ----------

# MAGIC %md
# MAGIC Remove duplicate records on the composite key

# COMMAND ----------

sprint_distinct_df = sprint_valid_df.dropDuplicates(
    ["season", "round", "constructor_id", "driver_id"]
)

# COMMAND ----------

display(sprint_df.count() - sprint_valid_df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC Transform values of column natinality to Title case

# COMMAND ----------

sprint_final_df =  sprint_valid_df.withColumn("race_name",F.initcap(F.col("race_name")))

# COMMAND ----------

# MAGIC %md
# MAGIC Write the transformed data to silver using the shared helper function

# COMMAND ----------

write_to_silver(
    input_df=sprint_final_df,
    target_table=silver_table,
    merge_condition="""
        t.season = s.season AND
        t.round = s.round AND
        t.constructor_id = s.constructor_id AND
        t.driver_id = s.driver_id
    """,
    columns_to_update=[
        "race_date",
        "race_name",
        "grid",
        "laps",
        "car_number",
        "points",
        "position",
        "position_text",
        "status",
        "ingestion_timestamp",
        "source_file",
        "batch_id"
    ]
)
