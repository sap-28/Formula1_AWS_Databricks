# Databricks notebook source
from pyspark.sql import functions as F
from delta.tables import DeltaTable

def write_to_silver(input_df, target_table, merge_condition, columns_to_update):
    """
    Adds created_timestamp / updated_timestamp to the input DataFrame, then
    either creates the silver Delta table (first run) or merges into it:
      - updates matched records for the given columns_to_update
        (created_timestamp is never overwritten)
      - inserts all columns for unmatched (new) records

    Parameters:
        input_df (DataFrame): transformed source DataFrame to write
        target_table (str): fully qualified silver table name
        merge_condition (str): merge join condition, e.g.
                                "t.circuit_id = s.circuit_id"
        columns_to_update (list[str]): column names (as they appear in the
                                        target table) to update on match
    """
    final_df = (
        input_df
        .withColumn("created_timestamp", F.current_timestamp())
        .withColumn("updated_timestamp", F.current_timestamp())
    )

    if not spark.catalog.tableExists(target_table):
        final_df.write.format("delta").saveAsTable(target_table)
    else:
        delta_table = DeltaTable.forName(spark, target_table)

        # Build the update dictionary from the list of columns passed in,
        # mapping each column to its source-side reference, and always
        # refreshing updated_timestamp on a match.
        update_dict = {column: f"s.{column}" for column in columns_to_update}
        update_dict["updated_timestamp"] = "s.updated_timestamp"

        (
            delta_table.alias("t")
            .merge(
                final_df.alias("s"),
                merge_condition
            )
            .whenMatchedUpdate(set=update_dict)
            .whenNotMatchedInsertAll()
            .execute()
        )

