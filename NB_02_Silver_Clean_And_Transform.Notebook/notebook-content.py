# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "1e9d0e95-a897-4a55-9fac-f0db3f32c31f",
# META       "default_lakehouse_name": "HR_sample_for_predictive_modelling",
# META       "default_lakehouse_workspace_id": "c375d185-909f-45e6-a969-6b5754af74fa",
# META       "known_lakehouses": [
# META         {
# META           "id": "1e9d0e95-a897-4a55-9fac-f0db3f32c31f"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Welcome to the Silver notebook

bronze_df = spark.table("bronze_source_data")

display(bronze_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_df = bronze_df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import col

silver_df = (
    silver_df
    .dropDuplicates()
    .na.fill(0)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_df.write.mode("overwrite").saveAsTable(
    "silver_model_data"
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_df = silver_df.withColumn(
    "Age",
    col("Age").cast("integer")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark",
# META   "frozen": true,
# META   "editable": false
# META }
