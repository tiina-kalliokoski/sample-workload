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

# Welcome to the bronze level notebook



# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.table("bronze_source_data")

display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df.printSchema()

display(df.describe())


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
