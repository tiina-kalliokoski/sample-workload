# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "02ccddb0-6ecf-4720-b102-cdc9f5f53d1b",
# META       "default_lakehouse_name": "DemoLakehouse",
# META       "default_lakehouse_workspace_id": "c375d185-909f-45e6-a969-6b5754af74fa",
# META       "known_lakehouses": [
# META         {
# META           "id": "02ccddb0-6ecf-4720-b102-cdc9f5f53d1b"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# Welcome to the Bronze notebook

# 01_Bronze_Load

# Purpose:
# Ingest source data into the Bronze layer of the Medallion Architecture.

# Inputs:
# - Employee Attrition CSV

# Outputs:
# - bronze_employee Delta table

# Pipeline Parameters:
# - RunTimestamp
# - Environment


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

try:
    run_timestamp
except:
    run_timestamp = "manual_execution"

try:
    environment
except:
    environment = "DEV"

print(f"Run Timestamp: {run_timestamp}")
print(f"Environment: {environment}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

df = spark.read.format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load("Files/raw/WA_Fn-UseC_-HR-Employee-Attrition.csv")

display(df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

print(df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import current_timestamp

bronze_df = df.withColumn(
    "LoadDateTime",
    current_timestamp()
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

bronze_df.write \
    .mode("overwrite") \
    .saveAsTable("bronze_employee")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
    spark.sql(
        "SELECT * FROM bronze_employee LIMIT 20"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
