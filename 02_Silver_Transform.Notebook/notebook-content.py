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

# Welcome to the Silver notebook!

bronze_df = spark.table("bronze_employee")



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

print(bronze_df.count())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

bronze_df.printSchema()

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

from pyspark.sql.functions import lit
silver_df = (
    silver_df
    .withColumn("pipeline_run_timestamp", lit(run_timestamp))
    .withColumn("environment", lit(environment))
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(silver_df)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import when, col

silver_df = silver_df.withColumn(
    "AttritionFlag",
    when(col("Attrition") == "Yes", 1)
    .otherwise(0)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_df = silver_df.withColumn(
    "SalaryBand",
    when(col("MonthlyIncome") < 5000, "Low")
    .when(col("MonthlyIncome") < 10000, "Medium")
    .otherwise("High")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_df = silver_df.withColumn(
    "TenureGroup",
    when(col("YearsAtCompany") <= 2, "0-2 Years")
    .when(col("YearsAtCompany") <= 5, "3-5 Years")
    .when(col("YearsAtCompany") <= 10, "6-10 Years")
    .otherwise("10+ Years")
)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_df = silver_df.withColumn(
    "AgeGroup",
    when(col("Age") < 30, "Under 30")
    .when(col("Age") < 40, "30-39")
    .when(col("Age") < 50, "40-49")
    .otherwise("50+")
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_df

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_df = silver_df.withColumn(
    "OvertimeFlag",
    when(col("OverTime") == "Yes", 1)
    .otherwise(0)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
    silver_df.select(
        "EmployeeNumber",
        "Attrition",
        "AttritionFlag",
        "SalaryBand",
        "TenureGroup",
        "AgeGroup",
        "OvertimeFlag"
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_df.write \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("silver_employee")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import avg

display(
    silver_df.groupBy("Department")
    .agg(
        avg("AttritionFlag")
        .alias("AttritionRate")
    )
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
