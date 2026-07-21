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

# Welcome to the Gold notebook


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

display(spark.sql("SHOW TABLES"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

silver_df = spark.table("silver_employee")

display(silver_df)

#sama asia voidaan tehdä näin: gold_source_df = spark.table("silver_employee")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql.functions import count, sum, avg

gold_department = (
    silver_df
    .groupBy("Department")
    .agg(
        count("*").alias("Headcount"),
        sum("AttritionFlag").alias("AttritionCount"),
        avg("AttritionFlag").alias("AttritionRate")
    )
)

display(gold_department)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

#tallennus:
gold_department.write \
    .mode("overwrite") \
    .saveAsTable("gold_department_metrics")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_jobrole = (
    silver_df
    .groupBy("JobRole")
    .agg(
        count("*").alias("Headcount"),
        sum("AttritionFlag").alias("AttritionCount"),
        avg("AttritionFlag").alias("AttritionRate"),
        avg("MonthlyIncome").alias("AverageSalary")
    )
)





display(gold_jobrole)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_jobrole.write \
    .mode("overwrite") \
    .saveAsTable("gold_jobrole_metrics")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_tenure = (
    silver_df
    .groupBy("TenureGroup")
    .agg(
        count("*").alias("Headcount"),
        sum("AttritionFlag").alias("AttritionCount"),
        avg("AttritionFlag").alias("AttritionRate")
    )
)

display(gold_tenure)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_tenure.write \
    .mode("overwrite") \
    .saveAsTable("gold_tenure_metrics")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_overtime = (
    silver_df
    .groupBy("OverTime")
    .agg(
        count("*").alias("Headcount"),
        sum("AttritionFlag").alias("AttritionCount"),
        avg("AttritionFlag").alias("AttritionRate")
    )
)

display(gold_overtime)


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_overtime.write \
    .mode("overwrite") \
    .saveAsTable("gold_overtime_metrics")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_salary = (
    silver_df
    .groupBy("SalaryBand")
    .agg(
        count("*").alias("Headcount"),
        sum("AttritionFlag").alias("AttritionCount"),
        avg("AttritionFlag").alias("AttritionRate")
    )
)

display(gold_salary)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_salary.write \
    .mode("overwrite") \
    .saveAsTable("gold_salary_metrics")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_age = (
    silver_df
    .groupBy("AgeGroup")
    .agg(
        count("*").alias("Headcount"),
        sum("AttritionFlag").alias("AttritionCount"),
        avg("AttritionFlag").alias("AttritionRate")
    )
)

display(gold_age)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

gold_age.write \
    .mode("overwrite") \
    .saveAsTable("gold_age_metrics")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(spark.sql("SHOW TABLES"))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

display(
    spark.sql("""
    SELECT *
    FROM gold_department_metrics
    ORDER BY AttritionRate DESC
    """)
)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
