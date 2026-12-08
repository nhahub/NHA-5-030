# Databricks notebook source
ahmed api code 

# COMMAND ----------


# Spark session is already available as `spark` in Databricks notebooks
spark

# Create a simple DataFrame
df = spark.createDataFrame(
    [(1, "Ahmed", "Cairo"), (2, "Sara", "Giza"), (3, "Omar", "Alexandria")],
    ["id", "name", "city"]
)

df.show()
print(f"Session: {spark.sparkContext.appName}, Rows: {df.count()}")

# COMMAND ----------

df.show()

# COMMAND ----------

df.write.mode('append').format('delta').saveAsTable('energytracker.bronze_data.test')  ## Delta format