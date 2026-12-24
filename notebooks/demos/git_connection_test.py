# Databricks notebook source
# MAGIC %md
# MAGIC # Basic Databricks execution check
# MAGIC Run this in Databricks using its existing Spark session. It demonstrates
# MAGIC Python and Spark execution; it does not test GitHub connectivity.

# COMMAND ----------

print("Running the Python and Spark demonstration.")
print("Project: Smart City Intelligence Lakehouse")

# COMMAND ----------

display(spark.range(1, 6))  # noqa: F821 -- Databricks provides spark and display.
