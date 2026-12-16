# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
spark.read.table("kavach_exam.bronze.customers").columns

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from kavach_exam.bronze.garages limit 10

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from kavach_exam.bronze.policies

# COMMAND ----------



# COMMAND ----------



