# Databricks notebook source
# MAGIC %md
# MAGIC # 1. Bronze
# MAGIC Saves the city's file as a table, without changing anything.

# COMMAND ----------

from pipeline.bronze import read_raw
from pipeline.tables import BRONZE, RAW_FILE

read_raw(spark, RAW_FILE).write.mode("overwrite").saveAsTable(BRONZE)
print(f"{spark.table(BRONZE).count():,} rows saved in {BRONZE}")
