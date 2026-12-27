# Databricks notebook source
# MAGIC %md
# MAGIC # 2. Silver
# MAGIC Cleans dates, amounts and names. The rules are in `pipeline/silver.py`.

# COMMAND ----------

from pipeline.silver import clean
from pipeline.tables import BRONZE, SILVER

clean(spark.table(BRONZE)).write.mode("overwrite").saveAsTable(SILVER)
print(f"{spark.table(SILVER).count():,} rows saved in {SILVER}")
