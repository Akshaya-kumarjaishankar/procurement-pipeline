# Databricks notebook source
# MAGIC %md
# MAGIC # 3. Quality checks
# MAGIC Stops the pipeline when the clean table looks wrong. Every run is kept in a table.

# COMMAND ----------

from pyspark.sql import functions as F

from pipeline.quality import run_checks, stop_if_failed
from pipeline.tables import BRONZE, QUALITY, SILVER

checks = run_checks(spark.table(BRONZE), spark.table(SILVER))
results = spark.createDataFrame(
    [(check.name, check.passed, check.found, check.if_it_fails) for check in checks],
    "check_name STRING, passed BOOLEAN, found STRING, if_it_fails STRING",
)
results.withColumn("checked_at", F.current_timestamp()).write.mode("append").saveAsTable(QUALITY)
results.show(truncate=False)

stop_if_failed(checks)
print("All stopping checks passed.")
