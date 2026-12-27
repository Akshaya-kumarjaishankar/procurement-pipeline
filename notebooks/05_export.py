# Databricks notebook source
# MAGIC %md
# MAGIC # 5. Export
# MAGIC Saves the clean table as one Parquet file, for the procurement agent.

# COMMAND ----------

from pathlib import Path

from pipeline.export import export_one_file
from pipeline.tables import EXPORT_FILE, SILVER

export_one_file(spark.table(SILVER), EXPORT_FILE)

exported = spark.read.parquet(EXPORT_FILE)
if exported.count() != spark.table(SILVER).count():
    raise ValueError("The exported file does not have the same number of rows as the table.")
print(f"{exported.count():,} rows, {Path(EXPORT_FILE).stat().st_size / 1_000_000:.1f} MB")
