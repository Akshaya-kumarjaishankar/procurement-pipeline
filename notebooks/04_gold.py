# Databricks notebook source
# MAGIC %md
# MAGIC # 4. Gold
# MAGIC Calculates the supplier KPIs with SQL. The query is in `pipeline/gold.py`.

# COMMAND ----------

from pipeline.gold import supplier_kpis
from pipeline.tables import GOLD, SILVER

supplier_kpis(spark, SILVER).write.mode("overwrite").saveAsTable(GOLD)

# COMMAND ----------

total = "sum(ordered_amount) AS total"
before = spark.table(SILVER).selectExpr(total).first()["total"]
after = spark.table(GOLD).selectExpr(total).first()["total"]
if before != after:
    raise ValueError(f"The KPI table adds up to {after}, but the clean table to {before}.")

spark.table(GOLD).orderBy("supplier_rank").limit(10).show(truncate=30)
