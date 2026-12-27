"""Where the data lives in Databricks: catalog.schema.table."""

SCHEMA = "workspace.procurement"
RAW_FILE = "/Volumes/workspace/procurement/raw/sf_purchase_orders_2026.csv"

BRONZE = f"{SCHEMA}.bronze_purchase_orders"
SILVER = f"{SCHEMA}.silver_purchase_orders"
QUALITY = f"{SCHEMA}.quality_results"
GOLD = f"{SCHEMA}.gold_supplier_kpis"

EXPORT_FILE = "/Volumes/workspace/procurement/raw/purchase_orders_2026.parquet"
