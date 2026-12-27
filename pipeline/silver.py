"""Silver: one clean table. One row is one line of a purchase order."""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# Legal endings that make one supplier look like several, e.g. "Acme Inc" and "Acme".
LEGAL_ENDINGS = "INCORPORATED|INC|LLC|LLP|LP|LTD|LIMITED|CORPORATION|CORP|COMPANY|CO"


def empty_to_null(column: Column) -> Column:
    """Remove spaces at both ends. An empty text becomes NULL, which means "unknown"."""
    trimmed = F.trim(column)
    return F.when(trimmed != "", trimmed)


def standard_supplier(name: Column) -> Column:
    """Capitals, no punctuation, no legal ending: "Acme, Inc." becomes "ACME"."""
    text = F.regexp_replace(F.upper(name), "[.']", "")
    text = F.trim(F.regexp_replace(text, "[^A-Z0-9&]+", " "))
    text = F.regexp_replace(text, f"( ({LEGAL_ENDINGS}))+$", "")
    return F.coalesce(empty_to_null(text), empty_to_null(F.upper(name)), F.lit("UNKNOWN"))


def clean(raw: DataFrame) -> DataFrame:
    """Turn the raw text into one clean table. One row is one line of a purchase order."""
    # "LIB Public Library" becomes "Public Library".
    code = F.concat(F.col("purchasing_department"), F.lit(" "))
    title = F.col("purchasing_department_title")
    without_code = F.expr(
        "substring(purchasing_department_title, length(purchasing_department) + 2)"
    )
    return (
        raw.distinct()  # Rows that are identical in every column are removed.
        .select(
            F.trim("purchase_order").alias("po_number"),
            F.trim("purchase_order_line").alias("line_number"),
            F.expr("try_cast(left(po_dt, 10) AS DATE)").alias("order_date"),
            F.expr("try_cast(fiscal_year AS INT)").alias("fiscal_year"),
            F.trim(F.when(title.startswith(code), without_code).otherwise(title))
            .alias("department"),
            standard_supplier(F.col("vendor_name")).alias("supplier"),
            F.trim("vendor_name").alias("supplier_original"),
            F.trim("commodity_code").alias("item_code"),
            F.coalesce(empty_to_null(F.col("commodity_title")), F.lit("Not specified"))
            .alias("item"),
            empty_to_null(F.col("agreement_no")).alias("contract_number"),
            empty_to_null(F.col("agreement_title")).alias("contract_title"),
            # A quantity of 0 means "not recorded".
            F.expr("nullif(try_cast(encumbered_quantity AS DOUBLE), 0)").alias("quantity"),
            F.expr("try_cast(encumbered_amount AS DECIMAL(18, 2))").alias("ordered_amount"),
        )
        .where(F.col("ordered_amount").isNotNull())
    )
