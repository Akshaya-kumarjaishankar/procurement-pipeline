"""Gold: one row per supplier, with the numbers a buyer looks at."""

from pyspark.sql import DataFrame, SparkSession

SUPPLIER_KPIS = """
WITH suppliers AS (
    SELECT
        supplier,
        sum(ordered_amount)             AS ordered_amount,
        count(DISTINCT po_number)       AS orders,
        count(DISTINCT department)      AS departments,
        coalesce(sum(ordered_amount) FILTER (WHERE contract_number IS NOT NULL), 0)
                                        AS contract_amount,
        min(order_date)                 AS first_order,
        max(order_date)                 AS last_order
    FROM {silver}
    GROUP BY supplier
)
SELECT
    rank() OVER (ORDER BY ordered_amount DESC)                       AS supplier_rank,
    supplier,
    ordered_amount,
    round(100 * ordered_amount / sum(ordered_amount) OVER (), 2)     AS percent_of_total,
    orders,
    round(ordered_amount / orders, 2)                                AS average_order,
    departments,
    round(100 * contract_amount / nullif(ordered_amount, 0), 1)      AS percent_under_contract,
    first_order,
    last_order
FROM suppliers
"""


def supplier_kpis(spark: SparkSession, silver: str) -> DataFrame:
    """Calculate the KPIs from the clean table with this name."""
    return spark.sql(SUPPLIER_KPIS.format(silver=silver))
