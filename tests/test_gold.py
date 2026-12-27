"""Check the supplier KPIs on an example small enough to calculate by hand."""

from decimal import Decimal

from pyspark.sql import SparkSession

from pipeline.gold import supplier_kpis
from pipeline.silver import clean


def test_supplier_kpis(spark: SparkSession, make_raw) -> None:
    raw = make_raw(
        {"encumbered_amount": "60"},
        {"encumbered_amount": "10", "purchase_order_line": "2", "agreement_no": ""},
        {"encumbered_amount": "10", "purchase_order": "0002", "vendor_name": "ACME LLC",
         "purchasing_department": "POL", "purchasing_department_title": "POL Police"},
        {"encumbered_amount": "20", "purchase_order": "0003", "vendor_name": "Bolt"},
    )
    clean(raw).createOrReplaceTempView("silver_test")
    first, second = supplier_kpis(spark, "silver_test").orderBy("supplier_rank").collect()

    assert (first["supplier"], first["supplier_rank"]) == ("ACME", 1)
    assert first["ordered_amount"] == 80
    assert first["percent_of_total"] == 80
    assert first["orders"] == 2  # Three lines, but only two orders.
    assert first["average_order"] == 40
    assert first["departments"] == 2
    assert first["percent_under_contract"] == Decimal("87.5")
    assert (second["supplier"], second["ordered_amount"]) == ("BOLT", 20)
