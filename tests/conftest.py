"""One small Spark for all tests, with the same strict rules as Databricks."""

from collections.abc import Iterator

import pytest
from pyspark.sql import DataFrame, SparkSession

COLUMNS = (
    "fiscal_year", "po_dt", "purchase_order", "purchase_order_line", "agreement_no",
    "agreement_title", "purchasing_department", "purchasing_department_title",
    "commodity_code", "commodity_title", "vendor_name", "encumbered_quantity",
    "encumbered_amount",
)
GOOD_LINE = {
    "fiscal_year": "2026", "po_dt": "2025-07-10T00:00:00.000", "purchase_order": "0001",
    "purchase_order_line": "1", "agreement_no": "1000", "agreement_title": "Paper",
    "purchasing_department": "LIB", "purchasing_department_title": "LIB Public Library",
    "commodity_code": "61500", "commodity_title": "Office paper", "vendor_name": "Acme, Inc.",
    "encumbered_quantity": "5", "encumbered_amount": "10.50",
}


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    session = (
        SparkSession.builder.master("local[1]")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def make_raw(spark: SparkSession):
    """Make raw lines. Give only the values that differ from a good line."""

    def make(*changes: dict[str, str | None]) -> DataFrame:
        rows = [tuple({**GOOD_LINE, **change}[column] for column in COLUMNS) for change in changes]
        return spark.createDataFrame(rows, ", ".join(f"{column} STRING" for column in COLUMNS))

    return make
