"""Quality checks: some stop the pipeline, others only warn."""

from dataclasses import dataclass
from typing import Literal

from pyspark.sql import DataFrame

MIN_LINES = 500_000  # The year has about 539,000 lines. Far fewer means a broken download.


@dataclass(frozen=True)
class Check:
    name: str
    passed: bool
    found: str
    if_it_fails: Literal["stop", "warn"]


def run_checks(raw: DataFrame, silver: DataFrame, min_lines: int = MIN_LINES) -> list[Check]:
    """Compare the clean table with the raw data and count what is missing."""
    # Exact copies are left out, because silver removes those on purpose.
    source = raw.distinct().selectExpr(
        "count(DISTINCT purchase_order) AS orders",
        "sum(try_cast(encumbered_amount AS DECIMAL(18, 2))) AS amount",
    ).first()
    found = silver.selectExpr(
        "count(*) AS lines",
        "count(DISTINCT po_number) AS orders",
        "sum(ordered_amount) AS amount",
        "count_if(po_number IS NULL OR po_number = '') AS no_order_number",
        "count_if(department IS NULL OR department = '') AS no_department",
        "count_if(supplier = 'UNKNOWN') AS no_supplier",
        "count_if(order_date NOT BETWEEN make_date(fiscal_year - 1, 7, 1) "
        "AND make_date(fiscal_year, 6, 30)) AS date_outside_year",
        "count_if(order_date IS NULL) AS no_date",
        "count_if(quantity IS NULL) AS no_quantity",
        "count_if(ordered_amount < 0) AS negative_amount",
    ).first()

    def none(name: str, column: str) -> Check:
        return Check(name, found[column] == 0, str(found[column]), "stop")

    def less_than(limit: int, name: str, column: str) -> Check:
        percent = round(100 * found[column] / max(found["lines"], 1), 2)
        return Check(f"Less than {limit}% {name}", percent < limit, f"{percent}%", "warn")

    return [
        Check(f"At least {min_lines:,} lines", found["lines"] >= min_lines,
              str(found["lines"]), "stop"),
        Check("Same number of orders as the raw data", found["orders"] == source["orders"],
              str(found["orders"]), "stop"),
        Check("Same total amount as the raw data", found["amount"] == source["amount"],
              str(found["amount"]), "stop"),
        none("Every line has an order number", "no_order_number"),
        none("Every line has a department", "no_department"),
        none("Every line has a supplier", "no_supplier"),
        none("No date outside the fiscal year", "date_outside_year"),
        less_than(1, "without a date", "no_date"),
        less_than(10, "without a quantity", "no_quantity"),
        less_than(1, "negative amounts", "negative_amount"),
    ]


def stop_if_failed(checks: list[Check]) -> None:
    """Raise an error when a stopping check failed, so no wrong number reaches the results."""
    failed = [check.name for check in checks if check.if_it_fails == "stop" and not check.passed]
    if failed:
        raise ValueError(f"Pipeline stopped. Failed checks: {', '.join(failed)}")
