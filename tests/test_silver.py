"""Check the cleaning rules one by one."""

from datetime import date
from decimal import Decimal

import pytest

from pipeline.silver import clean


def test_text_becomes_dates_and_numbers(make_raw) -> None:
    row = clean(make_raw({})).first()
    assert row["order_date"] == date(2025, 7, 10)
    assert row["fiscal_year"] == 2026
    assert row["ordered_amount"] == Decimal("10.50")
    assert row["quantity"] == 5
    assert row["department"] == "Public Library"


@pytest.mark.parametrize(
    ("original", "expected"),
    [
        ("Acme, Inc.", "ACME"),
        ("ACME CO., LLC", "ACME"),
        ("A.B.C. Corp", "ABC"),
        ("O'Brien & Sons Ltd", "OBRIEN & SONS"),
        ("Costco", "COSTCO"),  # "CO" inside a word is kept.
        ("LLC", "LLC"),  # A name that is only an ending is kept.
        ("", "UNKNOWN"),
        (None, "UNKNOWN"),
    ],
)
def test_supplier_names(make_raw, original: str | None, expected: str) -> None:
    row = clean(make_raw({"vendor_name": original})).first()
    assert (row["supplier"], row["supplier_original"]) == (expected, original)


def test_missing_values_become_empty(make_raw) -> None:
    row = clean(
        make_raw({
            "po_dt": "not a date", "encumbered_quantity": "0", "agreement_no": " ",
            "commodity_title": None,
        })
    ).first()
    assert row["order_date"] is None
    assert row["quantity"] is None  # 0 means "not recorded".
    assert row["contract_number"] is None
    assert row["item"] == "Not specified"


def test_exact_copies_and_lines_without_an_amount_are_removed(make_raw) -> None:
    raw = make_raw({}, {}, {"purchase_order_line": "2"}, {"encumbered_amount": "abc"})
    assert clean(raw).count() == 2
