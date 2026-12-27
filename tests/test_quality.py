"""Check that bad data stops the pipeline and small gaps only warn."""

import pytest

from pipeline.quality import run_checks, stop_if_failed
from pipeline.silver import clean


def failed_names(raw, silver, min_lines: int = 1) -> set[str]:
    return {check.name for check in run_checks(raw, silver, min_lines) if not check.passed}


def test_good_data_passes(make_raw) -> None:
    raw = make_raw({}, {"purchase_order": "0002"})
    checks = run_checks(raw, clean(raw), min_lines=2)
    assert len(checks) == 10
    assert all(check.passed for check in checks)
    stop_if_failed(checks)


def test_too_few_lines_stops_the_pipeline(make_raw) -> None:
    raw = make_raw({})
    with pytest.raises(ValueError, match="At least 500,000 lines"):
        stop_if_failed(run_checks(raw, clean(raw)))


def test_a_lost_line_is_found(make_raw) -> None:
    raw = make_raw({}, {"purchase_order": "0002", "encumbered_amount": "99"})
    silver = clean(raw).where("po_number = '0001'")
    assert failed_names(raw, silver) == {
        "Same number of orders as the raw data", "Same total amount as the raw data",
    }


@pytest.mark.parametrize(
    ("change", "check"),
    [
        ({"vendor_name": ""}, "Every line has a supplier"),
        ({"purchasing_department": "", "purchasing_department_title": ""},
         "Every line has a department"),
        ({"purchase_order": ""}, "Every line has an order number"),
        ({"po_dt": "2024-01-01T00:00:00.000"}, "No date outside the fiscal year"),
    ],
)
def test_wrong_values_stop_the_pipeline(make_raw, change: dict[str, str], check: str) -> None:
    raw = make_raw(change)
    with pytest.raises(ValueError, match=check):
        stop_if_failed(run_checks(raw, clean(raw), min_lines=1))


def test_missing_dates_only_warn(make_raw) -> None:
    raw = make_raw({"po_dt": None})
    checks = run_checks(raw, clean(raw), min_lines=1)
    assert [check.name for check in checks if not check.passed] == ["Less than 1% without a date"]
    stop_if_failed(checks)
