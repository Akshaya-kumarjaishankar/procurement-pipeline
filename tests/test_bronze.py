"""Check that difficult text in the CSV file is read correctly."""

from pathlib import Path

from pyspark.sql import SparkSession

from pipeline.bronze import read_raw


def test_quotes_commas_and_line_breaks_stay_in_one_value(
    spark: SparkSession, tmp_path: Path
) -> None:
    file = tmp_path / "raw.csv"
    file.write_text(
        '"purchase_order","vendor_name"\n"0001","ACME ""BEST"", INC"\n"0002","Line\nBreak LLC"\n',
        encoding="utf-8",
    )
    rows = read_raw(spark, str(file)).orderBy("purchase_order").collect()
    assert [tuple(row) for row in rows] == [
        ("0001", 'ACME "BEST", INC'), ("0002", "Line\nBreak LLC"),
    ]
