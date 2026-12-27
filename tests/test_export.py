"""Check that the exported file holds exactly the same data."""

from pathlib import Path

from pyspark.sql import SparkSession

from pipeline.export import export_one_file
from pipeline.silver import clean


def test_export_is_one_file_with_the_same_data(
    spark: SparkSession, make_raw, tmp_path: Path
) -> None:
    lines = ({"purchase_order": str(number), "po_dt": None} for number in range(20))
    silver = clean(make_raw(*lines)).repartition(4)
    target = tmp_path / "orders.parquet"
    export_one_file(silver, str(target))
    export_one_file(silver, str(target))  # A second run replaces the file.

    assert [file.name for file in tmp_path.iterdir() if file.suffix != ".crc"] == ["orders.parquet"]
    exported = spark.read.parquet(str(target))
    assert exported.dtypes == silver.dtypes  # Same column names and types.
    assert sorted(exported.collect()) == sorted(silver.collect())
