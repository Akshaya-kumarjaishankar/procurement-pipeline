"""Export: one file with the clean table, for programs outside Databricks."""

import shutil
from pathlib import Path

from pyspark.sql import DataFrame


def export_one_file(table: DataFrame, target: str) -> None:
    """Save the table as one Parquet file. Spark normally writes a folder with many files."""
    parts = Path(f"{target}.parts")
    # Always the same order, so two exports of the same data can be compared.
    ordered = table.coalesce(1).sortWithinPartitions(*table.columns)
    ordered.write.mode("overwrite").parquet(str(parts))
    files = list(parts.glob("*.parquet"))
    if len(files) != 1:
        raise RuntimeError(f"Expected one Parquet file, found {len(files)}.")
    shutil.copyfile(files[0], target)
    shutil.rmtree(parts)
