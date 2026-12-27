"""Bronze: the raw data, unchanged."""

from pyspark.sql import DataFrame, SparkSession


def read_raw(spark: SparkSession, path: str) -> DataFrame:
    """Read the CSV file. Every column stays text, so nothing is changed or guessed."""
    return spark.read.csv(path, header=True, multiLine=True, escape='"')
