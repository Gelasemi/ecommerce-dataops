
import pytest

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType

from pipelines.silver_corrected import (
    clean_and_type,
    inspect_quality,
)


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("Olist-Silver-Tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


def test_clean_strings_and_convert_integers(spark):
    schema = StructType([
        StructField("quantity", StringType(), True),
        StructField("description", StringType(), True),
    ])

    data = [
        (" 12 ", "  article A  "),
        ("", "   "),
        ("abc", "article B"),
        (None, None),
    ]

    df = spark.createDataFrame(data, schema)

    result, invalid = clean_and_type(
        df,
        {"quantity": "int"},
    )

    rows = result.collect()

    assert rows[0]["quantity"] == 12
    assert rows[0]["description"] == "article A"

    assert rows[1]["quantity"] is None
    assert rows[1]["description"] is None

    assert rows[2]["quantity"] is None
    assert rows[3]["quantity"] is None

    assert invalid["quantity"] == 1


def test_convert_timestamps(spark):
    schema = StructType([
        StructField("event_date", StringType(), True),
    ])

    data = [
        ("2024-01-02 03:04:05",),
        ("date_invalide",),
        (None,),
    ]

    df = spark.createDataFrame(data, schema)

    result, invalid = clean_and_type(
        df,
        {"event_date": "timestamp"},
    )

    rows = result.collect()

    assert rows[0]["event_date"] is not None
    assert rows[1]["event_date"] is None
    assert rows[2]["event_date"] is None

    assert invalid["event_date"] == 1


def test_missing_column_raises_value_error(spark):
    df = spark.createDataFrame(
        [("A",)],
        ["product_id"],
    )

    with pytest.raises(ValueError, match="Colonne absente"):
        clean_and_type(df, {"missing_column": "int"})


def test_inspect_quality_counts_nulls_and_duplicate_groups(spark):
    data = [
        ("A", "10"),
        ("A", "20"),
        ("B", "30"),
        (None, "40"),
    ]

    df = spark.createDataFrame(
        data,
        ["order_id", "amount"],
    )

    result = inspect_quality(df, ["order_id"])

    assert result["row_count"] == 4
    assert result["null_key_rows"] == 1
    assert result["duplicate_key_groups"] == 1


def test_inspect_quality_without_keys(spark):
    df = spark.createDataFrame(
        [("A",), ("B",), ("C",)],
        ["category"],
    )

    result = inspect_quality(df, [])

    assert result["row_count"] == 3
    assert result["null_key_rows"] == 0
    assert result["duplicate_key_groups"] == 0
