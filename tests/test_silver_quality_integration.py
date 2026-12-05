import pytest

from pyspark.sql import SparkSession

from pipelines.silver_corrected import inspect_table_quality


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("Silver-Quality-Integration-Tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


def test_silver_quality_valid_primary_key(spark):
    dataframe = spark.createDataFrame(
        [("O1",), ("O2",)],
        ["order_id"],
    )

    quality, validation = inspect_table_quality(
        dataframe,
        "orders",
        ["order_id"],
    )

    assert quality["row_count"] == 2
    assert quality["null_key_rows"] == 0
    assert quality["duplicate_key_groups"] == 0
    assert quality["primary_key_status"] == "SUCCESS"
    assert validation["status"] == "SUCCESS"


def test_silver_quality_null_primary_key(spark):
    dataframe = spark.createDataFrame(
        [("O1",), (None,)],
        ["order_id"],
    )

    quality, validation = inspect_table_quality(
        dataframe,
        "orders",
        ["order_id"],
    )

    assert quality["row_count"] == 2
    assert quality["null_key_rows"] == 1
    assert quality["primary_key_status"] == "FAILED"
    assert validation["status"] == "FAILED"


def test_silver_quality_duplicate_primary_key(spark):
    dataframe = spark.createDataFrame(
        [("O1",), ("O1",), ("O2",)],
        ["order_id"],
    )

    quality, validation = inspect_table_quality(
        dataframe,
        "orders",
        ["order_id"],
    )

    assert quality["row_count"] == 3
    assert quality["duplicate_key_groups"] == 1
    assert quality["primary_key_status"] == "FAILED"
    assert validation["status"] == "FAILED"


def test_silver_quality_without_primary_key(spark):
    dataframe = spark.createDataFrame(
        [("100",), ("200",)],
        ["zip_code_prefix"],
    )

    quality, validation = inspect_table_quality(
        dataframe,
        "geolocation",
        [],
    )

    assert quality["row_count"] == 2
    assert quality["null_key_rows"] == 0
    assert quality["duplicate_key_groups"] == 0
    assert quality["primary_key_status"] == "NOT_APPLICABLE"
    assert validation is None
