
import pytest

from pyspark.sql import SparkSession

from quality.validation import (
    validate_primary_key,
    validate_not_null,
    validate_minimum_rows,
    validate_foreign_key,
    build_quality_report,
)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("Olist-Quality-Tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


def test_primary_key_valid(spark):
    dataframe = spark.createDataFrame(
        [("O1", 1), ("O2", 2)],
        ["order_id", "amount"],
    )

    result = validate_primary_key(
        dataframe,
        "fact_orders",
        ["order_id"],
    )

    assert result["status"] == "SUCCESS"
    assert result["null_count"] == 0
    assert result["duplicate_groups"] == 0


def test_primary_key_composite_duplicates(spark):
    dataframe = spark.createDataFrame(
        [
            ("O1", 1),
            ("O1", 1),
            ("O1", 2),
        ],
        ["order_id", "order_item_id"],
    )

    result = validate_primary_key(
        dataframe,
        "fact_order_items",
        ["order_id", "order_item_id"],
    )

    assert result["status"] == "FAILED"
    assert result["duplicate_groups"] == 1


def test_primary_key_null_values(spark):
    dataframe = spark.createDataFrame(
        [("O1",), (None,)],
        ["order_id"],
    )

    result = validate_primary_key(
        dataframe,
        "fact_orders",
        ["order_id"],
    )

    assert result["status"] == "FAILED"
    assert result["null_count"] == 1


def test_not_null_validation(spark):
    dataframe = spark.createDataFrame(
        [
            ("O1", "delivered"),
            ("O2", None),
        ],
        ["order_id", "order_status"],
    )

    result = validate_not_null(
        dataframe,
        "fact_orders",
        ["order_id", "order_status"],
    )

    assert result["status"] == "FAILED"
    assert result["null_counts"]["order_id"] == 0
    assert result["null_counts"]["order_status"] == 1


def test_minimum_rows(spark):
    dataframe = spark.createDataFrame(
        [("O1",), ("O2",)],
        ["order_id"],
    )

    result = validate_minimum_rows(
        dataframe,
        "fact_orders",
        minimum_rows=2,
    )

    assert result["status"] == "SUCCESS"
    assert result["actual_rows"] == 2

    failed = validate_minimum_rows(
        dataframe,
        "fact_orders",
        minimum_rows=3,
    )

    assert failed["status"] == "FAILED"


def test_foreign_key_valid(spark):
    customers = spark.createDataFrame(
        [("C1",), ("C2",)],
        ["customer_id"],
    )

    orders = spark.createDataFrame(
        [("C1",), ("C2",)],
        ["customer_id"],
    )

    result = validate_foreign_key(
        orders,
        customers,
        "fact_orders",
        "dim_customers",
        "customer_id",
        "customer_id",
    )

    assert result["status"] == "SUCCESS"
    assert result["orphan_count"] == 0
    assert result["null_count"] == 0


def test_foreign_key_orphan(spark):
    customers = spark.createDataFrame(
        [("C1",)],
        ["customer_id"],
    )

    orders = spark.createDataFrame(
        [("C1",), ("C3",)],
        ["customer_id"],
    )

    result = validate_foreign_key(
        orders,
        customers,
        "fact_orders",
        "dim_customers",
        "customer_id",
        "customer_id",
    )

    assert result["status"] == "FAILED"
    assert result["orphan_count"] == 1


def test_quality_report():
    results = [
        {"check": "primary_key", "status": "SUCCESS"},
        {"check": "not_null", "status": "SUCCESS"},
        {"check": "foreign_key", "status": "FAILED"},
    ]

    report = build_quality_report(results)

    assert report["status"] == "FAILED"
    assert report["total_checks"] == 3
    assert report["successful_checks"] == 2
    assert report["failed_checks"] == 1
    assert len(report["results"]) == 3


def test_quality_report_empty_results():
    with pytest.raises(ValueError):
        build_quality_report([])
