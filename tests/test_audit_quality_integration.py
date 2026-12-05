
import pytest
from pyspark.sql import SparkSession

from quality.validation import (
    validate_primary_key,
    validate_not_null,
    validate_minimum_rows,
    build_quality_report,
)


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("Olist-Audit-Quality-Tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


@pytest.fixture
def audit_tables(spark):
    reconciliation = spark.createDataFrame(
        [
            ("O1", "delivered"),
            ("O2", "canceled"),
        ],
        ["order_id", "order_status"],
    )

    financial_anomalies = spark.createDataFrame(
        [
            ("O2", "canceled"),
        ],
        ["order_id", "order_status"],
    )

    orders_without_items = spark.createDataFrame(
        [],
        "order_id STRING, order_status STRING",
    )

    orders_without_payments = spark.createDataFrame(
        [
            ("O3", "delivered"),
        ],
        ["order_id", "order_status"],
    )

    anomalies_by_category = spark.createDataFrame(
        [
            ("PAIEMENT_INFERIEUR", "canceled"),
        ],
        ["categorie_anomalie", "order_status"],
    )

    return {
        "payment_reconciliation": reconciliation,
        "financial_anomalies": financial_anomalies,
        "orders_without_items": orders_without_items,
        "orders_without_payments": orders_without_payments,
        "anomalies_by_category": anomalies_by_category,
    }


PRIMARY_KEYS = {
    "payment_reconciliation": ["order_id"],
    "financial_anomalies": ["order_id"],
    "orders_without_items": ["order_id"],
    "orders_without_payments": ["order_id"],
    "anomalies_by_category": [
        "categorie_anomalie",
        "order_status",
    ],
}

REQUIRED_COLUMNS = {
    "payment_reconciliation": ["order_id"],
    "financial_anomalies": ["order_id"],
    "orders_without_items": ["order_id"],
    "orders_without_payments": ["order_id"],
    "anomalies_by_category": [
        "categorie_anomalie",
        "order_status",
    ],
}

MINIMUM_ROWS = {
    "payment_reconciliation": 1,
    "financial_anomalies": 0,
    "orders_without_items": 0,
    "orders_without_payments": 0,
    "anomalies_by_category": 0,
}


def test_all_audit_tables_primary_keys(audit_tables):
    for name, dataframe in audit_tables.items():
        result = validate_primary_key(
            dataframe,
            name,
            PRIMARY_KEYS[name],
        )

        assert result["status"] == "SUCCESS"


def test_all_audit_tables_required_columns(audit_tables):
    for name, dataframe in audit_tables.items():
        result = validate_not_null(
            dataframe,
            name,
            REQUIRED_COLUMNS[name],
        )

        assert result["status"] == "SUCCESS"


def test_all_audit_tables_minimum_rows(audit_tables):
    for name, dataframe in audit_tables.items():
        result = validate_minimum_rows(
            dataframe,
            name,
            MINIMUM_ROWS[name],
        )

        assert result["status"] == "SUCCESS"


def test_empty_anomaly_table_is_valid(audit_tables):
    dataframe = audit_tables["orders_without_items"]

    primary_key = validate_primary_key(
        dataframe,
        "orders_without_items",
        ["order_id"],
    )

    not_null = validate_not_null(
        dataframe,
        "orders_without_items",
        ["order_id"],
    )

    minimum = validate_minimum_rows(
        dataframe,
        "orders_without_items",
        0,
    )

    assert primary_key["status"] == "SUCCESS"
    assert not_null["status"] == "SUCCESS"
    assert minimum["status"] == "SUCCESS"


def test_build_audit_quality_report(audit_tables):
    results = []

    for name, dataframe in audit_tables.items():
        results.append(
            validate_primary_key(
                dataframe,
                name,
                PRIMARY_KEYS[name],
            )
        )

        results.append(
            validate_not_null(
                dataframe,
                name,
                REQUIRED_COLUMNS[name],
            )
        )

        results.append(
            validate_minimum_rows(
                dataframe,
                name,
                MINIMUM_ROWS[name],
            )
        )

    report = build_quality_report(
        results,
        project_name="Olist Ecommerce DataOps - Audit",
    )

    assert report["status"] == "SUCCESS"
    assert report["total_checks"] == 15
    assert report["successful_checks"] == 15
    assert report["failed_checks"] == 0
