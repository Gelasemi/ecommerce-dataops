import pytest
from pyspark.sql import SparkSession, functions as F


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("Olist-Gold-Tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_items_aggregation(spark):
    items = spark.createDataFrame(
        [
            ("O1", "P1", "S1", 100.0, 10.0),
            ("O1", "P2", "S1", 50.0, 5.0),
            ("O2", "P3", "S2", 80.0, 8.0),
        ],
        ["order_id", "product_id", "seller_id", "price", "freight_value"],
    )

    result = (
        items.groupBy("order_id")
        .agg(
            F.count("*").alias("item_count"),
            F.sum("price").alias("items_amount"),
            F.sum("freight_value").alias("freight_amount"),
            F.countDistinct("product_id").alias("distinct_products"),
            F.countDistinct("seller_id").alias("distinct_sellers"),
        )
        .withColumn(
            "order_items_total",
            F.col("items_amount") + F.col("freight_amount"),
        )
    )

    order = result.filter(F.col("order_id") == "O1").first()

    assert order["item_count"] == 2
    assert order["items_amount"] == 150.0
    assert order["freight_amount"] == 15.0
    assert order["distinct_products"] == 2
    assert order["distinct_sellers"] == 1
    assert order["order_items_total"] == 165.0


def test_payment_aggregation(spark):
    payments = spark.createDataFrame(
        [
            ("O1", "credit_card", 100.0, 2),
            ("O1", "voucher", 50.0, 1),
        ],
        ["order_id", "payment_type", "payment_value", "payment_installments"],
    )

    result = (
        payments.groupBy("order_id")
        .agg(
            F.count("*").alias("payment_count"),
            F.sum("payment_value").alias("payment_total"),
            F.max("payment_installments").alias("max_payment_installments"),
            F.countDistinct("payment_type").alias("payment_type_count"),
        )
    )

    order = result.first()

    assert order["payment_count"] == 2
    assert order["payment_total"] == 150.0
    assert order["max_payment_installments"] == 2
    assert order["payment_type_count"] == 2


def test_payment_difference(spark):
    orders = spark.createDataFrame(
        [
            ("O1", 165.0, 150.0),
            ("O2", 88.0, 88.0),
        ],
        ["order_id", "order_items_total", "payment_total"],
    )

    result = orders.withColumn(
        "payment_difference",
        F.col("payment_total") - F.col("order_items_total"),
    )

    values = {
        row["order_id"]: row["payment_difference"]
        for row in result.collect()
    }

    assert values["O1"] == -15.0
    assert values["O2"] == 0.0


def test_delivery_calculations(spark):
    orders = spark.createDataFrame(
        [
            ("O1", "2026-01-01", "2026-01-05", "2026-01-04"),
            ("O2", "2026-01-01", "2026-01-07", "2026-01-08"),
            ("O3", "2026-01-01", None, "2026-01-05"),
        ],
        [
            "order_id",
            "order_purchase_timestamp",
            "order_delivered_customer_date",
            "order_estimated_delivery_date",
        ],
    )

    result = (
        orders
        .withColumn(
            "delivery_days",
            F.datediff(
                "order_delivered_customer_date",
                "order_purchase_timestamp",
            ),
        )
        .withColumn(
            "is_delivered",
            F.col("order_delivered_customer_date").isNotNull(),
        )
        .withColumn(
            "is_late",
            F.when(
                F.col("order_delivered_customer_date").isNotNull()
                & F.col("order_estimated_delivery_date").isNotNull(),
                F.col("order_delivered_customer_date")
                > F.col("order_estimated_delivery_date"),
            ).otherwise(None),
        )
    )

    values = {
        row["order_id"]: row
        for row in result.collect()
    }

    assert values["O1"]["delivery_days"] == 4
    assert values["O1"]["is_delivered"] is True
    assert values["O1"]["is_late"] is True
    assert values["O2"]["is_late"] is False
    assert values["O3"]["is_delivered"] is False
    assert values["O3"]["is_late"] is None


def test_primary_key_quality(spark):
    valid = spark.createDataFrame(
        [("O1",), ("O2",), ("O3",)],
        ["order_id"],
    )

    assert valid.filter(F.col("order_id").isNull()).count() == 0

    duplicates = (
        valid.groupBy("order_id")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    assert duplicates == 0
