
import pytest
from decimal import Decimal
from pyspark.sql import SparkSession, functions as F


# ============================================================
# FIXTURE SPARK
# ============================================================

@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("Olist-Audit-Tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


# ============================================================
# DONNEES SYNTHETIQUES ET RAPPROCHEMENT FINANCIER
# ============================================================

@pytest.fixture
def reconciliation(spark):

    # Commandes : payment_difference est cohérent
    # avec le recalcul effectué à partir des articles et paiements.
    orders = spark.createDataFrame(
        [
            ("O1", "delivered", Decimal("0.00")),
            ("O2", "delivered", Decimal("-15.00")),
            ("O3", "canceled", Decimal("10.00")),
            ("O4", "delivered", Decimal("10.00")),
            ("O5", "delivered", Decimal("0.00")),
        ],
        [
            "order_id",
            "order_status",
            "payment_difference",
        ],
    )

    # Articles
    items = spark.createDataFrame(
        [
            ("O1", Decimal("100.00"), Decimal("10.00")),
            ("O2", Decimal("50.00"), Decimal("5.00")),
            ("O4", Decimal("100.00"), Decimal("10.00")),
            ("O5", Decimal("100.00"), Decimal("10.00")),
        ],
        [
            "order_id",
            "price",
            "freight_value",
        ],
    ).withColumn(
        "item_total",
        F.col("price") + F.col("freight_value"),
    )

    # Paiements
    payments = spark.createDataFrame(
        [
            ("O1", Decimal("110.00"), "credit_card"),
            ("O2", Decimal("40.00"), "credit_card"),
            ("O3", Decimal("10.00"), "voucher"),
            ("O4", Decimal("120.00"), "credit_card"),
            ("O5", Decimal("110.00"), "debit_card"),
        ],
        [
            "order_id",
            "payment_value",
            "payment_type",
        ],
    )

    # Agrégation indépendante des articles
    items_by_order = (
        items.groupBy("order_id")
        .agg(
            F.count("*").alias("nb_articles"),
            F.sum("price").alias("marchandises"),
            F.sum("freight_value").alias("transport"),
            F.sum("item_total").alias("articles_transport"),
        )
    )

    # Agrégation indépendante des paiements
    payments_by_order = (
        payments.groupBy("order_id")
        .agg(
            F.count("*").alias("nb_paiements"),
            F.sum("payment_value").alias("total_paye"),
            F.collect_set("payment_type").alias("types_paiement"),
        )
    )

    # Rapprochement des trois sources
    result = (
        orders
        .join(items_by_order, "order_id", "left")
        .join(payments_by_order, "order_id", "left")
        .fillna({
            "nb_articles": 0,
            "nb_paiements": 0,
        })
        .withColumn(
            "marchandises",
            F.coalesce(
                F.col("marchandises"),
                F.lit(Decimal("0.00")),
            ),
        )
        .withColumn(
            "transport",
            F.coalesce(
                F.col("transport"),
                F.lit(Decimal("0.00")),
            ),
        )
        .withColumn(
            "articles_transport",
            F.coalesce(
                F.col("articles_transport"),
                F.lit(Decimal("0.00")),
            ),
        )
        .withColumn(
            "total_paye",
            F.coalesce(
                F.col("total_paye"),
                F.lit(Decimal("0.00")),
            ),
        )
        .withColumn(
            "ecart_calcule",
            F.col("total_paye") - F.col("articles_transport"),
        )
        .withColumn(
            "categorie_anomalie",
            F.when(
                (F.col("nb_articles") > 0) &
                (F.col("nb_paiements") == 0),
                "ARTICLE_SANS_PAIEMENT",
            )
            .when(
                (F.col("nb_articles") == 0) &
                (F.col("nb_paiements") > 0),
                "PAIEMENT_SANS_ARTICLE",
            )
            .when(
                F.col("ecart_calcule") < F.lit(Decimal("-0.01")),
                "PAIEMENT_INFERIEUR",
            )
            .when(
                F.col("ecart_calcule") > F.lit(Decimal("0.01")),
                "PAIEMENT_SUPERIEUR",
            )
            .otherwise("CONFORME"),
        )
    )

    return result


# ============================================================
# TEST 1 : AGREGATION DES ARTICLES
# ============================================================

def test_items_aggregation(reconciliation):

    order = reconciliation.filter(
        F.col("order_id") == "O1"
    ).first()

    assert order["nb_articles"] == 1
    assert order["marchandises"] == Decimal("100.00")
    assert order["transport"] == Decimal("10.00")
    assert order["articles_transport"] == Decimal("110.00")


# ============================================================
# TEST 2 : AGREGATION DES PAIEMENTS
# ============================================================

def test_payment_aggregation(reconciliation):

    order = reconciliation.filter(
        F.col("order_id") == "O1"
    ).first()

    assert order["nb_paiements"] == 1
    assert order["total_paye"] == Decimal("110.00")
    assert order["types_paiement"] == ["credit_card"]


# ============================================================
# TEST 3 : DETECTION DES ANOMALIES
# ============================================================

def test_anomaly_categories(reconciliation):

    categories = {
        row["order_id"]: row["categorie_anomalie"]
        for row in reconciliation.select(
            "order_id",
            "categorie_anomalie",
        ).collect()
    }

    assert categories["O1"] == "CONFORME"
    assert categories["O2"] == "PAIEMENT_INFERIEUR"
    assert categories["O3"] == "PAIEMENT_SANS_ARTICLE"
    assert categories["O4"] == "PAIEMENT_SUPERIEUR"
    assert categories["O5"] == "CONFORME"


# ============================================================
# TEST 4 : CALCUL DE L'ECART FINANCIER
# ============================================================

def test_financial_difference(reconciliation):

    order = reconciliation.filter(
        F.col("order_id") == "O2"
    ).first()

    assert order["articles_transport"] == Decimal("55.00")
    assert order["total_paye"] == Decimal("40.00")
    assert order["ecart_calcule"] == Decimal("-15.00")


# ============================================================
# TEST 5 : COHERENCE AVEC GOLD
# ============================================================

def test_gold_difference_consistency(reconciliation):

    mismatch = reconciliation.filter(
        F.abs(
            F.col("ecart_calcule") -
            F.coalesce(
                F.col("payment_difference"),
                F.lit(Decimal("0.00")),
            )
        ) > F.lit(Decimal("0.01"))
    ).count()

    assert mismatch == 0


# ============================================================
# TEST 6 : COMMANDES SANS ARTICLES OU PAIEMENTS
# ============================================================

def test_missing_items_and_payments(reconciliation):

    order = reconciliation.filter(
        F.col("order_id") == "O3"
    ).first()

    assert order["nb_articles"] == 0
    assert order["nb_paiements"] == 1
    assert order["articles_transport"] == Decimal("0.00")
    assert order["total_paye"] == Decimal("10.00")
    assert order["categorie_anomalie"] == "PAIEMENT_SANS_ARTICLE"
