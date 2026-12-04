from pathlib import Path
from decimal import Decimal
import json
import shutil

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


ROOT = Path.home() / "ecommerce-dataops-storage"
GOLD_PATH = ROOT / "gold"
AUDIT_PATH = ROOT / "audit"
STAGING_PATH = ROOT / ".audit_staging"


def main():
    if not GOLD_PATH.exists():
        raise FileNotFoundError(f"Gold introuvable : {GOLD_PATH}")

    if AUDIT_PATH.exists():
        raise FileExistsError(
            f"Audit existe déjà : {AUDIT_PATH}. "
            "Aucun fichier ne sera écrasé."
        )

    if STAGING_PATH.exists():
        raise FileExistsError(
            f"Staging existe déjà : {STAGING_PATH}"
        )

    spark = (
        SparkSession.builder
        .appName("OlistFinancialAudit")
        .master("local[2]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("\n===== LECTURE GOLD =====")

        orders = spark.read.parquet(
            str(GOLD_PATH / "fact_orders")
        )

        items = spark.read.parquet(
            str(GOLD_PATH / "fact_order_items")
        )

        payments = spark.read.parquet(
            str(GOLD_PATH / "fact_payments")
        )

        # Agrégation indépendante des articles
        items_by_order = (
            items.groupBy("order_id")
            .agg(
                F.count("*").alias("nb_articles"),
                F.sum("price").alias("marchandises"),
                F.sum("freight_value").alias("transport"),
                F.sum("item_total").alias("articles_transport")
            )
        )

        # Agrégation indépendante des paiements
        payments_by_order = (
            payments.groupBy("order_id")
            .agg(
                F.count("*").alias("nb_paiements"),
                F.sum("payment_value").alias("total_paye"),
                F.collect_set("payment_type").alias("types_paiement")
            )
        )

        # Rapprochement sans multiplication des lignes
        reconciliation = (
            orders.select(
                "order_id",
                "order_status",
                "order_purchase_timestamp",
                "payment_difference"
            )
            .join(items_by_order, "order_id", "left")
            .join(payments_by_order, "order_id", "left")
            .fillna({
                "nb_articles": 0,
                "nb_paiements": 0
            })
            .withColumn(
                "marchandises",
                F.coalesce(
                    F.col("marchandises"),
                    F.lit(Decimal("0.00"))
                )
            )
            .withColumn(
                "transport",
                F.coalesce(
                    F.col("transport"),
                    F.lit(Decimal("0.00"))
                )
            )
            .withColumn(
                "articles_transport",
                F.coalesce(
                    F.col("articles_transport"),
                    F.lit(Decimal("0.00"))
                )
            )
            .withColumn(
                "total_paye",
                F.coalesce(
                    F.col("total_paye"),
                    F.lit(Decimal("0.00"))
                )
            )
            .withColumn(
                "ecart_calcule",
                F.col("total_paye") - F.col("articles_transport")
            )
            .withColumn(
                "categorie_anomalie",
                F.when(
                    (F.col("nb_articles") > 0) &
                    (F.col("nb_paiements") == 0),
                    "ARTICLE_SANS_PAIEMENT"
                )
                .when(
                    (F.col("nb_articles") == 0) &
                    (F.col("nb_paiements") > 0),
                    "PAIEMENT_SANS_ARTICLE"
                )
                .when(
                    F.col("ecart_calcule") < F.lit(Decimal("-0.01")),
                    "PAIEMENT_INFERIEUR"
                )
                .when(
                    F.col("ecart_calcule") > F.lit(Decimal("0.01")),
                    "PAIEMENT_SUPERIEUR"
                )
                .otherwise("CONFORME")
            )
        )

        # Les écarts sont conservés avec leur précision décimale.
        anomalies = reconciliation.filter(
            F.col("categorie_anomalie") != "CONFORME"
        )

        without_items = reconciliation.filter(
            (F.col("nb_articles") == 0) &
            (F.col("nb_paiements") > 0)
        )

        without_payments = reconciliation.filter(
            (F.col("nb_articles") > 0) &
            (F.col("nb_paiements") == 0)
        )

        by_category = (
            anomalies.groupBy(
                "categorie_anomalie",
                "order_status"
            )
            .agg(
                F.count("*").alias("commandes"),
                F.sum("ecart_calcule").alias("ecart_total")
            )
            .orderBy(
                "categorie_anomalie",
                "order_status"
            )
        )

        print("\n===== VALIDATION DES RAPPROCHEMENTS =====")

        # Vérification du calcul par rapport à Gold
        mismatch = reconciliation.filter(
            F.abs(
                F.col("ecart_calcule") -
                F.coalesce(
                    F.col("payment_difference"),
                    F.lit(Decimal("0.00"))
                )
            ) > F.lit(Decimal("0.01"))
        ).count()

        if mismatch:
            raise RuntimeError(
                f"{mismatch} commandes présentent un écart "
                "entre le recalcul et payment_difference Gold."
            )

        print("Recalcul des écarts : OK")

        print("\n===== SYNTHESE =====")

        total_orders = reconciliation.count()
        total_anomalies = anomalies.count()
        total_without_items = without_items.count()
        total_without_payments = without_payments.count()

        totals = reconciliation.agg(
            F.sum("marchandises").alias("marchandises"),
            F.sum("transport").alias("transport"),
            F.sum("articles_transport").alias("articles_transport"),
            F.sum("total_paye").alias("total_paye"),
            F.sum("ecart_calcule").alias("ecart_global")
        ).first()

        by_category.show(100, truncate=False)

        print(f"Commandes analysées : {total_orders:,}")
        print(f"Anomalies : {total_anomalies:,}")
        print(f"Sans articles avec paiement : {total_without_items:,}")
        print(f"Avec articles sans paiement : {total_without_payments:,}")

        print("\n===== ECRITURE AUDIT =====")

        STAGING_PATH.mkdir(parents=True)

        outputs = {
            "payment_reconciliation": reconciliation,
            "financial_anomalies": anomalies,
            "orders_without_items": without_items,
            "orders_without_payments": without_payments,
            "anomalies_by_category": by_category
        }

        table_summary = {}

        for name, dataframe in outputs.items():
            count = dataframe.count()

            dataframe.write.mode("errorifexists").parquet(
                str(STAGING_PATH / name)
            )

            table_summary[name] = {
                "row_count": count,
                "columns": dataframe.columns
            }

            print(f"{name}: {count:,} lignes")

        summary = {
            "status": "SUCCESS",
            "source": str(GOLD_PATH),
            "destination": str(AUDIT_PATH),
            "orders_analyzed": total_orders,
            "anomalies": total_anomalies,
            "orders_without_items_with_payment": total_without_items,
            "orders_with_items_without_payment": total_without_payments,
            "financial_totals": {
                key: str(totals[key]) if totals[key] is not None else None
                for key in [
                    "marchandises",
                    "transport",
                    "articles_transport",
                    "total_paye",
                    "ecart_global"
                ]
            },
            "tables": table_summary
        }

        with open(
            STAGING_PATH / "audit_summary.json",
            "w",
            encoding="utf-8"
        ) as file:
            json.dump(
                summary,
                file,
                indent=2,
                ensure_ascii=False
            )

        STAGING_PATH.rename(AUDIT_PATH)

        print("\n===== AUDIT TERMINE AVEC SUCCES =====")
        print(f"Destination : {AUDIT_PATH}")
        print(f"Tables : {len(outputs)}")

    except Exception:
        if STAGING_PATH.exists() and not AUDIT_PATH.exists():
            shutil.rmtree(STAGING_PATH)
            print("Staging temporaire supprimé après échec.")
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
