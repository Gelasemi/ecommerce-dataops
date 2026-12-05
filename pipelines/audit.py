
from pathlib import Path
from decimal import Decimal
import json
import shutil

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from quality.validation import (
    validate_primary_key,
    validate_not_null,
    validate_minimum_rows,
    build_quality_report,
)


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

        # ====================================================
        # 1. AGREGATION DES ARTICLES
        # ====================================================

        items_by_order = (
            items.groupBy("order_id")
            .agg(
                F.count("*").alias("nb_articles"),
                F.sum("price").alias("marchandises"),
                F.sum("freight_value").alias("transport"),
                F.sum("item_total").alias("articles_transport")
            )
        )

        # ====================================================
        # 2. AGREGATION DES PAIEMENTS
        # ====================================================

        payments_by_order = (
            payments.groupBy("order_id")
            .agg(
                F.count("*").alias("nb_paiements"),
                F.sum("payment_value").alias("total_paye"),
                F.collect_set("payment_type").alias("types_paiement")
            )
        )

        # ====================================================
        # 3. RAPPROCHEMENT FINANCIER
        # ====================================================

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

        # ====================================================
        # 4. IDENTIFICATION DES ANOMALIES
        # ====================================================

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

        # ====================================================
        # 5. VALIDATION DES RAPPROCHEMENTS FINANCIERS
        # ====================================================

        print("\n===== VALIDATION DES RAPPROCHEMENTS =====")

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

        # ====================================================
        # 6. SYNTHESE FINANCIERE
        # ====================================================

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

        # ====================================================
        # 7. TABLES DE SORTIE
        # ====================================================

        outputs = {
            "payment_reconciliation": reconciliation,
            "financial_anomalies": anomalies,
            "orders_without_items": without_items,
            "orders_without_payments": without_payments,
            "anomalies_by_category": by_category
        }

        # ====================================================
        # 8. VALIDATION QUALITY
        # ====================================================

        print("\n===== VALIDATION QUALITY AUDIT =====")

        primary_keys = {
            "payment_reconciliation": ["order_id"],
            "financial_anomalies": ["order_id"],
            "orders_without_items": ["order_id"],
            "orders_without_payments": ["order_id"],
            "anomalies_by_category": [
                "categorie_anomalie",
                "order_status"
            ]
        }

        required_columns = {
            "payment_reconciliation": ["order_id"],
            "financial_anomalies": ["order_id"],
            "orders_without_items": ["order_id"],
            "orders_without_payments": ["order_id"],
            "anomalies_by_category": [
                "categorie_anomalie",
                "order_status"
            ]
        }

        minimum_rows = {
            "payment_reconciliation": 1,
            "financial_anomalies": 0,
            "orders_without_items": 0,
            "orders_without_payments": 0,
            "anomalies_by_category": 0
        }

        validation_results = []

        for name, dataframe in outputs.items():

            print(f"\nContrôle de la table : {name}")

            checks = [
                (
                    "primary_key",
                    lambda: validate_primary_key(
                        dataframe,
                        name,
                        primary_keys[name]
                    )
                ),
                (
                    "not_null",
                    lambda: validate_not_null(
                        dataframe,
                        name,
                        required_columns[name]
                    )
                ),
                (
                    "minimum_rows",
                    lambda: validate_minimum_rows(
                        dataframe,
                        name,
                        minimum_rows[name]
                    )
                )
            ]

            for check_name, check_function in checks:

                try:
                    result = check_function()

                except Exception as error:
                    result = {
                        "table": name,
                        "check": check_name,
                        "status": "FAILED",
                        "error": str(error)
                    }

                validation_results.append(result)

                print(
                    f"{check_name} : {result['status']}"
                )

        quality_report = build_quality_report(
            validation_results,
            project_name="Olist Ecommerce DataOps - Audit"
        )

        print("\n===== RAPPORT QUALITY =====")
        print(f"Statut : {quality_report['status']}")
        print(f"Contrôles : {quality_report['total_checks']}")
        print(f"Réussis : {quality_report['successful_checks']}")
        print(f"Échoués : {quality_report['failed_checks']}")

        if quality_report["status"] != "SUCCESS":
            raise RuntimeError(
                "Validation Quality Audit échouée. "
                f"{quality_report['failed_checks']} contrôle(s) "
                "en échec. Publication annulée."
            )

        # ====================================================
        # 9. ECRITURE AUDIT
        # ====================================================

        print("\n===== ECRITURE AUDIT =====")

        STAGING_PATH.mkdir(parents=True)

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

        # ====================================================
        # 10. RAPPORT QUALITY JSON
        # ====================================================

        with open(
            STAGING_PATH / "quality_report.json",
            "w",
            encoding="utf-8"
        ) as file:

            json.dump(
                quality_report,
                file,
                indent=2,
                ensure_ascii=False
            )

        # ====================================================
        # 11. RAPPORT AUDIT JSON
        # ====================================================

        summary = {
            "status": "SUCCESS",
            "source": str(GOLD_PATH),
            "destination": str(AUDIT_PATH),
            "orders_analyzed": total_orders,
            "anomalies": total_anomalies,
            "orders_without_items_with_payment": total_without_items,
            "orders_with_items_without_payment": total_without_payments,
            "financial_totals": {
                key: (
                    str(totals[key])
                    if totals[key] is not None
                    else None
                )
                for key in [
                    "marchandises",
                    "transport",
                    "articles_transport",
                    "total_paye",
                    "ecart_global"
                ]
            },
            "quality": {
                "status": quality_report["status"],
                "total_checks": quality_report["total_checks"],
                "successful_checks": quality_report["successful_checks"],
                "failed_checks": quality_report["failed_checks"]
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

        # ====================================================
        # 12. PUBLICATION AUDIT
        # ====================================================

        STAGING_PATH.rename(AUDIT_PATH)

        print("\n===== AUDIT TERMINE AVEC SUCCES =====")
        print(f"Destination : {AUDIT_PATH}")
        print(f"Tables : {len(outputs)}")
        print(
            f"Contrôles Quality réussis : "
            f"{quality_report['successful_checks']}/"
            f"{quality_report['total_checks']}"
        )

    except Exception:

        if STAGING_PATH.exists() and not AUDIT_PATH.exists():
            shutil.rmtree(STAGING_PATH)
            print("Staging temporaire supprimé après échec.")

        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
