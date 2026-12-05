
from pathlib import Path
import json
import shutil
import sys

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType


# ============================================================
# CONFIGURATION DU PROJET
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parent.parent

if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from quality.validation import (
    validate_primary_key,
    build_quality_report,
)


ROOT = Path.home() / "ecommerce-dataops-storage"

BRONZE_PATH = ROOT / "bronze_corrected"
SILVER_PATH = ROOT / "silver_corrected"
STAGING_PATH = ROOT / ".silver_corrected_staging"

# Rapport indépendant en cas d'échec des validations Quality
FAILURE_REPORT_PATH = ROOT / "silver_quality_failure.json"


# ============================================================
# CONFIGURATION DES TABLES
# ============================================================

TABLES = {
    "olist_customers_dataset": {
        "keys": ["customer_id"],
        "types": {},
    },
    "olist_orders_dataset": {
        "keys": ["order_id"],
        "types": {
            "order_purchase_timestamp": "timestamp",
            "order_approved_at": "timestamp",
            "order_delivered_carrier_date": "timestamp",
            "order_delivered_customer_date": "timestamp",
            "order_estimated_delivery_date": "timestamp",
        },
    },
    "olist_order_items_dataset": {
        "keys": ["order_id", "order_item_id"],
        "types": {
            "order_item_id": "int",
            "shipping_limit_date": "timestamp",
            "price": "decimal(12,2)",
            "freight_value": "decimal(12,2)",
        },
    },
    "olist_order_payments_dataset": {
        "keys": ["order_id", "payment_sequential"],
        "types": {
            "payment_sequential": "int",
            "payment_installments": "int",
            "payment_value": "decimal(12,2)",
        },
    },
    "olist_order_reviews_dataset": {
        "keys": ["review_id", "order_id"],
        "types": {
            "review_score": "int",
            "review_creation_date": "timestamp",
            "review_answer_timestamp": "timestamp",
        },
    },
    "olist_products_dataset": {
        "keys": ["product_id"],
        "types": {
            "product_name_lenght": "int",
            "product_description_lenght": "int",
            "product_photos_qty": "int",
            "product_weight_g": "int",
            "product_length_cm": "int",
            "product_height_cm": "int",
            "product_width_cm": "int",
        },
    },
    "olist_sellers_dataset": {
        "keys": ["seller_id"],
        "types": {},
    },
    "olist_geolocation_dataset": {
        "keys": [],
        "types": {
            "geolocation_lat": "double",
            "geolocation_lng": "double",
        },
    },
    "product_category_name_translation": {
        "keys": ["product_category_name"],
        "types": {},
    },
}


# ============================================================
# NETTOYAGE ET CONVERSION DES TYPES
# ============================================================

def clean_and_type(df, type_map):
    """Nettoie les chaînes et convertit les champs attendus."""

    invalid_counts = {}

    # Nettoyage des chaînes de caractères
    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            name = field.name

            df = df.withColumn(
                name,
                F.when(
                    F.trim(F.col(name)) == "",
                    F.lit(None).cast("string"),
                ).otherwise(F.trim(F.col(name))),
            )

    # Conversion des types
    for column, target_type in type_map.items():

        if column not in df.columns:
            raise ValueError(
                f"Colonne absente : {column}"
            )

        raw = F.col(column)

        if target_type == "timestamp":
            converted = F.to_timestamp(
                raw,
                "yyyy-MM-dd HH:mm:ss",
            )
        else:
            converted = F.expr(
                f"try_cast(`{column}` as {target_type})"
            )

        invalid_condition = (
            raw.isNotNull()
            & (F.trim(raw.cast("string")) != "")
            & converted.isNull()
        )

        invalid_counts[column] = (
            df.filter(invalid_condition).count()
        )

        df = df.withColumn(column, converted)

    return df, invalid_counts


# ============================================================
# VALIDATION ET QUALITE DES DONNEES
# ============================================================

def inspect_table_quality(df, table_name, keys):
    """
    Vérifie les clés primaires avec le module Quality.
    Les tables sans clé primaire conservent uniquement
    leur contrôle de volume.
    """

    row_count = df.count()

    if not keys:
        return {
            "row_count": row_count,
            "null_key_rows": 0,
            "duplicate_key_groups": 0,
            "primary_key_status": "NOT_APPLICABLE",
        }, None

    validation = validate_primary_key(
        dataframe=df,
        table_name=table_name,
        key_columns=keys,
    )

    quality = {
        "row_count": row_count,
        "null_key_rows": validation["null_count"],
        "duplicate_key_groups": validation["duplicate_groups"],
        "primary_key_status": validation["status"],
    }

    return quality, validation


def inspect_quality(df, keys):
    """Interface de compatibilité utilisée par les tests Silver."""
    quality, _ = inspect_table_quality(
        df,
        "silver_validation",
        keys,
    )
    return quality


# ============================================================
# SAUVEGARDE DU RAPPORT D'ECHEC QUALITY
# ============================================================

def save_failure_report(report):
    """
    Sauvegarde le rapport d'échec sans écraser un fichier
    déjà existant.
    """

    try:
        with FAILURE_REPORT_PATH.open(
            "x",
            encoding="utf-8",
        ) as file:

            json.dump(
                report,
                file,
                indent=2,
                ensure_ascii=False,
            )

        print(
            "\nRapport d'échec sauvegardé : "
            f"{FAILURE_REPORT_PATH}"
        )

        return True

    except FileExistsError:

        print(
            "\nATTENTION : un rapport d'échec existe déjà. "
            "Il est conservé sans modification : "
            f"{FAILURE_REPORT_PATH}"
        )

        return False


# ============================================================
# PIPELINE PRINCIPAL SILVER
# ============================================================

def main():

    # --------------------------------------------------------
    # 1. VERIFICATION DES REPERTOIRES
    # --------------------------------------------------------

    if not BRONZE_PATH.exists():
        raise FileNotFoundError(
            f"Bronze introuvable : {BRONZE_PATH}"
        )

    if SILVER_PATH.exists():
        raise FileExistsError(
            f"Silver existe déjà : {SILVER_PATH}. "
            "Aucun écrasement automatique n'est autorisé."
        )

    if STAGING_PATH.exists():
        raise FileExistsError(
            f"Zone temporaire existante : {STAGING_PATH}. "
            "Vérifier son contenu avant toute suppression."
        )

    missing = [
        name
        for name in TABLES
        if not (BRONZE_PATH / name).is_dir()
    ]

    if missing:
        raise FileNotFoundError(
            f"Tables Bronze manquantes : {missing}"
        )

    # --------------------------------------------------------
    # 2. INITIALISATION SPARK
    # --------------------------------------------------------

    spark = (
        SparkSession.builder
        .appName("EcommerceDataOpsSilver")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    # --------------------------------------------------------
    # 3. RAPPORT GLOBAL
    # --------------------------------------------------------

    report = {
        "layer": "silver",
        "source": str(BRONZE_PATH),
        "destination": str(SILVER_PATH),
        "tables": {},
        "data_quality": {},
        "status": "IN_PROGRESS",
    }

    validation_results = []

    try:

        STAGING_PATH.mkdir(parents=True)

        print("\n====================================")
        print("DEMARRAGE DU PIPELINE SILVER")
        print("====================================")

        # ----------------------------------------------------
        # 4. TRAITEMENT DES NEUF TABLES
        # ----------------------------------------------------

        for name, rules in TABLES.items():

            print(f"\nTraitement : {name}")

            source = BRONZE_PATH / name
            destination = STAGING_PATH / name

            # Lecture Bronze
            df = spark.read.parquet(str(source))

            # Nettoyage et conversion
            df, invalid_counts = clean_and_type(
                df,
                rules["types"],
            )

            # Validation qualité
            quality, validation = inspect_table_quality(
                df,
                name,
                rules["keys"],
            )

            if validation is not None:
                validation_results.append(validation)

            # Écriture dans la zone temporaire
            df.write.mode("errorifexists").parquet(
                str(destination)
            )

            # Informations du rapport
            report["tables"][name] = {
                **quality,
                "invalid_conversions": invalid_counts,
                "columns": len(df.columns),
                "primary_key": rules["keys"],
                "deduplication_applied": False,
            }

            print(
                f"OK | lignes={quality['row_count']:,} "
                f"| colonnes={len(df.columns)} "
                f"| clés nulles={quality['null_key_rows']:,} "
                f"| groupes dupliqués="
                f"{quality['duplicate_key_groups']:,} "
                f"| statut clé={quality['primary_key_status']}"
            )

            if invalid_counts:
                print(
                    f"Conversions invalides : {invalid_counts}"
                )

        # ----------------------------------------------------
        # 5. CONSTRUCTION DU RAPPORT QUALITY
        # ----------------------------------------------------

        quality_report = build_quality_report(
            validation_results,
        )

        report["data_quality"] = quality_report

        print("\n====================================")
        print("RESULTAT DES VALIDATIONS QUALITY")
        print("====================================")

        print(
            f"Contrôles : {quality_report['total_checks']}"
        )

        print(
            f"Réussis : {quality_report['successful_checks']}"
        )

        print(
            f"Echecs : {quality_report['failed_checks']}"
        )

        print(
            f"Statut : {quality_report['status']}"
        )

        # ----------------------------------------------------
        # 6. CONTROLE BLOQUANT
        # ----------------------------------------------------

        if quality_report["status"] != "SUCCESS":

            report["status"] = "FAILED"

            report["failure_reason"] = (
                "Validation Quality échouée. "
                "Publication de Silver annulée."
            )

            # Sauvegarde indépendante du rapport d'échec
            save_failure_report(report)

            raise RuntimeError(
                report["failure_reason"]
            )

        # ----------------------------------------------------
        # 7. FINALISATION DU RAPPORT
        # ----------------------------------------------------

        report["status"] = "SUCCESS"

        report_file = (
            STAGING_PATH / "quality_report.json"
        )

        report_file.write_text(
            json.dumps(
                report,
                indent=2,
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )

        # ----------------------------------------------------
        # 8. PUBLICATION SILVER
        # ----------------------------------------------------

        STAGING_PATH.rename(SILVER_PATH)

        print("\n====================================")
        print("PIPELINE SILVER TERMINE")
        print(f"Destination : {SILVER_PATH}")
        print("Rapport : quality_report.json")
        print("Statut : SUCCESS")
        print("====================================")

    except Exception:

        # Nettoyage du staging en cas d'erreur
        if STAGING_PATH.exists():
            shutil.rmtree(STAGING_PATH)

        raise

    finally:
        spark.stop()


# ============================================================
# POINT D'ENTREE
# ============================================================

if __name__ == "__main__":

    try:
        main()

    except Exception as exc:
        print(
            f"\nERREUR SILVER : {exc}",
            file=sys.stderr,
        )
        sys.exit(1)
