from pathlib import Path
import json
import shutil
import sys

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType

PROJECT_ROOT = Path(__file__).resolve().parent.parent
BRONZE_PATH = Path.home() / "ecommerce-dataops-storage" / "bronze_corrected"
SILVER_PATH = Path.home() / "ecommerce-dataops-storage" / "silver_corrected"
STAGING_PATH = Path.home() / "ecommerce-dataops-storage" / ".silver_corrected_staging"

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


def clean_and_type(df, type_map):
    """Nettoie les chaînes et convertit les champs selon les types attendus."""
    invalid_counts = {}

    for field in df.schema.fields:
        if isinstance(field.dataType, StringType):
            name = field.name
            df = df.withColumn(
                name,
                F.when(
                    F.trim(F.col(name)) == "",
                    F.lit(None).cast("string")
                ).otherwise(F.trim(F.col(name)))
            )

    for column, target_type in type_map.items():
        if column not in df.columns:
            raise ValueError(f"Colonne absente : {column}")

        raw = F.col(column)
        if target_type == "timestamp":
            converted = F.to_timestamp(raw, "yyyy-MM-dd HH:mm:ss")
        else:
            converted = F.expr(
                f"try_cast(`{column}` as {target_type})"
            )

        invalid_condition = (
            raw.isNotNull()
            & (F.trim(raw.cast("string")) != "")
            & converted.isNull()
        )

        invalid_counts[column] = df.filter(invalid_condition).count()
        df = df.withColumn(column, converted)

    return df, invalid_counts


def inspect_quality(df, keys):
    total = df.count()
    result = {
        "row_count": total,
        "null_key_rows": 0,
        "duplicate_key_groups": 0,
    }

    if keys:
        null_condition = None
        for key in keys:
            condition = F.col(key).isNull()
            null_condition = (
                condition if null_condition is None
                else null_condition | condition
            )

        result["null_key_rows"] = df.filter(null_condition).count()

        result["duplicate_key_groups"] = (
            df.groupBy(*keys)
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

    return result


def main():
    if not BRONZE_PATH.exists():
        raise FileNotFoundError(f"Bronze introuvable : {BRONZE_PATH}")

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
        name for name in TABLES
        if not (BRONZE_PATH / name).is_dir()
    ]
    if missing:
        raise FileNotFoundError(f"Tables Bronze manquantes : {missing}")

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

    report = {
        "layer": "silver",
        "source": str(BRONZE_PATH),
        "destination": str(SILVER_PATH),
        "tables": {},
        "status": "IN_PROGRESS",
    }

    try:
        STAGING_PATH.mkdir(parents=True)

        print("\n====================================")
        print("DEMARRAGE DU PIPELINE SILVER")
        print("====================================")

        for name, rules in TABLES.items():
            print(f"\nTraitement : {name}")

            source = BRONZE_PATH / name
            destination = STAGING_PATH / name

            df = spark.read.parquet(str(source))
            df, invalid_counts = clean_and_type(df, rules["types"])

            quality = inspect_quality(df, rules["keys"])

            df.write.mode("errorifexists").parquet(str(destination))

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
                f"| groupes dupliqués={quality['duplicate_key_groups']:,}"
            )

            if invalid_counts:
                print(f"Conversions invalides : {invalid_counts}")

        report["status"] = "SUCCESS"

        report_file = STAGING_PATH / "quality_report.json"
        report_file.write_text(
            json.dumps(report, indent=2, ensure_ascii=False),
            encoding="utf-8",
        )

        STAGING_PATH.rename(SILVER_PATH)

        print("\n====================================")
        print("PIPELINE SILVER TERMINE")
        print(f"Destination : {SILVER_PATH}")
        print("Rapport : quality_report.json")
        print("====================================")

    except Exception:
        if STAGING_PATH.exists():
            shutil.rmtree(STAGING_PATH)
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"\nERREUR SILVER : {exc}", file=sys.stderr)
        sys.exit(1)
