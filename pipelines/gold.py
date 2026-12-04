from pathlib import Path
import json
import shutil

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


# ============================================================
# CONFIGURATION
# ============================================================

ROOT = Path.home() / "ecommerce-dataops-storage"
SILVER_PATH = ROOT / "silver_corrected"
GOLD_PATH = ROOT / "gold"
STAGING_PATH = ROOT / ".gold_staging"

TABLES = {
    "customers": "olist_customers_dataset",
    "geolocation": "olist_geolocation_dataset",
    "items": "olist_order_items_dataset",
    "payments": "olist_order_payments_dataset",
    "reviews": "olist_order_reviews_dataset",
    "orders": "olist_orders_dataset",
    "products": "olist_products_dataset",
    "sellers": "olist_sellers_dataset",
    "translation": "product_category_name_translation",
}


def main():
    if not SILVER_PATH.exists():
        raise FileNotFoundError(f"Silver introuvable : {SILVER_PATH}")

    if GOLD_PATH.exists():
        raise FileExistsError(f"Gold existe déjà : {GOLD_PATH}")

    if STAGING_PATH.exists():
        raise FileExistsError(f"Staging existe déjà : {STAGING_PATH}")

    spark = (
        SparkSession.builder
        .appName("OlistGoldPipeline")
        .master("local[2]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        print("===== LECTURE SILVER =====")

        def load(table):
            return spark.read.parquet(
                str(SILVER_PATH / TABLES[table])
            )

        customers = load("customers")
        geo = load("geolocation")
        items = load("items")
        payments = load("payments")
        reviews = load("reviews")
        orders = load("orders")
        products = load("products")
        sellers = load("sellers")
        translation = load("translation")

        # ====================================================
        # 1. DIMENSION GEOGRAPHIQUE
        # Une ligne par code postal.
        # ====================================================

        dim_geo = (
            geo.groupBy("geolocation_zip_code_prefix")
            .agg(
                F.avg("geolocation_lat").alias("latitude"),
                F.avg("geolocation_lng").alias("longitude"),
                F.first("geolocation_city", True).alias("city"),
                F.first("geolocation_state", True).alias("state"),
                F.count("*").alias("source_rows")
            )
            .withColumnRenamed(
                "geolocation_zip_code_prefix", "zip_code_prefix"
            )
        )

        # ====================================================
        # 2. DIMENSIONS CLIENTS ET VENDEURS
        # ====================================================

        dim_customers = (
            customers
            .join(
                dim_geo,
                customers.customer_zip_code_prefix
                == dim_geo.zip_code_prefix,
                "left"
            )
            .select(
                "customer_id",
                "customer_unique_id",
                "customer_zip_code_prefix",
                F.col("customer_city").alias("customer_city"),
                F.col("customer_state").alias("customer_state"),
                "latitude",
                "longitude"
            )
        )

        dim_sellers = (
            sellers
            .join(
                dim_geo,
                sellers.seller_zip_code_prefix
                == dim_geo.zip_code_prefix,
                "left"
            )
            .select(
                "seller_id",
                "seller_zip_code_prefix",
                F.col("seller_city").alias("seller_city"),
                F.col("seller_state").alias("seller_state"),
                "latitude",
                "longitude"
            )
        )

        # ====================================================
        # 3. DIMENSION PRODUITS
        # ====================================================

        dim_products = (
            products
            .join(translation, "product_category_name", "left")
            .select(
                "product_id",
                "product_category_name",
                "product_category_name_english",
                "product_name_lenght",
                "product_description_lenght",
                "product_photos_qty",
                "product_weight_g",
                "product_length_cm",
                "product_height_cm",
                "product_width_cm"
            )
        )

        # ====================================================
        # 4. AGREGATION ARTICLES PAR COMMANDE
        # ====================================================

        items_by_order = (
            items.groupBy("order_id")
            .agg(
                F.count("*").alias("item_count"),
                F.sum("price").alias("items_amount"),
                F.sum("freight_value").alias("freight_amount"),
                F.countDistinct("product_id").alias("distinct_products"),
                F.countDistinct("seller_id").alias("distinct_sellers")
            )
            .withColumn(
                "order_items_total",
                F.coalesce(F.col("items_amount"), F.lit(0))
                + F.coalesce(F.col("freight_amount"), F.lit(0))
            )
        )

        # ====================================================
        # 5. AGREGATION PAIEMENTS PAR COMMANDE
        # ====================================================

        payments_by_order = (
            payments.groupBy("order_id")
            .agg(
                F.count("*").alias("payment_count"),
                F.sum("payment_value").alias("payment_total"),
                F.max("payment_installments").alias(
                    "max_payment_installments"
                ),
                F.countDistinct("payment_type").alias(
                    "payment_type_count"
                )
            )
        )

        # ====================================================
        # 6. AGREGATION AVIS PAR COMMANDE
        # ====================================================

        reviews_by_order = (
            reviews.groupBy("order_id")
            .agg(
                F.count("*").alias("review_count"),
                F.avg("review_score").alias("average_review_score"),
                F.min("review_score").alias("minimum_review_score"),
                F.max("review_score").alias("maximum_review_score")
            )
        )

        # ====================================================
        # 7. TABLE DE FAITS COMMANDES
        # Une ligne par commande.
        # ====================================================

        fact_orders = (
            orders
            .join(items_by_order, "order_id", "left")
            .join(payments_by_order, "order_id", "left")
            .join(reviews_by_order, "order_id", "left")
            .withColumn(
                "order_items_total",
                F.coalesce(F.col("order_items_total"), F.lit(0))
            )
            .withColumn(
                "item_count",
                F.coalesce(F.col("item_count"), F.lit(0))
            )
            .withColumn(
                "payment_total",
                F.coalesce(F.col("payment_total"), F.lit(0))
            )
            .withColumn(
                "payment_difference",
                F.col("payment_total") - F.col("order_items_total")
            )
            .withColumn(
                "delivery_days",
                F.datediff(
                    "order_delivered_customer_date",
                    "order_purchase_timestamp"
                )
            )
            .withColumn(
                "is_delivered",
                F.col("order_delivered_customer_date").isNotNull()
            )
            .withColumn(
                "is_late",
                F.when(
                    F.col("order_delivered_customer_date").isNotNull()
                    & F.col("order_estimated_delivery_date").isNotNull(),
                    F.col("order_delivered_customer_date")
                    > F.col("order_estimated_delivery_date")
                ).otherwise(None)
            )
            .withColumn(
                "purchase_date",
                F.to_date("order_purchase_timestamp")
            )
            .withColumn(
                "date_key",
                F.date_format("order_purchase_timestamp", "yyyyMMdd")
            )
        )

        # ====================================================
        # 8. TABLE DE FAITS ARTICLES
        # Une ligne par article de commande.
        # ====================================================

        fact_order_items = (
            items
            .join(
                orders.select(
                    "order_id",
                    "customer_id",
                    "order_status",
                    "order_purchase_timestamp"
                ),
                "order_id",
                "left"
            )
            .join(
                dim_products.select(
                    "product_id",
                    "product_category_name",
                    "product_category_name_english",
                    "product_weight_g",
                    "product_length_cm",
                    "product_height_cm",
                    "product_width_cm"
                ),
                "product_id",
                "left"
            )
            .join(
                dim_sellers.select(
                    "seller_id",
                    "seller_city",
                    "seller_state",
                    "seller_zip_code_prefix",
                    F.col("latitude").alias("seller_latitude"),
                    F.col("longitude").alias("seller_longitude")
                ),
                "seller_id",
                "left"
            )
            .withColumn(
                "item_total",
                F.col("price") + F.col("freight_value")
            )
        )

        # ====================================================
        # 9. TABLE DE FAITS PAIEMENTS
        # Une ligne par paiement.
        # ====================================================

        fact_payments = payments.join(
            orders.select(
                "order_id",
                "customer_id",
                "order_status",
                "order_purchase_timestamp"
            ),
            "order_id",
            "left"
        )

        # ====================================================
        # 10. TABLE DE FAITS AVIS
        # Une ligne par avis et commande.
        # ====================================================

        fact_reviews = reviews.join(
            orders.select(
                "order_id",
                "customer_id",
                "order_purchase_timestamp"
            ),
            "order_id",
            "left"
        )

        # ====================================================
        # 11. DIMENSION CALENDRIER
        # Basée sur les dates de commande.
        # ====================================================

        date_bounds = orders.agg(
            F.min(F.to_date("order_purchase_timestamp")).alias("min_date"),
            F.max(F.to_date("order_purchase_timestamp")).alias("max_date")
        ).first()

        dim_date = (
            spark.range(1)
            .select(
                F.explode(
                    F.sequence(
                        F.lit(date_bounds["min_date"]),
                        F.lit(date_bounds["max_date"]),
                        F.expr("INTERVAL 1 DAY")
                    )
                ).alias("calendar_date")
            )
            .withColumn(
                "date_key",
                F.date_format("calendar_date", "yyyyMMdd")
            )
            .withColumn("year", F.year("calendar_date"))
            .withColumn("quarter", F.quarter("calendar_date"))
            .withColumn("month", F.month("calendar_date"))
            .withColumn("month_name", F.date_format("calendar_date", "MMMM"))
            .withColumn("day", F.dayofmonth("calendar_date"))
            .withColumn("day_of_week", F.dayofweek("calendar_date"))
            .withColumn("day_name", F.date_format("calendar_date", "EEEE"))
        )

        outputs = {
            "dim_customers": dim_customers,
            "dim_products": dim_products,
            "dim_sellers": dim_sellers,
            "dim_geolocation": dim_geo,
            "dim_date": dim_date,
            "fact_orders": fact_orders,
            "fact_order_items": fact_order_items,
            "fact_payments": fact_payments,
            "fact_reviews": fact_reviews,
        }

        # ====================================================
        # CONTROLES DE QUALITE AVANT ECRITURE
        # ====================================================

        print("\\n===== VALIDATION GOLD =====")

        expected_counts = {
            "dim_customers": customers.count(),
            "dim_products": products.count(),
            "dim_sellers": sellers.count(),
            "dim_geolocation": geo.select(
                "geolocation_zip_code_prefix"
            ).distinct().count(),
            "fact_orders": orders.count(),
            "fact_order_items": items.count(),
            "fact_payments": payments.count(),
            "fact_reviews": reviews.count()
        }

        key_columns = {
            "dim_customers": ["customer_id"],
            "dim_products": ["product_id"],
            "dim_sellers": ["seller_id"],
            "dim_geolocation": ["zip_code_prefix"],
            "dim_date": ["calendar_date"],
            "fact_orders": ["order_id"],
            "fact_order_items": ["order_id", "order_item_id"],
            "fact_payments": ["order_id", "payment_sequential"],
            "fact_reviews": ["review_id", "order_id"]
        }

        validation_results = {}

        for name, dataframe in outputs.items():
            actual_count = dataframe.count()
            expected_count = expected_counts.get(name)

            if expected_count is not None and actual_count != expected_count:
                raise RuntimeError(
                    f"{name}: volume incorrect. "
                    f"Attendu={expected_count}, obtenu={actual_count}"
                )

            keys = key_columns[name]

            for key in keys:
                if dataframe.filter(F.col(key).isNull()).limit(1).count():
                    raise RuntimeError(
                        f"{name}: clé nulle détectée dans {key}"
                    )

            duplicate_exists = (
                dataframe.groupBy(*keys)
                .count()
                .filter(F.col("count") > 1)
                .limit(1)
                .count()
            )

            if duplicate_exists:
                raise RuntimeError(
                    f"{name}: doublon détecté sur les clés {keys}"
                )

            validation_results[name] = {
                "row_count": actual_count,
                "expected_row_count": expected_count,
                "unique_key": keys,
                "validation": "SUCCESS"
            }

            print(
                f"{name}: {actual_count:,} lignes | "
                f"Clés uniques : OK"
            )

        print("Tous les contrôles Gold sont validés.")

        # ====================================================
        # ECRITURE GOLD
        # ====================================================

        print("\n===== ECRITURE GOLD =====")
        STAGING_PATH.mkdir(parents=True)

        quality = {
            "status": "SUCCESS",
            "source": str(SILVER_PATH),
            "destination": str(GOLD_PATH),
            "validation": validation_results,
            "tables": {}
        }

        for name, dataframe in outputs.items():
            count = dataframe.count()

            dataframe.write.mode("errorifexists").parquet(
                str(STAGING_PATH / name)
            )

            quality["tables"][name] = {
                "row_count": count,
                "columns": dataframe.columns
            }

            print(f"{name}: {count:,} lignes")

        with open(
            STAGING_PATH / "quality_report.json",
            "w",
            encoding="utf-8"
        ) as file:
            json.dump(quality, file, indent=2, ensure_ascii=False)

        STAGING_PATH.rename(GOLD_PATH)

        print("\n===== GOLD TERMINE AVEC SUCCES =====")
        print(f"Destination : {GOLD_PATH}")
        print(f"Nombre de tables : {len(outputs)}")

    except Exception:
        if STAGING_PATH.exists() and not GOLD_PATH.exists():
            shutil.rmtree(STAGING_PATH)
            print("Staging temporaire supprimé après échec.")
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
