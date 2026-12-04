from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    current_timestamp,
    current_date,
    lit
)

# ==================================================
# 1. CONFIGURATION
# ==================================================

PROJECT_ROOT = Path(__file__).resolve().parent.parent

RAW_PATH = PROJECT_ROOT / "data" / "raw"
BRONZE_PATH = Path.home() / "ecommerce-dataops-storage" / "bronze_corrected"


# ==================================================
# 2. SESSION SPARK
# ==================================================

def create_spark_session():

    spark = (
        SparkSession.builder
        .appName("EcommerceDataOpsBronze")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


# ==================================================
# 3. INGESTION BRONZE
# ==================================================

def run_bronze():

    if not RAW_PATH.exists():
        raise FileNotFoundError(
            f"Dossier RAW introuvable : {RAW_PATH}"
        )

    files = sorted(RAW_PATH.glob("*.csv"))

    if not files:
        raise FileNotFoundError(
            f"Aucun fichier CSV trouvé dans {RAW_PATH}"
        )

    BRONZE_PATH.mkdir(parents=True, exist_ok=True)

    # Contrôle préalable : aucun écrasement autorisé
    existing = [
        file.stem
        for file in files
        if (BRONZE_PATH / file.stem).exists()
    ]

    if existing:
        raise FileExistsError(
            "Certaines destinations Bronze existent déjà : "
            + ", ".join(existing)
            + ". Vérifier les données avant toute nouvelle ingestion."
        )

    spark = create_spark_session()

    try:

        print("\n===================================")
        print("DEMARRAGE INGESTION BRONZE")
        print("===================================")

        total_rows = 0

        for file in files:

            print(f"\nFichier : {file.name}")

            df = (
                spark.read
                .option("header", True)
                .option("inferSchema", False)
                .option("mode", "PERMISSIVE")
                .option("encoding", "UTF-8")
                .option("multiLine", True)
                .option("escape", '"')
                .csv(str(file))
            )

            df = (
                df
                .withColumn(
                    "ingestion_timestamp",
                    current_timestamp()
                )
                .withColumn(
                    "ingestion_date",
                    current_date()
                )
                .withColumn(
                    "source_file",
                    lit(file.name)
                )
            )

            row_count = df.count()

            output = BRONZE_PATH / file.stem

            (
                df.write
                .mode("errorifexists")
                .parquet(str(output))
            )

            total_rows += row_count

            print(f"Statut : SUCCES")
            print(f"Lignes : {row_count:,}")
            print(f"Colonnes : {len(df.columns)}")
            print(f"Destination : {output}")

        print("\n===================================")
        print("INGESTION BRONZE TERMINEE")
        print("Fichiers traités :", len(files))
        print(f"Total lignes : {total_rows:,}")
        print("===================================")

    finally:
        spark.stop()


# ==================================================
# 4. POINT D'ENTREE
# ==================================================

if __name__ == "__main__":
    run_bronze()
