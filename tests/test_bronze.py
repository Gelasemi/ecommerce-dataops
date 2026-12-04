
import pytest

from pathlib import Path

from pyspark.sql import SparkSession

import pipelines.bronze_corrected as bronze


@pytest.fixture
def spark():
    session = (
        SparkSession.builder
        .master("local[1]")
        .appName("Olist-Bronze-Tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    session.sparkContext.setLogLevel("ERROR")

    yield session

    session.stop()


def test_raw_directory_missing(tmp_path, monkeypatch):
    monkeypatch.setattr(
        bronze,
        "RAW_PATH",
        tmp_path / "raw_missing",
    )

    with pytest.raises(FileNotFoundError, match="Dossier RAW introuvable"):
        bronze.run_bronze()


def test_no_csv_files(tmp_path, monkeypatch):
    raw = tmp_path / "raw"
    raw.mkdir()

    monkeypatch.setattr(bronze, "RAW_PATH", raw)

    with pytest.raises(FileNotFoundError, match="Aucun fichier CSV"):
        bronze.run_bronze()


def test_existing_bronze_destination_blocks_ingestion(
    tmp_path,
    monkeypatch,
):
    raw = tmp_path / "raw"
    raw.mkdir()

    (raw / "sample.csv").write_text(
        "id,name\n1,article A\n",
        encoding="utf-8",
    )

    output = tmp_path / "bronze"
    output.mkdir()
    (output / "sample").mkdir()

    monkeypatch.setattr(bronze, "RAW_PATH", raw)
    monkeypatch.setattr(bronze, "BRONZE_PATH", output)

    with pytest.raises(FileExistsError, match="destinations Bronze existent déjà"):
        bronze.run_bronze()


def test_synthetic_csv_ingestion(
    tmp_path,
    monkeypatch,
    spark,
):
    raw = tmp_path / "raw"
    raw.mkdir()

    csv_file = raw / "sample.csv"
    csv_file.write_text(
        "id,name\n1,article A\n2,article B\n",
        encoding="utf-8",
    )

    output = tmp_path / "bronze"

    monkeypatch.setattr(bronze, "RAW_PATH", raw)
    monkeypatch.setattr(bronze, "BRONZE_PATH", output)
    monkeypatch.setattr(bronze, "create_spark_session", lambda: spark)

    bronze.run_bronze()

    result_path = output / "sample"
    assert result_path.exists()

    reader = (
        SparkSession.builder
        .master("local[1]")
        .appName("Olist-Bronze-Reader")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )

    result = reader.read.parquet(str(result_path))

    assert result.count() == 2
    assert {
        "id",
        "name",
        "ingestion_timestamp",
        "ingestion_date",
        "source_file",
    }.issubset(set(result.columns))

    assert {
        row["source_file"]
        for row in result.select("source_file").distinct().collect()
    } == {"sample.csv"}

    reader.stop()


def test_ingestion_preserves_csv_rows(
    tmp_path,
    monkeypatch,
    spark,
):
    raw = tmp_path / "raw"
    raw.mkdir()

    (raw / "orders.csv").write_text(
        "order_id,status\nO1,delivered\nO2,shipped\nO3,canceled\n",
        encoding="utf-8",
    )

    output = tmp_path / "bronze"

    monkeypatch.setattr(bronze, "RAW_PATH", raw)
    monkeypatch.setattr(bronze, "BRONZE_PATH", output)
    monkeypatch.setattr(bronze, "create_spark_session", lambda: spark)

    bronze.run_bronze()

    reader = (
        SparkSession.builder
        .master("local[1]")
        .appName("Olist-Bronze-Reader")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )

    result = reader.read.parquet(str(output / "orders"))

    assert result.count() == 3

    statuses = {
        row["status"]
        for row in result.select("status").collect()
    }

    assert statuses == {"delivered", "shipped", "canceled"}

    reader.stop()
