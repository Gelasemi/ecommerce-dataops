
from datetime import datetime, timezone

from pyspark.sql import DataFrame, functions as F


def validate_primary_key(
    dataframe: DataFrame,
    table_name: str,
    key_columns: list[str],
) -> dict:
    """Vérifie les clés primaires nulles et dupliquées."""

    if not key_columns:
        raise ValueError("La liste des clés primaires est vide.")

    missing = [
        column
        for column in key_columns
        if column not in dataframe.columns
    ]

    if missing:
        raise ValueError(
            f"{table_name}: colonnes de clé absentes : {missing}"
        )

    null_condition = None

    for column in key_columns:
        condition = F.col(column).isNull()

        null_condition = (
            condition
            if null_condition is None
            else null_condition | condition
        )

    null_count = dataframe.filter(null_condition).count()

    duplicate_count = (
        dataframe
        .filter(~null_condition)
        .groupBy(*key_columns)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    return {
        "table": table_name,
        "check": "primary_key",
        "columns": key_columns,
        "null_count": null_count,
        "duplicate_groups": duplicate_count,
        "status": (
            "SUCCESS"
            if null_count == 0 and duplicate_count == 0
            else "FAILED"
        ),
    }


def validate_not_null(
    dataframe: DataFrame,
    table_name: str,
    required_columns: list[str],
) -> dict:
    """Vérifie que les colonnes obligatoires ne contiennent pas de NULL."""

    if not required_columns:
        raise ValueError("La liste des colonnes obligatoires est vide.")

    missing = [
        column
        for column in required_columns
        if column not in dataframe.columns
    ]

    if missing:
        raise ValueError(
            f"{table_name}: colonnes absentes : {missing}"
        )

    results = {}

    for column in required_columns:
        results[column] = dataframe.filter(
            F.col(column).isNull()
        ).count()

    return {
        "table": table_name,
        "check": "not_null",
        "null_counts": results,
        "status": (
            "SUCCESS"
            if all(count == 0 for count in results.values())
            else "FAILED"
        ),
    }


def validate_minimum_rows(
    dataframe: DataFrame,
    table_name: str,
    minimum_rows: int = 1,
) -> dict:
    """Vérifie le volume minimum attendu d'une table."""

    if minimum_rows < 0:
        raise ValueError("minimum_rows ne peut pas être négatif.")

    actual_rows = dataframe.count()

    return {
        "table": table_name,
        "check": "minimum_rows",
        "expected_minimum": minimum_rows,
        "actual_rows": actual_rows,
        "status": (
            "SUCCESS"
            if actual_rows >= minimum_rows
            else "FAILED"
        ),
    }


def validate_foreign_key(
    child_dataframe: DataFrame,
    parent_dataframe: DataFrame,
    child_table: str,
    parent_table: str,
    child_key: str,
    parent_key: str,
) -> dict:
    """Vérifie que les clés enfants existent dans la table parent."""

    if child_key not in child_dataframe.columns:
        raise ValueError(
            f"{child_table}: colonne absente : {child_key}"
        )

    if parent_key not in parent_dataframe.columns:
        raise ValueError(
            f"{parent_table}: colonne absente : {parent_key}"
        )

    parent_keys = (
        parent_dataframe
        .select(F.col(parent_key).alias("_parent_key"))
        .filter(F.col("_parent_key").isNotNull())
        .distinct()
    )

    child_keys = (
        child_dataframe
        .select(F.col(child_key).alias("_child_key"))
        .filter(F.col("_child_key").isNotNull())
    )

    orphan_count = (
        child_keys
        .join(
            parent_keys,
            child_keys["_child_key"] == parent_keys["_parent_key"],
            "left_anti",
        )
        .count()
    )

    null_count = child_dataframe.filter(
        F.col(child_key).isNull()
    ).count()

    return {
        "table": child_table,
        "parent_table": parent_table,
        "check": "foreign_key",
        "child_key": child_key,
        "parent_key": parent_key,
        "orphan_count": orphan_count,
        "null_count": null_count,
        "status": (
            "SUCCESS"
            if orphan_count == 0 and null_count == 0
            else "FAILED"
        ),
    }


def build_quality_report(
    results: list[dict],
    project_name: str = "Olist Ecommerce DataOps",
) -> dict:
    """Construit un rapport global à partir des contrôles exécutés."""

    if not results:
        raise ValueError("Aucun résultat de validation fourni.")

    failed_checks = sum(
        result.get("status") != "SUCCESS"
        for result in results
    )

    return {
        "project": project_name,
        "generated_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "status": (
            "SUCCESS"
            if failed_checks == 0
            else "FAILED"
        ),
        "total_checks": len(results),
        "successful_checks": len(results) - failed_checks,
        "failed_checks": failed_checks,
        "results": results,
    }
