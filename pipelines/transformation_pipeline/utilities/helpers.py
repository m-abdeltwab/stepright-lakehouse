"""
Shared utilities for the StepRight transformation pipeline (Silver + future Gold).

Designed for the upgraded 5-schema Unity Catalog Medallion architecture:
  <catalog>.landing     -> External Volumes (raw, staging)
  <catalog>.bronze      -> Raw ingestion & structural quarantine tables (Pipeline 1)
  <catalog>.silver      -> Conformed, typed, SCD1/SCD2 business tables (Pipeline 2 default)
  <catalog>.gold        -> Business analytical Materialized Views (Phase 4)
  <catalog>.monitoring  -> Data quality & orphan-check observability (Phase 6)
"""

from pyspark.sql import SparkSession


def get_catalog() -> str:
    """
    Returns the target Unity Catalog name for this pipeline run.

    Reads 'stepright.catalog' from the pipeline's Configuration field (injected
    per environment — dev, uat, prod — via Databricks Asset Bundles). Defaults
    to 'dev' for interactive development.
    """
    spark = SparkSession.getActiveSession()
    return spark.conf.get("stepright.catalog", "dev")


def get_bronze_schema() -> str:
    """Returns the upstream Bronze schema name (defaults to 'bronze')."""
    spark = SparkSession.getActiveSession()
    return spark.conf.get("stepright.bronze_schema", "bronze")


def get_gold_schema() -> str:
    """Returns the downstream Gold schema name for Phase 4 multi-schema publishing."""
    spark = SparkSession.getActiveSession()
    return spark.conf.get("stepright.gold_schema", "gold")


def bronze_table(name: str) -> str:
    """
    Builds a fully qualified 3-part Unity Catalog reference to a Bronze table
    published by the separate ingestion pipeline (e.g. 'dev.bronze.orders_valid').

    Cross-pipeline reads must always be fully qualified because this pipeline's
    default target schema is 'silver', not 'bronze'.
    """
    return f"{get_catalog()}.{get_bronze_schema()}.{name}"
