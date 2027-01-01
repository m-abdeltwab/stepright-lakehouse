"""
Silver layer — file-based sources:
  - products, categories : snapshot/reference sources -> AUTO CDC upsert (SCD Type 1),
                           sequenced by Bronze's `_ingested_at` timestamp, with informational
                           PRIMARY KEY constraints declared in `schema=`.
  - clickstream, inventory: naturally additive event/time-series sources -> append-only
                           Streaming Tables with date/timestamp casting and report-only rules.

Reads strictly from `dev.bronze.<entity>_valid` and strips Bronze technical metadata
(`_ingested_at`, `_source_file`, `is_quarantined`) so Silver exposes clean domain schemas.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from utilities.helpers import bronze_table

BRONZE_METADATA_COLS = ["_ingested_at", "_source_file", "is_quarantined"]


# ---------------------------------------------------------------------------
# products — snapshot upsert (SCD Type 1), report-only margin rule, PK
# ---------------------------------------------------------------------------

PRODUCTS_RULES = {
    "retail_above_cost": "retail_price > cost_price",
}


@dp.temporary_view(comment="Typed products feed from bronze.products_valid for AUTO CDC SCD1 upsert.")
def products_change_feed():
    return spark.readStream.table(bronze_table("products_valid")).withColumn(
        "launch_date", F.col("launch_date").cast("date")
    )


dp.create_streaming_table(
    name="products",
    comment="Conformed product catalog (current state, SCD Type 1 upsert by product_id).",
    expect_all=PRODUCTS_RULES,
    cluster_by=["product_id", "category_id"],
    schema="""
        product_id STRING NOT NULL,
        sku STRING,
        product_name STRING,
        brand STRING,
        category_id STRING,
        gender_target STRING,
        size_uk DOUBLE,
        colour STRING,
        material STRING,
        cost_price DOUBLE,
        retail_price DOUBLE,
        is_active BOOLEAN,
        launch_date DATE,
        CONSTRAINT pk_silver_products PRIMARY KEY (product_id)
    """,
)

dp.create_auto_cdc_flow(
    target="products",
    source="products_change_feed",
    keys=["product_id"],
    sequence_by="_ingested_at",
    stored_as_scd_type=1,
    except_column_list=BRONZE_METADATA_COLS,
)


# ---------------------------------------------------------------------------
# categories — snapshot upsert (SCD Type 1), no business rule needed, PK
# ---------------------------------------------------------------------------
# Deliberately omits `cluster_by`: categories holds ~6 static reference rows,
# where clustering overhead provides zero query benefit.


@dp.temporary_view(comment="Categories feed from bronze.categories_valid for AUTO CDC SCD1 upsert.")
def categories_change_feed():
    return spark.readStream.table(bronze_table("categories_valid"))


dp.create_streaming_table(
    name="categories",
    comment="Conformed footwear categories (current state, SCD Type 1 upsert by category_id).",
    schema="""
        category_id STRING NOT NULL,
        category_name STRING,
        parent_category_id STRING,
        is_active BOOLEAN,
        CONSTRAINT pk_silver_categories PRIMARY KEY (category_id)
    """,
)

dp.create_auto_cdc_flow(
    target="categories",
    source="categories_change_feed",
    keys=["category_id"],
    sequence_by="_ingested_at",
    stored_as_scd_type=1,
    except_column_list=BRONZE_METADATA_COLS,
)


# ---------------------------------------------------------------------------
# clickstream — append-only storefront event log, typed timestamp, 2 rules
# ---------------------------------------------------------------------------

CLICKSTREAM_RULES = {
    "purchase_has_order": "NOT (event_type = 'purchase' AND order_id IS NULL)",
    "product_event_has_product": "NOT (event_type IN ('product_view', 'add_to_cart') AND product_id IS NULL)",
}


@dp.table(
    name="clickstream",
    comment="Conformed storefront clickstream events (append-only, typed event_timestamp).",
    cluster_by=["event_timestamp", "event_type"],
)
@dp.expect_all(CLICKSTREAM_RULES)
def clickstream():
    return (
        spark.readStream.table(bronze_table("clickstream_valid"))
        .withColumn("event_timestamp", F.col("event_timestamp").cast("timestamp"))
        .drop(*BRONZE_METADATA_COLS)
    )


# ---------------------------------------------------------------------------
# inventory — append-only daily warehouse snapshots, typed date, 2 rules
# ---------------------------------------------------------------------------

INVENTORY_RULES = {
    "available_matches": "quantity_available = quantity_on_hand - quantity_reserved",
    "reserved_not_exceeding": "quantity_reserved <= quantity_on_hand",
}


@dp.table(
    name="inventory",
    comment="Conformed daily warehouse inventory snapshots (append-only, typed snapshot_date).",
    cluster_by=["snapshot_date", "product_id"],
)
@dp.expect_all(INVENTORY_RULES)
def inventory():
    return (
        spark.readStream.table(bronze_table("inventory_valid"))
        .withColumn("snapshot_date", F.col("snapshot_date").cast("date"))
        .drop(*BRONZE_METADATA_COLS)
    )
