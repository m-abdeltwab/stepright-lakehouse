"""
Silver layer — CDC sources: orders (SCD Type 2), customers (SCD Type 2),
and order_items (SCD Type 1 + selective financial quarantine).

Reads strictly from the published `*_valid` tables produced by the separate
ingestion pipeline (`dev.bronze.<entity>_valid`), never from raw Bronze tables
directly and never from Bronze's private `*_quality_check` tables.

Key improvements over the baseline course implementation:
1. 5-schema Medallion alignment: publishes cleanly into `<catalog>.silver.<entity>`
   (no redundant `silver_` table prefix).
2. True Debezium delete support: uses `coalesce(after, before)` plus
   `apply_as_deletes="op = 'd'"` so logical deletes close SCD2 versions or remove
   SCD1 rows instead of being silently dropped.
3. Fixes SCD1 downstream stream crash: `order_items_quality_check`, `order_items`,
   and `order_items_quarantined` use `@dp.materialized_view` (`spark.read.table`)
   instead of `spark.readStream.table` on an SCD Type 1 AUTO CDC target (which fails
   with DELTA_SOURCE_TABLE_IGNORE_CHANGES on updates) and automatically promote
   corrected rows out of quarantine.
4. Fixes SQL three-valued logic & schema mismatch in `order_items`: null-safe
   `line_total_matches` prevents silent data loss when price/qty/total is NULL,
   and `schema=` matches the exact columns produced after `except_column_list=["op"]`.
5. Modern Lakeflow SDP syntax: `@dp.temporary_view`, `@dp.materialized_view`, and
   Liquid Clustering (`cluster_by`) aligned to downstream Gold join keys.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from utilities.helpers import bronze_table

# ---------------------------------------------------------------------------
# orders — SCD Type 2 (tracks full order status progression history)
# ---------------------------------------------------------------------------

ORDERS_RULES = {
    "valid_order_status": "order_status IN ('pending', 'confirmed', 'shipped', 'delivered', 'cancelled', 'returned')",
    "discount_consistency": (
        "(discount_code IS NULL AND discount_amount IS NULL) "
        "OR (discount_code IS NOT NULL AND discount_amount IS NOT NULL AND discount_amount > 0)"
    ),
}


@dp.temporary_view(comment="Flattened, typed CDC change feed for orders from bronze.orders_valid.")
def orders_change_feed():
    return (
        spark.readStream.table(bronze_table("orders_valid"))
        .withColumn("_row", F.coalesce(F.col("after"), F.col("before")))
        .filter(F.col("_row").isNotNull())
        .select("_row.*", "op", "ts_ms")
        .withColumn("order_date", F.col("order_date").cast("timestamp"))
        .withColumn("updated_at", F.col("updated_at").cast("timestamp"))
    )


dp.create_streaming_table(
    name="orders",
    comment="Conformed orders (SCD Type 2) — preserves full history of status transitions via __START_AT/__END_AT.",
    expect_all=ORDERS_RULES,
    cluster_by=["order_id", "order_date"],
)

dp.create_auto_cdc_flow(
    target="orders",
    source="orders_change_feed",
    keys=["order_id"],
    sequence_by="ts_ms",
    apply_as_deletes="op = 'd'",
    stored_as_scd_type=2,
    ignore_null_updates=True,
    except_column_list=["op"],
)


# ---------------------------------------------------------------------------
# customers — SCD Type 2 (tracks full profile & loyalty-tier change history)
# ---------------------------------------------------------------------------

CUSTOMERS_RULES = {
    "valid_loyalty_tier": "loyalty_tier IN ('bronze', 'silver', 'gold', 'platinum')",
    "registration_not_future": "registration_date IS NULL OR registration_date <= current_timestamp()",
    "customer_min_age": "date_of_birth IS NULL OR months_between(current_date(), date_of_birth) >= 18 * 12",
}


@dp.temporary_view(comment="Flattened, typed CDC change feed for customers from bronze.customers_valid.")
def customers_change_feed():
    return (
        spark.readStream.table(bronze_table("customers_valid"))
        .withColumn("_row", F.coalesce(F.col("after"), F.col("before")))
        .filter(F.col("_row").isNotNull())
        .select("_row.*", "op", "ts_ms")
        .withColumn("date_of_birth", F.col("date_of_birth").cast("date"))
        .withColumn("registration_date", F.col("registration_date").cast("timestamp"))
        .withColumn("updated_at", F.col("updated_at").cast("timestamp"))
    )


dp.create_streaming_table(
    name="customers",
    comment="Conformed customers (SCD Type 2) — preserves profile and loyalty-tier history via __START_AT/__END_AT.",
    expect_all=CUSTOMERS_RULES,
    cluster_by=["customer_id"],
)

dp.create_auto_cdc_flow(
    target="customers",
    source="customers_change_feed",
    keys=["customer_id"],
    sequence_by="ts_ms",
    apply_as_deletes="op = 'd'",
    stored_as_scd_type=2,
    ignore_null_updates=True,
    except_column_list=["op"],
)


# ---------------------------------------------------------------------------
# order_items — SCD Type 1 + mixed quality handling (report-only + quarantine)
# ---------------------------------------------------------------------------
# `return_has_reason` is report-only: quarantining a real return just because a
# reason code is blank would distort Finance's net revenue!
# `line_total_matches` drives quarantine: a mathematically wrong line_total
# directly corrupts Gold SUM(line_total) revenue calculations.

ORDER_ITEMS_RULES = {
    "return_has_reason": "NOT (return_requested = true AND return_reason IS NULL)",
    "line_total_matches": (
        "line_total IS NOT NULL AND quantity IS NOT NULL AND unit_price IS NOT NULL "
        "AND ABS(line_total - (quantity * unit_price)) < 0.01"
    ),
}


@dp.temporary_view(comment="Flattened CDC change feed for order_items from bronze.order_items_valid.")
def order_items_change_feed():
    return (
        spark.readStream.table(bronze_table("order_items_valid"))
        .withColumn("_row", F.coalesce(F.col("after"), F.col("before")))
        .filter(F.col("_row").isNotNull())
        .select("_row.*", "op", "ts_ms")
    )


dp.create_streaming_table(
    name="order_items_all",
    comment=(
        "Unfiltered SCD Type 1 order items (good and mismatched line_total alike). "
        "Audit base only — Gold reads `silver.order_items`."
    ),
    expect_all=ORDER_ITEMS_RULES,
    cluster_by=["order_id", "product_id"],
)

dp.create_auto_cdc_flow(
    target="order_items_all",
    source="order_items_change_feed",
    keys=["order_item_id"],
    sequence_by="ts_ms",
    apply_as_deletes="op = 'd'",
    stored_as_scd_type=1,
    ignore_null_updates=True,
    except_column_list=["op"],
)


@dp.materialized_view(
    private=True,
    comment="Internal quality-tagging MV over SCD1 order_items_all (avoids SCD1 streaming change-commit errors).",
)
def order_items_quality_check():
    return (
        spark.read.table("order_items_all")
        .withColumn("line_total_matches", F.expr(ORDER_ITEMS_RULES["line_total_matches"]))
        .withColumn("is_quarantined", F.expr(f"NOT ({ORDER_ITEMS_RULES['line_total_matches']})"))
    )


@dp.materialized_view(
    name="order_items",
    comment="Clean current-state order items with verified line_total math. Consumed by Gold marts.",
    cluster_by=["order_id", "product_id"],
    schema="""
        order_item_id STRING NOT NULL,
        order_id STRING,
        product_id STRING,
        sku STRING,
        quantity LONG,
        unit_price DOUBLE,
        line_total DOUBLE,
        return_requested BOOLEAN,
        return_reason STRING,
        ts_ms LONG,
        CONSTRAINT pk_silver_order_items PRIMARY KEY (order_item_id)
    """,
)
def order_items():
    return (
        spark.read.table("order_items_quality_check")
        .filter("is_quarantined = false")
        .drop("line_total_matches", "is_quarantined")
    )


@dp.materialized_view(
    name="order_items_quarantined",
    comment="Order items where line_total failed quantity * unit_price verification. Monitored in Phase 6.",
)
def order_items_quarantined():
    return (
        spark.read.table("order_items_quality_check")
        .filter("is_quarantined = true")
        .drop("line_total_matches", "is_quarantined")
    )
