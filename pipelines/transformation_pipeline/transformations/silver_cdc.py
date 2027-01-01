from pyspark import pipelines as dp
from pyspark.sql.functions import coalesce, col, expr
from utilities.helpers import bronze_table

# ---------------------------------------------------------------------------
# orders — SCD Type 2, report-only business rules
# ---------------------------------------------------------------------------

ORDER_RULES = {
    "valid_order_status": "order_status IN ('pending', 'confirmed', 'shipped', 'delivered', 'cancelled', 'returned')",
    "discount_consistency": (
        "(discount_code IS NULL AND discount_amount IS NULL) "
        "OR (discount_code IS NOT NULL AND discount_amount IS NOT NULL AND discount_amount > 0)"
    ),
}


# 1. Unpack Bronze CDC Envelopes, rescue deltes from 'before', cast timestamps
@dp.temporary_view()
def orders_change_feed():
    return (
        spark.readStream.table(bronze_table("orders_valid"))
        .withColumn("payload", coalesce(col("after"), col("before")))
        .filter(col("payload").isNotNull())
        .select("payload.*", "op", "ts_ms")
        .withColumn("order_date", col("order_date").cast("timestamp"))
        .withColumn("updated_at", col("updated_at").cast("timestamp"))
    )


# 2. Create the empty target Silver table with expextations and clustering
dp.create_streaming_table(
    name="orders",
    comment="Orders, SCD Type 2 - Full history of status changes over time.",
    expect_all=ORDER_RULES,
    cluster_by=["order_id", "order_date"],
)

# 3. Wire Auto CDC from Step 1 -> Step 2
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
# customers — SCD Type 2, report-only business rules
# ---------------------------------------------------------------------------
CUSTOMER_RULES = {
    "valid_loyalty_tier": "loyalty_tier IN ('bronze', 'silver', 'gold', 'platinum')",
    "registration_not_future": "registration_date IS NULL OR registration_date <= current_timestamp()",
    "customer_min_age": "date_of_birth IS NULL OR months_between(current_date(), date_of_birth) >= 18 * 12",
}


@dp.temporary_view()
def customers_change_feed():
    return (
        spark.readStream.table(bronze_table("customers_valid"))
        .withColumn("payload", coalesce(col("after"), col("before")))
        .filter(col("payload").isNotNull())
        .select("payload.*", "op", "ts_ms")
        .withColumn("date_of_birth", col("date_of_birth").cast("date"))
        .withColumn("registration_date", col("registration_date").cast("timestamp"))
        .withColumn("updated_at", col("updated_at").cast("timestamp"))
    )


dp.create_streaming_table(
    name="customers",
    comment="Customers, SCD Type 2 - full history of profile and loyalty tier changes.",
    expect_all=CUSTOMER_RULES,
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
# order_items — SCD Type 1, MIXED handling:
#   - return_has_reason  -> report-only (tracked via expect_all)
#   - line_total_matches -> quarantined if failed (protects Gold SUMs!)
# ---------------------------------------------------------------------------
ORDER_ITEMS_RULES = {
    "return_reason_required": "return_requested = false OR return_reason IS NOT NULL",
    "line_total_matches_math": (
        "line_total IS NOT NULL AND quantity IS NOT NULL AND unit_price IS NOT NULL "
        "AND ABS(line_total - (quantity * unit_price)) < 0.01"
    ),
}

ORDER_ITEMS_SCHEMA = """
    order_item_id STRING NOT NULL,
    order_id STRING,
    product_id STRING,
    sku STRING,
    quantity BIGINT,
    unit_price DOUBLE,
    line_total DOUBLE,
    return_requested BOOLEAN,
    return_reason STRING,
    CONSTRAINT pk_order_items PRIMARY KEY (order_item_id)
"""


# Step 1: Unpack Bronze CDC envelopes (rescues deletes from `before`)
@dp.temporary_view()
def order_items_change_feed():
    return (
        spark.readStream.table(bronze_table("order_items_valid"))
        .withColumn("payload", coalesce(col("after"), col("before")))
        .filter(col("payload").isNotNull())
        .select("payload.*", "op", "ts_ms")
    )


# Step 2: Create unfiltered target table (holds all rows + tracks both rules)
dp.create_streaming_table(
    name="order_items_all",
    comment="Order items, unfiltered — every row, good and bad line_total alike. "
    "Not what Gold reads. See order_items for the clean table.",
    expect_all=ORDER_ITEMS_RULES,
)

# Step 3: Wire Auto CDC (SCD Type 1) from Step 1 -> Step 2
dp.create_auto_cdc_flow(
    target="order_items_all",
    source="order_items_change_feed",
    keys=["order_item_id"],
    sequence_by="ts_ms",
    apply_as_deletes="op = 'd'",
    stored_as_scd_type=1,
    ignore_null_updates=True,
    except_column_list=["op", "ts_ms"],
)


# Private helper view that tags bad line_total rows
@dp.materialized_view(private=True)
def order_items_quality_check():
    return spark.read.table("order_items_all").withColumn(
        "is_quarantined", expr(f"NOT ({ORDER_ITEMS_RULES['line_total_matches_math']})")
    )


# Step 5a: Clean table for Gold (with informational Primary Key)
@dp.materialized_view(
    name="order_items",
    comment="Order items, current state, line_total verified. This is the table Gold reads.",
    schema=ORDER_ITEMS_SCHEMA,
)
def order_items():
    return spark.read.table("order_items_quality_check").filter("is_quarantined = false").drop("is_quarantined")


# Step 5b: Quarantine table for bad math rows (saved for investigation)
@dp.materialized_view(
    name="order_items_quarantined", comment="Order items where line_total didn't match quantity * unit_price"
)
def order_items_quarantined():
    return spark.read.table("order_items_quality_check").filter("is_quarantined=true").drop("is_quarantined")
