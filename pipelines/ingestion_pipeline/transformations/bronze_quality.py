from pyspark import pipelines as dp
from pyspark.sql.functions import expr

# ---------------------------------------------------------------------------
# orders (CDC)
# ---------------------------------------------------------------------------


ORDERS_RULES = {
    "valid_order_id": "(op IS NOT NULL AND op = 'd') OR after.order_id IS NOT NULL",
    "valid_customer_ref": "(op IS NOT NULL AND op IN ('u', 'd')) OR after.customer_id IS NOT NULL",
    "valid_total_amount": "after.total_amount IS NULL OR after.total_amount >= 0",
}


def quarantine_rule(rules: dict[str, str]) -> str:
    """
    True if ANY rule failed — the row belongs in quarantine.

    Wraps each rule in parentheses before joining with AND so SQL's
    operator precedence (AND before OR) cannot break rules that contain OR.
    Also guards against an empty rules dict, which would otherwise produce
    invalid SQL ("NOT()").
    """
    if not rules:
        raise ValueError(
            'quarantine_rule() requires at least one rule — an empty dict would produce invalid SQL ("NOT()").'
        )
    all_rules_pass = " AND ".join(f"({rule})" for rule in rules.values())
    return f"NOT({all_rules_pass})"


@dp.table(private=True, partition_cols=["is_quarantined"])
@dp.expect_all(ORDERS_RULES)
def orders_quality_check():
    return spark.readStream.table("orders").withColumn("is_quarantined", expr(quarantine_rule(ORDERS_RULES)))


@dp.table(comment="Orders that passed quality checks")
def orders_valid():
    return spark.readStream.table("orders_quality_check").filter("is_quarantined = false")


@dp.table(comment="Orders that failed quality checks")
def orders_quarantined():
    return spark.readStream.table("orders_quality_check").filter("is_quarantined = true")


# ---------------------------------------------------------------------------
# products (file-based)
# ---------------------------------------------------------------------------

PRODUCTS_RULES = {
    "valid_product_id": "product_id IS NOT NULL",
    "valid_sku": "sku IS NOT NULL",
    "valid_retail_price": "retail_price IS NULL OR retail_price > 0",
}


@dp.table(private=True, partition_cols=["is_quarantined"])
@dp.expect_all(PRODUCTS_RULES)
def products_quality_check():
    return spark.readStream.table("products").withColumn("is_quarantined", expr(quarantine_rule(PRODUCTS_RULES)))


@dp.table(comment="Products that passed every structural quality check")
def products_valid():
    return spark.readStream.table("products_quality_check").filter("is_quarantined = false")


@dp.table(comment="Products that failed at least one structural quality check. Published — monitored in L19.")
def products_quarantined():
    return spark.readStream.table("products_quality_check").filter("is_quarantined = true")


# ---------------------------------------------------------------------------
# order_items (CDC) — same shape, walked briefly in the lecture
# ---------------------------------------------------------------------------

ORDER_ITEMS_RULES = {
    "valid_order_item_id": "(op IS NOT NULL AND op = 'd') OR after.order_item_id IS NOT NULL",
    "valid_order_ref": "(op IS NOT NULL AND op IN ('u', 'd')) OR after.order_id IS NOT NULL",
    "valid_product_ref": "(op IS NOT NULL AND op IN ('u', 'd')) OR after.product_id IS NOT NULL",
    "valid_quantity": "after.quantity IS NULL OR after.quantity > 0",
}


@dp.table(private=True, partition_cols=["is_quarantined"])
@dp.expect_all(ORDER_ITEMS_RULES)
def order_items_quality_check():
    return spark.readStream.table("order_items").withColumn(
        "is_quarantined", expr(quarantine_rule(ORDER_ITEMS_RULES))
    )


@dp.table(
    comment="Order items that passed every structural quality check. Published — read by Silver from Module 3 onward."
)
def order_items_valid():
    return spark.readStream.table("order_items_quality_check").filter("is_quarantined = false")


@dp.table(comment="Order items that failed at least one structural quality check. Published — monitored in L19.")
def order_items_quarantined():
    return spark.readStream.table("order_items_quality_check").filter("is_quarantined = true")


# ---------------------------------------------------------------------------
# customers (CDC) — same shape, walked briefly in the lecture
# ---------------------------------------------------------------------------

CUSTOMERS_RULES = {
    "valid_customer_id": "(op IS NOT NULL AND op = 'd') OR after.customer_id IS NOT NULL",
    "valid_email": "(op IS NOT NULL AND op IN ('u', 'd')) OR after.email IS NOT NULL",
    "valid_loyalty_tier": (
        "after.loyalty_tier IS NULL OR after.loyalty_tier IN ('bronze', 'silver', 'gold', 'platinum')"
    ),
}


@dp.table(private=True, partition_cols=["is_quarantined"])
@dp.expect_all(CUSTOMERS_RULES)
def customers_quality_check():
    return spark.readStream.table("customers").withColumn(
        "is_quarantined", expr(quarantine_rule(CUSTOMERS_RULES))
    )


@dp.table(
    comment="Customers that passed every structural quality check. Published — read by Silver from Module 3 onward."
)
def customers_valid():
    return spark.readStream.table("customers_quality_check").filter("is_quarantined = false")


@dp.table(comment="Customers that failed at least one structural quality check. Published — monitored in L19.")
def customers_quarantined():
    return spark.readStream.table("customers_quality_check").filter("is_quarantined = true")


# ---------------------------------------------------------------------------
# categories (file-based) — same shape, walked briefly in the lecture
# ---------------------------------------------------------------------------

CATEGORIES_RULES = {"valid_category_id": "category_id IS NOT NULL", "valid_category_name": "category_name IS NOT NULL"}


@dp.table(private=True, partition_cols=["is_quarantined"])
@dp.expect_all(CATEGORIES_RULES)
def categories_quality_check():
    return spark.readStream.table("categories").withColumn(
        "is_quarantined", expr(quarantine_rule(CATEGORIES_RULES))
    )


@dp.table(comment="Categories that passed every structural quality check. ")
def categories_valid():
    return spark.readStream.table("categories_quality_check").filter("is_quarantined = false")


@dp.table(comment="Categories that failed at least one structural quality check. Published — monitored in L19.")
def categories_quarantined():
    return spark.readStream.table("categories_quality_check").filter("is_quarantined = true")


# ---------------------------------------------------------------------------
# clickstream (file-based) — same shape, walked briefly in the lecture
# ---------------------------------------------------------------------------

CLICKSTREAM_RULES = {
    "valid_event_id": "event_id IS NOT NULL",
    "valid_event_type": "event_type IS NOT NULL",
    "valid_event_timestamp": "event_timestamp IS NOT NULL",
}


@dp.table(private=True, partition_cols=["is_quarantined"])
@dp.expect_all(CLICKSTREAM_RULES)
def clickstream_quality_check():
    return spark.readStream.table("clickstream").withColumn(
        "is_quarantined", expr(quarantine_rule(CLICKSTREAM_RULES))
    )


@dp.table(comment="Clickstream events that passed every structural quality check.")
def clickstream_valid():
    return spark.readStream.table("clickstream_quality_check").filter("is_quarantined = false")


@dp.table(comment="Clickstream events that failed at least one structural quality check. Published — monitored in L19.")
def clickstream_quarantined():
    return spark.readStream.table("clickstream_quality_check").filter("is_quarantined = true")


# ---------------------------------------------------------------------------
# inventory (file-based) — same shape, walked briefly in the lecture
# ---------------------------------------------------------------------------

INVENTORY_RULES = {
    "valid_snapshot_id": "snapshot_id IS NOT NULL",
    "valid_product_ref": "product_id IS NOT NULL",
    "valid_quantity_on_hand": "quantity_on_hand IS NULL OR quantity_on_hand >= 0",
}


@dp.table(private=True, partition_cols=["is_quarantined"])
@dp.expect_all(INVENTORY_RULES)
def inventory_quality_check():
    return spark.readStream.table("inventory").withColumn(
        "is_quarantined", expr(quarantine_rule(INVENTORY_RULES))
    )


@dp.table(comment="Inventory snapshots that passed every structural quality check")
def inventory_valid():
    return spark.readStream.table("inventory_quality_check").filter("is_quarantined = false")


@dp.table(comment="Inventory snapshots that failed at least one structural quality check.")
def inventory_quarantined():
    return spark.readStream.table("inventory_quality_check").filter("is_quarantined = true")
