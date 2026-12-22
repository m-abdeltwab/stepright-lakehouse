"""
Bronze layer — CDC sources: orders, order_items, customers.

Each table preserves the full Debezium envelope (op, ts_ms, before, after) exactly
as it arrived.

Schemas are declared explicitly, not inferred by Auto Loader. These are our own
internal, contract-bound CDC sources — the schema is already fully known and
locked. Schema inference is for genuinely
unknown or externally-evolving data, not this.
"""

from pyspark import pipeline as dp
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    LongType,
    BooleanType,
)

from utilities.helpers import get_catalog, landing_path

ORDERS_ROW_SCHEMA = StructType(
    [
        StructField("order_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("order_status", StringType()),
        StructField("order_date", StringType()),
        StructField("updated_at", StringType()),
        StructField("shipping_address_id", StringType()),
        StructField("shipping_city", StringType()),
        StructField("shipping_state", StringType()),
        StructField("shipping_country", StringType()),
        StructField("payment_method", StringType()),
        StructField("discount_code", StringType()),
        StructField("discount_amount", DoubleType()),
        StructField("total_amount", DoubleType()),
    ]
)

ORDER_ITEMS_ROW_SCHEMA = StructType(
    [
        StructField("order_item_id", StringType()),
        StructField("order_id", StringType()),
        StructField("product_id", StringType()),
        StructField("sku", StringType()),
        StructField("quantity", LongType()),
        StructField("unit_price", DoubleType()),
        StructField("line_total", DoubleType()),
        StructField("return_requested", BooleanType()),
        StructField("return_reason", StringType()),
    ]
)

CUSTOMERS_ROW_SCHEMA = StructType(
    [
        StructField("customer_id", StringType()),
        StructField("email", StringType()),
        StructField("first_name", StringType()),
        StructField("last_name", StringType()),
        StructField("phone", StringType()),
        StructField("date_of_birth", StringType()),
        StructField("gender", StringType()),
        StructField("registration_date", StringType()),
        StructField("loyalty_tier", StringType()),
        StructField("address_line1", StringType()),
        StructField("address_line2", StringType()),
        StructField("city", StringType()),
        StructField("state", StringType()),
        StructField("zip_code", StringType()),
        StructField("country", StringType()),
        StructField("is_active", BooleanType()),
        StructField("updated_at", StringType()),
    ]
)


def _envelope_schema(row_schema: StructType) -> StructType:
    """
    Wraps a row schema in the Debezium envelope.

    The Debezium envelope is a standard structure for CDC events, containing
    metadata about the change (operation type, timestamp) and the before/after
    states of the row.
    """
    return StructType(
        [
            StructField("op", StringType()),
            StructField("ts_ms", LongType()),
            StructField("before", row_schema),
            StructField("after", row_schema),
        ]
    )


def __read_cdc_bronze(subfolder: str, row_schema: StructType):
    """
    Reads a CDC source from the landing volume into a bronze table.

    Args:
        subfolder (str): The subfolder in the landing volume where the CDC source is located.
        row_schema (StructType): The schema of the row data (without the Debezium envelope).
    """
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .schema(_envelope_schema(row_schema))
        .load(landing_path(subfolder))
        .withColumn("_ingestion_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


@dp.table(
    name="bronze_orders", comment="Raw Debezium CDC envelope for orders table, exactly as it arrived from the source."
)
def bronze_orders():
    return __read_cdc_bronze("orders_cdc", ORDERS_ROW_SCHEMA)


@dp.table(
    name="bronze_order_items",
    comment="Raw Debezium CDC envelope for order_items table, exactly as it arrived from the source.",
)
def bronze_order_items():
    return __read_cdc_bronze("order_items_cdc", ORDER_ITEMS_ROW_SCHEMA)


@dp.table(
    name="bronze_customers",
    comment="Raw Debezium CDC envelope for customers table, exactly as it arrived from the source.",
)
def bronze_customers():
    return __read_cdc_bronze("customers_cdc", CUSTOMERS_ROW_SCHEMA)
