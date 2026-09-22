from pyspark.sql.types import *
from pyspark.sql.functions import *
from utilities.helpers_ingestion import *
from pyspark import pipelines as dp

ORDERS_ROW_SCHEMA = StructType([
    StructField('order_id',StringType()),
    StructField('customer_id',StringType()),
    StructField('order_status',StringType()),
    StructField('order_date',StringType()),
    StructField('updated_at',StringType()),
    StructField('shipping_address_id',StringType()),
    StructField('shipping_city',StringType()),
    StructField('shipping_state',StringType()),
    StructField('shipping_country',StringType()),
    StructField("payment_method",StringType()),
    StructField("discount_code",StringType()),
    StructField("discount_amount",DoubleType()),
    StructField("total_amount",DoubleType())
])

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


def _envelope_schema(row_schema):
    return StructType([
        StructField("op",StringType()),
        StructField("ts_ms",StringType()),
        StructField("before",row_schema),
        StructField("after",row_schema)
    ])


def _read_cdc_bronze(path,row_schema):
    return(
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format","json")
        .schema(_envelope_schema(row_schema))
        .load(landing_path(path))
        .withColumn("_ingested_at",current_timestamp())
        .withColumn("_source_file",col("_metadata.file_path"))
    )


@dp.table(name="bronze_orders",
          comment="Raw Debezium CDC envelope for orders, exactly as it arrived. Not flattened yet.")

def bronze_orders():
    return _read_cdc_bronze("orders_cdc",ORDERS_ROW_SCHEMA)


@dp.table(name="bronze_order_items",
          comment="Raw Debezium CDC envelope for order items, exactly as it arrived. Not flattened yet.")

def bronze_order_items():
    return _read_cdc_bronze("order_items_cdc",ORDER_ITEMS_ROW_SCHEMA)


@dp.table(name="bronze_customers",
          comment="Raw Debezium CDC envelope for customers, exactly as it arrived. Not flattened yet.")

def bronze_customers():
    return _read_cdc_bronze("customers_cdc",CUSTOMERS_ROW_SCHEMA)

