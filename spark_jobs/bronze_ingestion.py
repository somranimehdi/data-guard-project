from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, LongType

BASE_PATH = "/home/mehdi/data-guard-project/data"

spark = SparkSession.builder \
    .appName("Ecommerce-Bronze-Ingestion") \
    .config("spark.sql.files.ignoreMissingFiles", "true") \
    .config("spark.sql.streaming.fileSink.log.cleanupDelay", "3600000") \
    .getOrCreate()

# Clean Schemas: Using Long/Integer for IDs and Strings for dates
order_schema = StructType([
    StructField("order_id", LongType(), True),
    StructField("customer_id", LongType(), True),
    StructField("order_date", StringType(), True),
    StructField("total_amount", DoubleType(), True),
    StructField("payment_method", StringType(), True),
    StructField("shipping_location", StringType(), True) # Matches your Tunisian update
])

item_schema = StructType([
    StructField("order_item_id", LongType(), True),
    StructField("order_id", LongType(), True),
    StructField("product_id", IntegerType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("unit_price", DoubleType(), True)
])

def process_stream(topic, schema, table_name):
    raw_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", topic) \
        .option("startingOffsets", "earliest") \
        .option("failOnDataLoss", "false") \
        .load()
    # Cast binary Kafka value to JSON and flatten
    clean_df = raw_df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("data")) \
        .select("data.*")

    return clean_df.writeStream \
        .format("parquet") \
        .option("path", f"{BASE_PATH}/bronze/{table_name}") \
        .option("checkpointLocation", f"{BASE_PATH}/checkpoints/{table_name}") \
        .outputMode("append") \
        .start()

print("🌊 Spark Bronze Layer is listening to Kafka...")
order_query = process_stream("orders_topic", order_schema, "bronze_orders")
item_query = process_stream("items_topic", item_schema, "bronze_items")

order_query.awaitTermination()
item_query.awaitTermination()