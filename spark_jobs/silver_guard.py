import os
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
import duckdb

# --- INITIALIZE SPARK ---
spark = SparkSession.builder \
    .appName("Bronze-Direct-Final-Safe") \
    .config("spark.sql.parquet.datetimeRebaseModeInWrite", "CORRECTED") \
    .getOrCreate()

# Set a local checkpoint directory to prevent FileNotFound errors
CHECKPOINT_DIR = "/tmp/spark_checkpoints"
os.makedirs(CHECKPOINT_DIR, exist_ok=True)
spark.sparkContext.setCheckpointDir(CHECKPOINT_DIR)

# --- PATHS ---
BASE_PATH = "/home/mehdi/data-guard-project/data"
BRONZE_ORDERS = f"{BASE_PATH}/bronze/bronze_orders"
BRONZE_ITEMS = f"{BASE_PATH}/bronze/bronze_items"
CATALOG_PATH = f"{BASE_PATH}/products_cleaned.csv"
DUCKDB_PATH = f"{BASE_PATH}/warehouse.db"

# --- 1. LOAD FROM BRONZE (IMMEDIATE READ) ---
print("📥 Loading data from Bronze...")

# .checkpoint() forces Spark to read the files NOW so they don't disappear later
df_orders_raw = spark.read.parquet(BRONZE_ORDERS).checkpoint()
df_items_raw = spark.read.parquet(BRONZE_ITEMS).checkpoint()

# Defensive casting to prevent Long vs Int crashes
df_orders_raw = df_orders_raw.withColumn("order_id", F.col("order_id").cast("long")) \
                             .withColumn("total_amount", F.col("total_amount").cast("double"))

df_items_raw = df_items_raw.withColumn("order_id", F.col("order_id").cast("long")) \
                           .withColumn("product_id", F.col("product_id").cast("long")) \
                           .withColumn("quantity", F.col("quantity").cast("long")) \
                           .withColumn("unit_price", F.col("unit_price").cast("double"))

df_catalog = spark.read.csv(CATALOG_PATH, header=True, inferSchema=True) \
    .select(F.col("product_id").alias("ref_pid"), F.col("price").alias("ref_price")) \
    .withColumn("ref_pid", F.col("ref_pid").cast("long"))

# --- 2. YOUR FULL DIAGNOSTIC LOGIC ---

# Normalization
df_orders_norm = df_orders_raw.withColumn("order_date_converted", F.coalesce(
    F.to_timestamp("order_date", "yyyy-MM-dd HH:mm:ss"),
    F.to_timestamp("order_date", "yyyy-MM-dd"),
    F.to_timestamp("order_date", "dd/MM/yyyy HH:mm:ss"),
    F.to_timestamp("order_date", "dd/MM/yyyy")
)).withColumn("shipping_location_norm", 
    F.lower(F.trim(F.translate(F.col("shipping_location"), "éèêàâç", "eeeaac")))
)

# Tunisian Location & Date Rules
tunisian_governorates = ["tunis", "ariana", "ben arous", "manouba", "nabeul", "zaghouan", "bizerte", 
                         "beja", "jendouba", "kef", "siliana", "kairouan", "kasserine", "sidi bouzid", 
                         "sousse", "monastir", "mahdia", "sfax", "gafsa", "tozeur", "kebili", "gabes", 
                         "medenine", "tataouine"]

order_window = Window.partitionBy("order_id").orderBy("order_id")

df_orders_tested = df_orders_norm \
    .withColumn("row_num", F.row_number().over(order_window)) \
    .withColumn("flag_duplicate_order", F.col("row_num") > 1) \
    .withColumn("flag_invalid_date", F.col("order_date_converted").isNull() | 
                (F.col("order_date_converted") < "2024-01-01") | 
                (F.col("order_date_converted") > F.current_date())) \
    .withColumn("flag_invalid_location", ~F.col("shipping_location_norm").isin(tunisian_governorates))

# Item Catalog & Price Rules
df_items_tested = df_items_raw.join(df_catalog, df_items_raw.product_id == df_catalog.ref_pid, "left") \
    .withColumn("flag_missing_product", F.col("ref_pid").isNull()) \
    .withColumn("flag_bad_values", (F.col("quantity") <= 0) | (F.col("unit_price") <= 0)) \
    .withColumn("flag_price_mismatch", F.abs(F.col("unit_price") - F.col("ref_price")) > 0.05)

# The Sum Reconciler (Quantity * Ref_Price vs Total_Amount)
reconciled_totals = df_items_tested.filter(~F.col("flag_missing_product") & ~F.col("flag_bad_values")) \
    .groupBy("order_id").agg(F.round(F.sum(F.col("quantity") * F.col("ref_price")), 2).alias("expected_total"))

df_orders_final_test = df_orders_tested.join(reconciled_totals, "order_id", "left") \
    .withColumn("flag_total_mismatch", F.col("expected_total").isNull() | 
                (F.abs(F.col("total_amount") - F.col("expected_total")) > 0.05))

# --- 3. THE MASTER SPLIT ---
df_master = df_items_tested.join(df_orders_final_test, "order_id", "inner") \
    .withColumn("order_product_id", F.concat_ws("-", "order_id", "product_id"))

flags = ["flag_missing_product", "flag_bad_values", "flag_price_mismatch", 
         "flag_duplicate_order", "flag_invalid_date", "flag_total_mismatch", "flag_invalid_location"]

quarantine_filter = " OR ".join([f"{f} = true" for f in flags])

quarantine_df = df_master.filter(quarantine_filter)
silver_df = df_master.filter(f"NOT ({quarantine_filter})")

# --- 4. PREPARE TABLES ---
silver_orders = silver_df.select("order_date","order_id", "customer_id", "total_amount", "shipping_location_norm").distinct()
silver_items = silver_df.select("order_date","order_id", "product_id", "order_product_id", "quantity", "unit_price")

quarantine_orders = quarantine_df.select("order_date","order_id", "customer_id", "total_amount","expected_total", "shipping_location_norm", 
                                         "flag_duplicate_order", "flag_invalid_date", "flag_total_mismatch", "flag_invalid_location")
quarantine_items = quarantine_df.select("order_date","order_id", "product_id", "order_product_id", "quantity", "unit_price", "ref_price",
                                        "flag_missing_product", "flag_bad_values", "flag_price_mismatch")

# --- 5. OVERWRITE DUCKDB (VIA PANDAS BRIDGE) ---
print("🚀 Syncing everything to DuckDB...")

# Convert to Pandas (This works because DuckDB can natively scan Pandas objects)
pdf_so = silver_orders.toPandas()
pdf_si = silver_items.toPandas()
pdf_qo = quarantine_orders.toPandas()
pdf_qi = quarantine_items.toPandas()

con = duckdb.connect(DUCKDB_PATH)

# Use DuckDB's ability to see the pandas variables in the local scope
con.execute("CREATE OR REPLACE TABLE silver_orders AS SELECT * FROM pdf_so")
con.execute("CREATE OR REPLACE TABLE silver_items AS SELECT * FROM pdf_si")
con.execute("CREATE OR REPLACE TABLE quarantine_orders AS SELECT * FROM pdf_qo")
con.execute("CREATE OR REPLACE TABLE quarantine_items AS SELECT * FROM pdf_qi")

con.close()
print(f"🏁 DONE! Silver: {len(pdf_so)} | Quarantine: {len(pdf_qo)}")
spark.stop()