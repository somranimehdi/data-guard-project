# Duplicated
from pyspark.sql import Window
from pyspark.sql import functions as F

# Load the Bronze "Brute" data
df_orders = spark.read.parquet("/home/mehdi/data-guard-project/data/bronze/bronze_orders")
df_items = spark.read.parquet("/home/mehdi/data-guard-project/data/bronze/bronze_items")

# Load the Catalog (The Truth)
df_catalog = spark.read.csv("/home/mehdi/data-guard-project/data/products_cleaned.csv", header=True, inferSchema=True) \
    .select(F.col("product_id").alias("ref_pid"), F.col("price").alias("ref_price"))

print(f"Orders: {df_orders.count()} | Items: {df_items.count()}")
# 1. Define the Window to find duplicates
order_window = Window.partitionBy("order_id").orderBy("order_id")

# 2. Add the flag 'is_duplicate_order'
# If row_number > 1, it means we've seen this ID before in this batch
df_orders_test = df_orders.withColumn("row_num", F.row_number().over(order_window)) \
    .withColumn("flag_duplicate_order", F.when(F.col("row_num") > 1, True).otherwise(False))

# 3. VERIFY: Show me only the duplicates found
df_orders_test.filter(F.col("flag_duplicate_order") == True).select("order_id", "customer_id", "flag_duplicate_order").show()

# Integrity Check
# 1. Join items with the catalog (Left Join)
# We use a left join so we keep all items, even the ones that don't match
items_ref_check = df_items.join(df_catalog, df_items.product_id == df_catalog.ref_pid, "left")

# 2. Add the flag 'flag_missing_product'
# If ref_pid is null, it means the product_id was not found in the catalog
df_items_test = items_ref_check.withColumn(
    "flag_missing_product", 
    F.when(F.col("ref_pid").isNull(), True).otherwise(False)
)

# 3. VERIFY: Count how many "Ghost Products" we have
df_items_test.groupBy("flag_missing_product").count().show()

# Date Checking

df_orders_test = df_orders_test.withColumn("order_date_converted", 
    F.to_timestamp(F.col("order_date"), "yyyy-MM-dd")
)

# 2. Add the flag 'flag_invalid_date'
# It's bad if the date is NULL after conversion or if the original was empty
df_orders_test = df_orders_test.withColumn(
    "flag_invalid_date",
    F.when(F.col("order_date_converted").isNull() | (F.col("order_date") == ""), True).otherwise(False)
)

# 3. VERIFY: Check for any True flags
df_orders_test.groupBy("flag_invalid_date").count().show()
# 1. Update the flag with the new logical bounds
df_orders_test = df_orders_test.withColumn(
    "flag_invalid_date",
    F.when(
        F.col("order_date_converted").isNull() | 
        (F.col("order_date_converted") < "2024-01-01") | 
        (F.col("order_date_converted") > F.current_date()), 
        True
    ).otherwise(False)
)

# 2. VERIFY: Let's see the specific dates that failed
df_orders_test.filter(F.col("flag_invalid_date") == True) \
    .select("order_id", "order_date", "flag_invalid_date").show(10)

 # Item Price Check
 # Adding the flag for negative or zero values
df_items_test = df_items_test.withColumn(
    "flag_bad_values",
    F.when((F.col("quantity") <= 0) | (F.col("unit_price") <= 0), True).otherwise(False)
)

# VERIFY: Look for any items that failed this logic
print("Records failing Check #4:")
df_items_test.filter(F.col("flag_bad_values") == True) \
    .select("order_id", "product_id", "quantity", "unit_price").show()

# SUMMARY:
df_items_test.groupBy("flag_bad_values").count().show()

# Unit Price Check (To Combine with Item Price check if it's negative)


# 1. Add the flag for Price Mismatch
# We use a 0.05 tolerance to account for minor rounding issues
df_items_test = df_items_test.withColumn(
    "flag_price_mismatch",
    F.when(
        F.abs(F.col("unit_price") - F.col("ref_price")) > 0.05, 
        True
    ).otherwise(False)
)

# 2. VERIFY: Show me the gap between catalog and order price for failures
df_items_test.filter(F.col("flag_price_mismatch") == True) \
    .select("order_id", "product_id", "unit_price", "ref_price", "flag_price_mismatch") \
    .show(10)

# 3. SUMMARY:
df_items_test.groupBy("flag_price_mismatch").count().show()



# Order full price mismatch check
reconciled_totals = df_items_test.filter(
    (F.col("flag_missing_product") == False) & 
    (F.col("flag_bad_values") == False)
).groupBy("order_id").agg(
    F.round(F.sum(F.col("quantity") * F.col("ref_price")), 2).alias("expected_total")
)

# Join the sum back to the orders
df_orders_test = df_orders_test.join(reconciled_totals, "order_id", "left")

# Create the flag
df_orders_test = df_orders_test.withColumn(
    "flag_total_mismatch",
    F.when(
        (F.col("expected_total").isNull()) | 
        (F.abs(F.col("total_amount") - F.col("expected_total")) > 0.05), 
        True
    ).otherwise(False)
)

# Show the difference for failing orders
df_orders_test.filter(F.col("flag_total_mismatch") == True) \
    .select("order_id", "total_amount", "expected_total", "flag_total_mismatch") \
    .show(10)

# Summary
df_orders_test.groupBy("flag_total_mismatch").count().show()

# Geography check
tunisian_governorates = [
    "Tunis", "Ariana", "Ben Arous", "Manouba", "Nabeul", "Zaghouan", "Bizerte", 
    "Beja", "Jendouba", "Le Kef", "Siliana", "Kairouan", "Kassérine", "Sidi Bouzid", 
    "Sousse", "Monastir", "Mahdia", "Sfax", "Gafsa", "Tozeur", "Kebili", "Gabes", 
    "Medenine", "Tataouine"
]
clean_govs = [g.lower().replace('é', 'e').replace('è', 'e') for g in tunisian_governorates]

df_orders_test = df_orders_test.withColumn(
    "flag_invalid_location",
    F.when(
        ~F.lower(
            F.translate(F.col("shipping_location"), "éè", "ee")
        ).isin(clean_govs), 
        True
    ).otherwise(False)
)
# Show me which "weird" locations were caught
df_orders_test.filter(F.col("flag_invalid_location") == True) \
    .select("order_id", "shipping_location", "flag_invalid_location") \
    .show(10)

# Summary
df_orders_test.groupBy("flag_invalid_location").count().show()



# Select all our flags and the main info
df_orders_diagnostic = df_orders_test.select(
    "order_id",
    "customer_id",
    "total_amount",
    "expected_total",
    "shipping_location",
    "flag_duplicate_order",
    "flag_invalid_date",
    "flag_total_mismatch",
    "flag_invalid_location"
)

# Show a snapshot of the health check
print("--- ORDER HEALTH DIAGNOSTIC ---")
df_orders_diagnostic.show(10, False)


# Select all item flags and relevant prices
df_items_diagnostic = df_items_test.select(
    "order_id",
    "product_id",
    "unit_price",
    "ref_price",
    "quantity",
    "flag_missing_product",
    "flag_bad_values",
    "flag_price_mismatch"
)

print("--- ITEM HEALTH DIAGNOSTIC ---")
df_items_diagnostic.show(10, False)

df_master_diagnostic = df_items_diagnostic.join(df_orders_diagnostic, "order_id", "inner")
df_master_diagnostic = df_master_diagnostic.withColumn(
    "order_product_id", 
    F.concat_ws("-", F.col("order_id"), F.col("product_id"))
)



# Create a list of all flag columns to check
flags = [
    "flag_missing_product", "flag_bad_values", "flag_price_mismatch",
    "flag_duplicate_order", "flag_invalid_date", "flag_total_mismatch", 
    "flag_invalid_location"
]

# 1. QUARANTINE: If ANY flag is True
# We use 'stacking' OR conditions
quarantine_df = df_master_diagnostic.filter(
    " OR ".join([f"{c} = true" for c in flags])
)

# 2. SILVER: If ALL flags are False
silver_df = df_master_diagnostic.filter(
    " AND ".join([f"{c} = false" for c in flags])
)

# VERIFY the counts
print(f"☣️  Quarantine Count: {quarantine_df.count()}")
print(f"✨ Silver Count: {silver_df.count()}")

silver_orders = silver_df.select(
    "order_id", 
    "customer_id", 
    "total_amount", 
    "shipping_location"
).distinct()

silver_items = silver_df.select(
    "order_id", 
    "product_id", 
    "quantity", 
    "unit_price"
)

print(f"✅ Final Silver Orders (Headers): {silver_orders.count()}")
print(f"📦 Final Silver Items (Lines): {silver_items.count()}")

quarantine_orders = quarantine_df.select(
    "order_id", 
    "customer_id", 
    "total_amount", 
    "shipping_location",
    "flag_duplicate_order",
    "flag_invalid_date",
    "flag_total_mismatch",
    "flag_invalid_location"
)

quarantine_items = quarantine_df.select(
    "order_id",
    "product_id",
    "order_product_id",
    "quantity",
    "unit_price",
    "ref_price",
    "flag_missing_product",
    "flag_bad_values",
    "flag_price_mismatch"
)