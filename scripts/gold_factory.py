import duckdb
import os

# Ensure the gold directory exists
os.makedirs("/home/mehdi/data-guard-project/data/gold", exist_ok=True)

# Connect to your existing warehouse
con = duckdb.connect('/home/mehdi/data-guard-project/data/warehouse.db')

print("📀 Creating Final Gold KPIs using Warehouse Tables...")

# Using the silver_orders, silver_items, and product tables already in DuckDB
con.execute("""
    CREATE OR REPLACE TABLE gold_final_metrics AS
    SELECT 
        o.shipping_location_norm AS governorate,
        p.category,
        p.brand,
        o.order_date::DATE AS sales_date,
        -- Aggregations
        COUNT(DISTINCT o.customer_id) AS unique_customers,
        COUNT(DISTINCT o.order_id) AS total_orders,
        SUM(i.quantity) AS total_quantity_sold,
        ROUND(SUM(i.quantity * i.unit_price), 2) AS total_revenue
    FROM silver_orders o
    JOIN silver_items i ON o.order_id = i.order_id
    JOIN products p ON i.product_id = p.product_id
    GROUP BY 1, 2, 3, 4
    ORDER BY sales_date DESC, total_revenue DESC;
""")

# Export for PowerBI
con.execute("""
    COPY gold_final_metrics 
    TO '/home/mehdi/data-guard-project/data/gold/bi_ready_metrics.parquet' 
    (FORMAT PARQUET);
""")

# Final check print
res = con.execute("SELECT COUNT(*) FROM gold_final_metrics").fetchone()
print(f"✅ Gold KPIs created with {res[0]} rows.")
print("✅ Parquet exported to: /home/mehdi/data-guard-project/data/gold/bi_ready_metrics.parquet")

con.close()