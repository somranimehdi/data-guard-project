import pandas as pd
import random
from datetime import datetime, timedelta

# 1. Load Master Data
products_df = pd.read_csv("/home/mehdi/data-guard-project/data/products_cleaned.csv")
# Converting to a list of dicts makes sampling much faster for 1M rows
product_list = products_df.to_dict('records')

TUNISIAN_CITIES = [
    "Ariana", "Béja", "Ben Arous", "Bizerte", "Gabès", "Gafsa", "Jendouba", 
    "Kairouan", "Kasserine", "Kébili", "Kef", "Mahdia", "Manouba", "Médenine", 
    "Monastir", "Nabeul", "Sfax", "Sidi Bouzid", "Siliana", "Sousse", 
    "Tataouine", "Tozeur", "Tunis", "Zaghouan"
]
PAYMENT_METHODS = ["Cash on Delivery", "Credit Card", "Konnect", "Flouci"]

NUM_ORDERS = 1000000 

orders = []
order_items = []

print(f"🏗️  Building 1,000,000 consistent Tunisian orders...")

for i in range(1, NUM_ORDERS + 1):
    # Order metadata
    cust_id = random.randint(1, 500000)
    # Date range: from Jan 2024 up to today
    order_date = (datetime(2024, 1, 1) + timedelta(days=random.randint(0, 700))).strftime('%Y-%m-%d')
    location = random.choice(TUNISIAN_CITIES)
    
    # --- Generate Items ---
    num_items = random.randint(1, 4)
    order_total = 0
    
    # Sample products without replacement for a single order (prevents duplicate product_ids in one order)
    selected_products = random.sample(product_list, num_items)
    
    for prod in selected_products:
        qty = random.randint(1, 3)
        price = float(prod['price'])
        line_total = qty * price
        order_total += line_total
        
        # FIX: Using the Composite Key Standard
        order_items.append({
            "order_item_id": f"{i}_{prod['product_id']}",
            "order_id": i,
            "product_id": prod['product_id'],
            "quantity": qty,
            "unit_price": price
        })

    # --- Generate Order Header ---
    orders.append({
        "order_id": i,
        "customer_id": cust_id,
        "order_date": order_date,
        "total_amount": round(order_total, 2),
        "payment_method": random.choice(PAYMENT_METHODS),
        "shipping_location": location
    })

    # Progress tracker
    if i % 200000 == 0:
        print(f"✅ Reached {i} orders...")

# 2. Save the Clean Historical Files
print("💾 Saving files to CSV...")
pd.DataFrame(orders).to_csv("/home/mehdi/data-guard-project/data/orders_cleaned.csv", index=False)
pd.DataFrame(order_items).to_csv("/home/mehdi/data-guard-project/data/order_items_cleaned.csv", index=False)

print(f"🚀 Done! Generated 1M orders and {len(order_items)} items.")