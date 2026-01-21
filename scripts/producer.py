import json
import time
import random
import pandas as pd
from datetime import datetime, timedelta
from kafka import KafkaProducer

# 1. Setup Producer
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda x: json.dumps(x).encode('utf-8')
)

# 2. Configuration & Master Data
TUNISIAN_GOVERNORATES = [
    "Tunis", "Sfax", "Sousse", "Kairouan", "Bizerte", "Gabès", "Ariana", "Gafsa", 
    "Monastir", "Ben Arous", "Kasserine", "Médenine", "Nabeul", "Tataouine", 
    "Beja", "Kef", "Mahdia", "Sidi Bouzid", "Jendouba", "Tozeur", "Manouba", 
    "Siliana", "Zaghouan", "Kebili"
]

# Load your catalog to get valid IDs and base prices
products_df = pd.read_csv('/home/mehdi/data-guard-project/data/products_cleaned.csv')
order_id_counter = 1107080

# ---------------------------------------------------------
# 🛠️ ADVANCED GLITCH REGISTRY (Modular Chaos)
# ---------------------------------------------------------

def glitch_date_period(data):
    """Generates dates in a wide range: 2020 (Historical) to 2030 (Future)"""
    chance = random.random()
    if chance < 0.001:
        # Time Traveler: Random date between 2027 and 2030
        days_ahead = random.randint(365, 365*4)
        data["order_date"] = (datetime.now() + timedelta(days=days_ahead)).strftime('%Y-%m-%d')
    elif chance < 0.001:
        # Historical Data: Random date from 2 years ago
        days_back = random.randint(365, 365*2)
        data["order_date"] = (datetime.now() - timedelta(days=days_back)).strftime('%Y-%m-%d')
    return data

def glitch_location_mess(data):
    """Mixes None, International cities, and Dirty Strings for Normalization"""
    chance = random.random()
    if chance < 0.001:
        data["shipping_location"] = None
    elif chance < 0.001:
        data["shipping_location"] = random.choice(["Paris", "Berlin", "ALASKA", "Dubai"])
    elif chance < 0.001:
        # Dirty strings to test Spark String Normalization (Regex/Initcap)
        dirty_locs = ["BEJA", "TUNIS", "ariana", "sfax_CITY", "  Sousse  ", "kairouan-TUN"]
        data["shipping_location"] = random.choice(dirty_locs)
    return data

def glitch_ghost_product_range(item):
    """Sends Product IDs that don't exist in the catalog (Referential Integrity Check)"""
    if random.random() < 0.001:
        item["product_id"] = random.randint(6000, 999999)
    return item

def glitch_quantity_extremes(item):
    """Sends Negative, Zero, or Bot-Level quantities"""
    chance = random.random()
    if chance < 0.001:
        item["quantity"] = random.randint(-50, 0)
    elif chance < 0.001:
        item["quantity"] = random.randint(5000, 10000) # Bot Anomaly
    return item

def glitch_negative_price(item):
    """5% chance to send a negative unit price"""
    if random.random() < 0.001:
        item["unit_price"] = item["unit_price"] * -1
    return item

def glitch_broken_total(order_data, actual_calculated_total):
    """10% chance to send a total_amount that DOES NOT match item sums"""
    if random.random() < 0.001:
        # Send fake totals (Zero or hardcoded outliers)
        order_data["total_amount"] = random.choice([0.0, 99999.99, round(actual_calculated_total / 2, 2)])
    else:
        order_data["total_amount"] = round(actual_calculated_total, 2)
    return order_data

# Register the logic
ORDER_GLITCHES = [glitch_date_period, glitch_location_mess]
ITEM_GLITCHES = [glitch_ghost_product_range, glitch_quantity_extremes, glitch_negative_price]

print(f"🚀 FINANCIAL CHAOS PRODUCER RUNNING...")

# ---------------------------------------------------------
# 🏃 MAIN STREAMING LOOP
# ---------------------------------------------------------

try:
    while True:
        # A. Customer Logic (Existing vs New Arrivals)
        # 1-500,000 are existing, 500,001+ are new acquisitions for the GOLD layer
        customer_id = random.randint(1, 750000)
        order_id = order_id_counter
        
        # B. Prepare Base Order
        order_data = {
            "order_id": order_id,
            "customer_id": customer_id,
            "order_date": datetime.now().strftime('%Y-%m-%d'),
            "total_amount": 0.0, # Placeholder
            "payment_method": random.choice(["Cash", "Card", "Konnect", "Flouci"]),
            "shipping_location": random.choice(TUNISIAN_GOVERNORATES)
        }

        # Apply Order Glitches
        for glitch in ORDER_GLITCHES: 
            order_data = glitch(order_data)

        # C. Generate Items for this Order
        num_items = random.randint(1, 4)
        actual_total_sum = 0
        
        for _ in range(num_items):
            prod = products_df.sample(1).iloc[0]
            item_data = {
                "order_id": order_id,
                "product_id": int(prod['product_id']),
                "quantity": random.randint(1, 5),
                "unit_price": float(prod['price'])
            }
            
            # Apply Item Glitches (Ghost IDs, Negatives, Bot Quantities)
            for glitch in ITEM_GLITCHES: 
                item_data = glitch(item_data)
            
            # Record the "Real" math for the items
            actual_total_sum += (item_data["unit_price"] * item_data["quantity"])
            producer.send('items_topic', value=item_data)

        # D. Apply Financial Glitch (Mismatching Totals)
        order_data = glitch_broken_total(order_data, actual_total_sum)
        
        # E. Final Dispatch
        producer.send('orders_topic', value=order_data)
        
        # 5% chance of a double-send (Idempotency test)
        if random.random() < 0.05:
            producer.send('orders_topic', value=order_data)

        print(f"📤 Order {order_id} | Cust: {customer_id} | Total: {order_data['total_amount']} | Loc: {order_data['shipping_location']}")
        
        order_id_counter += 1
        time.sleep(0.3) 

except KeyboardInterrupt:
    print("\n🛑 Producer stopped by user.")