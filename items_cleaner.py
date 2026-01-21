import pandas as pd
import random

# 1. Configuration
categories = {
    "Electronics": ["Wireless Earbuds", "Bluetooth Headphones", "USB-C Cable", "Wifi Extender", "Fast Charger"],
    "Books": ["Harry Potter", "The Lord of the Rings", "The Hunger Games", "Data Engineering 101"],
    "Desk": ["Box of Pens", "Mechanical Pencils", "Eraser Pack", "Notebook"],
    "Home": ["Wooden Table", "Plastic Flower Pot", "Floor Lamp", "Area Rug"]
}

brands_pool = ["Brand-A", "Brand-B", "Brand-C", "Brand-D", "Brand-E", "Brand-F"]

def get_price_range(item):
    # Defining logic for specific items
    if "Table" in item: return (150.0, 500.0)
    if "Cable" in item or "Charger" in item: return (10.0, 35.0)
    if "Earbuds" in item or "Headphones" in item: return (30.0, 150.0)
    if "Book" in item or "Harry" in item or "Lord" in item: return (15.0, 45.0)
    if item in ["Box of Pens", "Notebook"]: return (3.0, 12.0)
    return (5.0, 25.0) # Default

# 2. Generate Data
catalog = []
product_id = 1

for category, items in categories.items():
    for item in items:
        # Books usually only have one "Brand" (Publisher), 
        # but for other categories, we pick 2 or 3 random brands
        num_brands = 1 if category == "Books" else random.randint(2, 3)
        selected_brands = random.sample(brands_pool, num_brands)
        
        for brand in selected_brands:
            min_p, max_p = get_price_range(item)
            # Each brand can have a slightly different price for the same type of item
            price = round(random.uniform(min_p, max_p), 2)
            
            catalog.append({
                "product_id": product_id,
                "product_name": item,
                "category": category,
                "price": price,
                "brand": brand
            })
            product_id += 1

# 3. Save
df_clean = pd.DataFrame(catalog)
df_clean.to_csv("/home/mehdi/data-guard-project/data/products_cleaned.csv", index=False)

print(f"✅ Catalog Revamped!")
print(f"Total Unique Products: {len(df_clean)}")
print(df_clean.head(10))