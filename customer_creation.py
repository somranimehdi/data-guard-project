import pandas as pd
import numpy as np
import random
from datetime import datetime, timedelta

# 1. Configuration
NUM_CUSTOMERS = 500000
TUNISIAN_CITIES =  [
    "Ariana", "Béja", "Ben Arous", "Bizerte", "Gabès", "Gafsa", "Jendouba", 
    "Kairouan", "Kasserine", "Kébili", "Kef", "Mahdia", "Manouba", "Médenine", 
    "Monastir", "Nabeul", "Sfax", "Sidi Bouzid", "Siliana", "Sousse", 
    "Tataouine", "Tozeur", "Tunis", "Zaghouan"
]
# 2. Setup Data
print(f"🌍 Generating {NUM_CUSTOMERS} Tunisian customers...")

# Generate Random Names (Simplified for speed)
first_names = ["Mehdi", "Amine", "Sami", "Youssef","Mohammed" ,"Anis", "Myriam", "Selima", "Fatma", "Ines", "Hedi","Aziz","Nesryne","Fathi","Yassine","Ibrahim"]
last_names = ["Ben Salem", "Trabelsi","Boughanmi","Achouri", "Gharbi", "Ayari", "Dridi","Cherif", "Zidi", "Hammami","el Behi","Ennaifer","Sammoud","Ben Ali",""]

def generate_signup_date():
    start_date = datetime(2020, 1, 1)
    end_date = datetime(2025, 12, 31)
    time_between = end_date - start_date
    days_between = time_between.days
    random_days = random.randrange(days_between)
    return (start_date + timedelta(days=random_days)).strftime('%Y-%m-%d')

# Create the data
data = []
for i in range(1, NUM_CUSTOMERS + 1):
    f_name = random.choice(first_names)
    l_name = random.choice(last_names)
    
    data.append({
        "customer_id": i,
        "name": f"{f_name} {l_name}",
        "email": f"{f_name.lower()}.{l_name.replace(' ', '').lower()}{i}@example.tn",
        "gender": random.choice(["M", "F"]),
        "signup_date": generate_signup_date(),
        "location": random.choice(TUNISIAN_CITIES)
    })

# 3. Save to CSV
df_customers = pd.DataFrame(data)
df_customers.to_csv("/home/mehdi/data-guard-project/data/customers_cleaned.csv", index=False)

print(f"✅ Success! 500k customers saved to customers_cleaned.csv.")