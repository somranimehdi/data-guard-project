import pandas as pd
import duckdb

con = duckdb.connect('../data/warehouse.db')

# Update filenames to the cleaned versions we just made
static_tables = {
    'products': 'products_cleaned.csv',
    'customers': 'customers_cleaned.csv'
}

for table_name, file_name in static_tables.items():
    try:
        df = pd.read_csv(f'../data/{file_name}')
        con.execute(f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM df")
        print(f"✅ {table_name} loaded into DuckDB from {file_name}.")
    except Exception as e:
        print(f"❌ Error loading {table_name}: {e}")

con.close()