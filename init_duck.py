import duckdb

# This creates the file 'data/warehouse.db' if it doesn't exist
conn = duckdb.connect('data/warehouse.db')

# Create a simple table to test permanence
conn.execute("CREATE TABLE IF NOT EXISTS heart_beat (timestamp TIMESTAMP)")
conn.execute("INSERT INTO heart_beat VALUES (now())")

# Close the connection
conn.close()
print("✅ Local database initialized at data/warehouse.db")