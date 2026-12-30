
import pandas as pd
import os

# Read original historical orders
orders = pd.read_csv("data/orders.csv")

# Simulated initial ingestion timestamp
baseline_timestamp = "2026-12-26 00:00:00"

# Add pipeline metadata
orders["created_at"] = baseline_timestamp
orders["updated_at"] = baseline_timestamp

# Create output directory
os.makedirs("data/incremental", exist_ok=True)

# Save separate baseline dataset
output_file = "data/incremental/baseline_orders.csv"

orders.to_csv(output_file, index=False)

print("Baseline dataset created successfully!")
print("Total records:", len(orders))
print(orders.head())
