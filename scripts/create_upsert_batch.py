
import pandas as pd
import random
import os

# Read baseline orders
baseline = pd.read_csv("data/incremental/baseline_orders.csv")

# Read customer data
customers = pd.read_csv("data/customers.csv")
customer_ids = customers["customer_id"].tolist()

# Select 10 existing orders to update
updates = baseline[
    baseline["order_status"] != "Delivered"
].sample(10, random_state=42).copy()

# Change their status and amount
updates["order_status"] = "Delivered"
updates["total_amount"] = [
    round(random.uniform(1000, 10000), 2)
    for _ in range(10)
]

# Preserve created_at; update updated_at
updates["updated_at"] = "2026-12-28 10:00:00"

# Generate 10 new orders
new_orders = []

for i in range(10101, 10111):
    new_orders.append({
        "order_id": f"ORD{i:05d}",
        "customer_id": random.choice(customer_ids),
        "order_date": "2026-12-28",
        "order_status": "Pending",
        "total_amount": round(random.uniform(500, 10000), 2),
        "created_at": "2026-12-28 10:00:00",
        "updated_at": "2026-12-28 10:00:00"
    })

new_df = pd.DataFrame(new_orders)

# Combine updates and new orders
batch = pd.concat([updates, new_df], ignore_index=True)

# Save separately
os.makedirs("data/incremental", exist_ok=True)

batch.to_csv(
    "data/incremental/upsert_batch.csv",
    index=False
)

print("UPSERT batch created!")
print("Total incoming records:", len(batch))
print("Existing orders to update:", len(updates))
print("New orders to insert:", len(new_df))
print(batch.head())
