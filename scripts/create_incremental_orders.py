
import pandas as pd
import random
import os

# Read the original customer data
customers = pd.read_csv("data/customers.csv")

# Get valid customer IDs
customer_ids = customers["customer_id"].tolist()

# Generate 100 new orders
new_orders = []

for i in range(10001, 10101):
    customer_id = random.choice(customer_ids)
    amount = round(random.uniform(500, 10000), 2)

    new_orders.append({
        "order_id": f"ORD{i:05d}",
        "customer_id": customer_id,
        "order_date": "2026-12-27",
        "order_status": "Pending",
        "total_amount": amount,
        "created_at": "2026-12-27 21:30:00",
        "updated_at": "2026-12-27 21:30:00"
    })

# Convert to DataFrame
new_orders_df = pd.DataFrame(new_orders)

# Save separately
os.makedirs("data/incremental", exist_ok=True)

new_orders_df.to_csv(
    "data/incremental/incoming_orders.csv",
    index=False
)

print("Incoming orders created successfully!")
print("Total new orders:", len(new_orders_df))
print(new_orders_df.head())
