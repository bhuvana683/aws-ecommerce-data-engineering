import pandas as pd

baseline = pd.read_csv("data/incremental/baseline_orders.csv")
batch = pd.read_csv("data/incremental/upsert_batch.csv")

baseline_ids = set(baseline["order_id"])
batch_ids = set(batch["order_id"])

# Separate updates and inserts
updates = batch[batch["order_id"].isin(baseline_ids)]
inserts = batch[~batch["order_id"].isin(baseline_ids)]

# Check whether update records really changed
baseline_status = baseline.set_index("order_id")["order_status"]

changed_status = updates[
    updates.apply(
        lambda row: row["order_status"] != baseline_status[row["order_id"]],
        axis=1
    )
]

print("Total batch records:", len(batch))
print("Update records:", len(updates))
print("New insert records:", len(inserts))
print("Duplicate order IDs:", batch["order_id"].duplicated().sum())
print("Missing values:", batch.isnull().sum().sum())
print("Updates with changed status:", len(changed_status))

print("\nUpdate sample:")
print(updates[["order_id", "order_status"]].head())

print("\nInsert sample:")
print(inserts[["order_id", "order_status"]].head())