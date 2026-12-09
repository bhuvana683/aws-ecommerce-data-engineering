
import pandas as pd
import random
from pathlib import Path
from datetime import date, timedelta

# 1. Make the data reproducible
random.seed(42)

# 2. Find the project data folder
PROJECT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_DIR / "data"
DATA_DIR.mkdir(exist_ok=True)

# 3. Sample values
first_names = [
    "Arun", "Priya", "Rahul", "Divya", "Karthik",
    "Ananya", "Vijay", "Meena", "Ravi", "Sneha",
    "Suresh", "Kavya", "Ajay", "Nisha", "Deepak"
]

last_names = [
    "Kumar", "Sharma", "Reddy", "Iyer", "Patel",
    "Rao", "Singh", "Nair", "Das", "Verma"
]

cities = [
    "Chennai", "Bangalore", "Hyderabad", "Mumbai",
    "Delhi", "Pune", "Coimbatore", "Kochi",
    "Kolkata", "Ahmedabad"
]

categories = [
    "Electronics", "Clothing", "Home",
    "Books", "Sports", "Beauty"
]

payment_methods = [
    "UPI", "Credit Card", "Debit Card", "Net Banking"
]

order_statuses = [
    "Pending", "Processing", "Shipped",
    "Delivered", "Cancelled"
]

# 4. Generate 2,000 customers
customers = []

for i in range(1, 2001):
    first = random.choice(first_names)
    last = random.choice(last_names)

    customers.append({
        "customer_id": f"CUST{i:05d}",
        "customer_name": f"{first} {last}",
        "city": random.choice(cities),
        "email": f"customer{i}@example.com"
    })

customers_df = pd.DataFrame(customers)

# 5. Generate 200 products
products = []

for i in range(1, 201):
    category = random.choice(categories)

    products.append({
        "product_id": f"PROD{i:04d}",
        "product_name": f"{category} Item {i:03d}",
        "category": category,
        "price": round(random.uniform(100, 50000), 2),
        "stock_quantity": random.randint(0, 500)
    })

products_df = pd.DataFrame(products)

# 6. Generate 10,000 orders and their order items
orders = []
order_items = []
payments = []

start_date = date(2025, 1, 1)

for i in range(1, 10001):

    order_id = f"ORD{i:05d}"

    customer = random.choice(customers)
    order_date = start_date + timedelta(
        days=random.randint(0, 364)
    )

    order_status = random.choices(
        order_statuses,
        weights=[10, 15, 20, 45, 10]
    )[0]

    # Each order contains 1 to 4 different products
    number_of_items = random.randint(1, 4)

    selected_products = random.sample(
        products, number_of_items
    )

    order_total = 0

    for item_number, product in enumerate(selected_products, start=1):

        quantity = random.randint(1, 3)
        unit_price = product["price"]

        item_total = round(quantity * unit_price, 2)
        order_total += item_total

        order_items.append({
            "order_item_id": f"{order_id}-ITEM{item_number}",
            "order_id": order_id,
            "product_id": product["product_id"],
            "quantity": quantity,
            "unit_price": unit_price,
            "item_total": item_total
        })

    order_total = round(order_total, 2)

    orders.append({
        "order_id": order_id,
        "customer_id": customer["customer_id"],
        "order_date": order_date.isoformat(),
        "order_status": order_status,
        "total_amount": order_total
    })

    payment_status = (
        "Refunded" if order_status == "Cancelled"
        else random.choices(
            ["Paid", "Pending"],
            weights=[95, 5]
        )[0]
    )

    payments.append({
        "payment_id": f"PAY{i:05d}",
        "order_id": order_id,
        "payment_method": random.choice(payment_methods),
        "payment_amount": order_total,
        "payment_status": payment_status
    })

# 7. Convert lists into Pandas DataFrames
orders_df = pd.DataFrame(orders)
order_items_df = pd.DataFrame(order_items)
payments_df = pd.DataFrame(payments)

# 8. Save all five datasets as CSV files
customers_df.to_csv(DATA_DIR / "customers.csv", index=False)
products_df.to_csv(DATA_DIR / "products.csv", index=False)
orders_df.to_csv(DATA_DIR / "orders.csv", index=False)
order_items_df.to_csv(DATA_DIR / "order_items.csv", index=False)
payments_df.to_csv(DATA_DIR / "payments.csv", index=False)

# 9. Display generated record counts
print("E-commerce datasets generated successfully!")
print("---------------------------------------------")
print("Customers:", len(customers_df))
print("Products:", len(products_df))
print("Orders:", len(orders_df))
print("Order Items:", len(order_items_df))
print("Payments:", len(payments_df))
print("---------------------------------------------")
print("CSV files saved in:", DATA_DIR)

