
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_date, abs, current_timestamp


# Create Spark session
spark = SparkSession.builder \
    .appName("EcommerceDataQuality") \
    .getOrCreate()

# Locate the project folder
project_dir = Path(__file__).resolve().parents[1]

# Read customers CSV
customers_path = project_dir / "data" / "customers.csv"

df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(str(customers_path))




# Read orders CSV
orders_path = project_dir / "data" / "orders.csv"

orders_df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(str(orders_path))

# Display orders data
orders_df.show(5)

orders_df.printSchema()

# STEP 7: Find missing order IDs
null_order_ids = orders_df.filter(
    col("order_id").isNull()
)

null_order_ids.show()

print("Null order IDs:", null_order_ids.count())

# STEP 8: Find duplicate order IDs

duplicate_order_ids = orders_df.groupBy("order_id") \
    .count() \
    .filter(col("count") > 1)

duplicate_order_ids.show()

# Count duplicate groups
duplicate_order_groups = duplicate_order_ids.count()

# Count extra duplicate records
duplicate_order_records = duplicate_order_ids \
    .selectExpr("SUM(count - 1) AS total") \
    .first()["total"]

print("Duplicate order ID groups:", duplicate_order_groups)
print("Extra duplicate order records:", duplicate_order_records or 0)

'''# STEP 9: Find negative order amounts
negative_amounts = orders_df.filter(
    col("total_amount") < 0
)

negative_amounts.show()

print("Negative order amounts:", negative_amounts.count()) '''

# STEP 14: Find zero or negative order amounts
invalid_amounts = orders_df.filter(
    col("total_amount") <= 0
)

invalid_amounts.show()

print("Invalid order amounts:", invalid_amounts.count())

# STEP 15: Find unusually high order amounts
high_value_orders = orders_df.filter(
    col("total_amount") > 500000
)

high_value_orders.show()

print("High-value orders:", high_value_orders.count())

# STEP 10: Find orders with missing customer IDs

print("STEP 10 is running...")

null_order_customers = orders_df.filter(
    col("customer_id").isNull()
)

null_order_customers.show()

print("Orders with null customer IDs:", null_order_customers.count())



# STEP 11: Find orders with customer IDs missing from customers table
unmatched_orders = orders_df.join(
    df.select("customer_id"),
    on="customer_id",
    how="left_anti"
)

unmatched_orders.show()

print("Orders with unmatched customer IDs:", unmatched_orders.count())

# STEP 12: Find invalid order statuses
valid_statuses = [
    "Delivered",
    "Shipped",
    "Processing",
    "Cancelled",
    "Pending"
]

invalid_statuses = orders_df.filter(
    ~col("order_status").isin(valid_statuses)
)

invalid_statuses.show()

print("Invalid order statuses:", invalid_statuses.count())

# STEP 13: Find invalid order dates
invalid_order_dates = orders_df.filter(
    col("order_date").isNull() |
    (col("order_date") > current_date())
)

invalid_order_dates.show()

print("Invalid order dates:", invalid_order_dates.count())


# STEP 1: Find missing customer IDs
null_records = df.filter(
    col("customer_id").isNull()
)

null_records.show()

print("Null customer IDs:", null_records.count())

# ==========================================
# PRODUCTS DATA QUALITY VALIDATION
# ==========================================

# Read products CSV
products_path = project_dir / "data" / "products.csv"

products_df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(str(products_path))

# Display products
products_df.show(5)

# Display schema
products_df.printSchema()


# STEP 17: Find missing product IDs
null_product_ids = products_df.filter(
    col("product_id").isNull()
)

print("Null product IDs:", null_product_ids.count())


# STEP 18: Find duplicate product IDs
duplicate_product_ids = products_df.groupBy("product_id") \
    .count() \
    .filter(col("count") > 1)

duplicate_product_groups = duplicate_product_ids.count()

duplicate_product_records = duplicate_product_ids \
    .selectExpr("SUM(count - 1) AS total") \
    .first()["total"]

print("Duplicate product ID groups:", duplicate_product_groups)
print("Extra duplicate product records:", duplicate_product_records or 0)


# STEP 19: Find missing product names
invalid_product_names = products_df.filter(
    col("product_name").isNull() |
    (col("product_name") == "")
)

print("Invalid product names:", invalid_product_names.count())


# STEP 20: Find missing product categories
invalid_categories = products_df.filter(
    col("category").isNull() |
    (col("category") == "")
)

print("Invalid product categories:", invalid_categories.count())


# STEP 21: Find zero or negative product prices
invalid_product_prices = products_df.filter(
    col("price").isNull() |
    (col("price") <= 0)
)

print("Invalid product prices:", invalid_product_prices.count())


# STEP 22: Find negative stock quantities
invalid_stock = products_df.filter(
    col("stock_quantity").isNull() |
    (col("stock_quantity") < 0)
)

print("Invalid stock quantities:", invalid_stock.count())

# ==========================================
# ORDER ITEMS DATA QUALITY VALIDATION
# ==========================================

# Read order_items CSV
order_items_path = project_dir / "data" / "order_items.csv"

order_items_df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(str(order_items_path))

# Display sample records
order_items_df.show(5)

# Display schema
order_items_df.printSchema()


# STEP 23: Find missing order item IDs
null_item_ids = order_items_df.filter(
    col("order_item_id").isNull()
)

print("Null order item IDs:", null_item_ids.count())


# STEP 24: Find duplicate order item IDs
duplicate_item_ids = order_items_df.groupBy("order_item_id") \
    .count() \
    .filter(col("count") > 1)

print("Duplicate order item ID groups:", duplicate_item_ids.count())


# STEP 25: Find missing order IDs
null_item_order_ids = order_items_df.filter(
    col("order_id").isNull()
)

print("Null order IDs in order_items:", null_item_order_ids.count())


# STEP 26: Find missing product IDs
null_item_product_ids = order_items_df.filter(
    col("product_id").isNull()
)

print("Null product IDs in order_items:", null_item_product_ids.count())


# STEP 27: Validate quantity
invalid_quantities = order_items_df.filter(
    col("quantity").isNull() |
    (col("quantity") <= 0)
)

print("Invalid quantities:", invalid_quantities.count())


# STEP 28: Validate unit price
invalid_unit_prices = order_items_df.filter(
    col("unit_price").isNull() |
    (col("unit_price") <= 0)
)

print("Invalid unit prices:", invalid_unit_prices.count())


# STEP 29: Validate item total
invalid_item_totals = order_items_df.filter(
    col("item_total").isNull() |
    (col("item_total") <= 0)
)

print("Invalid item totals:", invalid_item_totals.count())

# STEP 30: Find order IDs that do not exist in orders.csv
unmatched_order_items = order_items_df.join(
    orders_df.select("order_id"),
    on="order_id",
    how="left_anti"
)

print("Order items with unmatched order IDs:", unmatched_order_items.count())


# STEP 31: Find product IDs that do not exist in products.csv
unmatched_product_items = order_items_df.join(
    products_df.select("product_id"),
    on="product_id",
    how="left_anti"
)

print("Order items with unmatched product IDs:", unmatched_product_items.count())


# STEP 32: Validate item total calculation
incorrect_item_totals = order_items_df.filter(
    abs(col("item_total") - (col("quantity") * col("unit_price"))) > 0.01
)

print("Incorrect item total calculations:", incorrect_item_totals.count())


# ==========================================
# PAYMENTS DATA QUALITY VALIDATION
# ==========================================

# Read payments CSV
payments_path = project_dir / "data" / "payments.csv"

payments_df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(str(payments_path))

# Display sample records
payments_df.show(5)

# Display schema
payments_df.printSchema()


# STEP 33: Find missing payment IDs
null_payment_ids = payments_df.filter(
    col("payment_id").isNull()
)

print("Null payment IDs:", null_payment_ids.count())


# STEP 34: Find duplicate payment IDs
duplicate_payment_ids = payments_df.groupBy("payment_id") \
    .count() \
    .filter(col("count") > 1)

print("Duplicate payment ID groups:", duplicate_payment_ids.count())


# STEP 35: Find missing order IDs
null_payment_order_ids = payments_df.filter(
    col("order_id").isNull()
)

print("Null order IDs in payments:", null_payment_order_ids.count())


# STEP 36: Validate payment amounts
invalid_payment_amounts = payments_df.filter(
    col("payment_amount").isNull() |
    (col("payment_amount") <= 0)
)

print("Invalid payment amounts:", invalid_payment_amounts.count())


# STEP 37: Validate payment methods
valid_payment_methods = [
    "Credit Card",
    "Debit Card",
    "UPI",
    "Net Banking",
    "Cash on Delivery"
]

invalid_payment_methods = payments_df.filter(
    col("payment_method").isNull() |
    (~col("payment_method").isin(valid_payment_methods))
)

print("Invalid payment methods:", invalid_payment_methods.count())


# STEP 38: Validate payment statuses
valid_payment_statuses = [
    "Paid",
    "Pending",
    "Failed",
    "Refunded"
]

invalid_payment_statuses = payments_df.filter(
    col("payment_status").isNull() |
    (~col("payment_status").isin(valid_payment_statuses))
)

print("Invalid payment statuses:", invalid_payment_statuses.count())


# STEP 39: Find payments with unmatched order IDs
unmatched_payments = payments_df.join(
    orders_df.select("order_id"),
    on="order_id",
    how="left_anti"
)

print("Payments with unmatched order IDs:", unmatched_payments.count())

# STEP 2: Find duplicate customer IDs
# STEP 2: Find duplicate customer IDs

duplicate_ids = df.groupBy("customer_id") \
    .count() \
    .filter(col("count") > 1)

duplicate_ids.show()

# Count duplicate groups
duplicate_groups = duplicate_ids.count()

# Count extra duplicate records
duplicate_records = duplicate_ids \
    .selectExpr("SUM(count - 1) AS total") \
    .first()["total"]

print("Duplicate customer ID groups:", duplicate_groups)
print("Extra duplicate customer records:", duplicate_records or 0)


# STEP 3: Display DataFrame schema
df.printSchema()


# STEP 4: Find invalid email addresses
print("Starting email validation...")

invalid_emails = df.filter(
    col("email").isNull() |
    (~col("email").rlike(
        r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"
    ))
)
invalid_emails.show()

print("Invalid email records:", invalid_emails.count())


# STEP 5: Find missing or empty customer names
invalid_names = df.filter(
    col("customer_name").isNull() |
    (col("customer_name") == "")
)

invalid_names.show()

print("Invalid customer names:", invalid_names.count())
# STEP 6: Find missing or empty cities
invalid_cities = df.filter(
    col("city").isNull() |
    (col("city") == "")
)

invalid_cities.show()

print("Invalid customer cities:", invalid_cities.count())


# ==========================================
# FINAL DATA QUALITY SUMMARY
# ==========================================

quality_summary = {

    # CUSTOMERS
    "Null customer IDs": null_records.count(),
    "Duplicate customer ID groups": duplicate_ids.count(),
    "Invalid emails": invalid_emails.count(),
    "Invalid customer names": invalid_names.count(),
    "Invalid cities": invalid_cities.count(),

    # ORDERS
    "Null order IDs": null_order_ids.count(),
    "Duplicate order ID groups": duplicate_order_ids.count(),
    "Invalid order amounts": invalid_amounts.count(),
    "High-value orders (anomaly)": high_value_orders.count(),
    "Null order customer IDs": null_order_customers.count(),
    "Unmatched customer IDs": unmatched_orders.count(),
    "Invalid order statuses": invalid_statuses.count(),
    "Invalid order dates": invalid_order_dates.count(),

    # PRODUCTS
    "Null product IDs": null_product_ids.count(),
    "Duplicate product ID groups": duplicate_product_ids.count(),
    "Invalid product names": invalid_product_names.count(),
    "Invalid product categories": invalid_categories.count(),
    "Invalid product prices": invalid_product_prices.count(),
    "Invalid stock quantities": invalid_stock.count(),

    # ORDER ITEMS
    "Null order item IDs": null_item_ids.count(),
    "Duplicate order item ID groups": duplicate_item_ids.count(),
    "Null order IDs in order items": null_item_order_ids.count(),
    "Null product IDs in order items": null_item_product_ids.count(),
    "Invalid quantities": invalid_quantities.count(),
    "Invalid unit prices": invalid_unit_prices.count(),
    "Invalid item totals": invalid_item_totals.count(),
    "Unmatched order IDs in order items": unmatched_order_items.count(),
    "Unmatched product IDs in order items": unmatched_product_items.count(),
    "Incorrect item total calculations": incorrect_item_totals.count(),

    # PAYMENTS
    "Null payment IDs": null_payment_ids.count(),
    "Duplicate payment ID groups": duplicate_payment_ids.count(),
    "Null order IDs in payments": null_payment_order_ids.count(),
    "Invalid payment amounts": invalid_payment_amounts.count(),
    "Invalid payment methods": invalid_payment_methods.count(),
    "Invalid payment statuses": invalid_payment_statuses.count(),
    "Unmatched order IDs in payments": unmatched_payments.count()
}


# Display final summary
print("\n========== DATA QUALITY SUMMARY ==========")

for check, issue_count in quality_summary.items():
    print(f"{check}: {issue_count}")

print("==========================================")

# ==========================================
# GENERATE DATA QUALITY REPORT
# ==========================================

from datetime import datetime

report_data = []

for check, issue_count in quality_summary.items():

    report_data.append({
        "check_name": check,
        "issue_count": issue_count,
        "status": "PASS" if issue_count == 0 else "FAIL",
        "run_date": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    })

print("\nData quality report generated.")

# Create reports folder
report_dir = project_dir / "reports"
report_dir.mkdir(exist_ok=True)

# Define CSV report path
report_path = report_dir / "data_quality_report.csv"

# Save report as CSV
import csv

with open(report_path, "w", newline="", encoding="utf-8") as file:

    fieldnames = [
        "check_name",
        "issue_count",
        "status",
        "run_date"
    ]

    writer = csv.DictWriter(
        file,
        fieldnames=fieldnames
    )

    writer.writeheader()
    writer.writerows(report_data)

print("CSV report saved at:", report_path)
# Count total validation checks
total_checks = len(quality_summary)

# Count checks that found no issues
passed_checks = sum(
    1 for issue_count in quality_summary.values()
    if issue_count == 0
)

# Count checks that found issues
failed_checks = total_checks - passed_checks

print("Total validation checks:", total_checks)
print("Passed checks:", passed_checks)
print("Checks with issues:", failed_checks)

# Stop Spark
spark.stop()
