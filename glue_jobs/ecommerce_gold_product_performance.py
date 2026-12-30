import sys
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from awsglue.context import GlueContext
from awsglue.job import Job

# Initialize Glue
sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init("ecommerce_gold_product_performance", {})

# S3 paths
products_path = "s3://bhuvana-ecommerce-data-2026/silver/products/"
orders_path = "s3://bhuvana-ecommerce-data-2026/silver/orders/"
order_items_path = "s3://bhuvana-ecommerce-data-2026/silver/order_items/"
output_path = "s3://bhuvana-ecommerce-data-2026/gold/product_performance/"

# Read Silver datasets
products_df = spark.read.parquet(products_path)
orders_df = spark.read.parquet(orders_path)
order_items_df = spark.read.parquet(order_items_path)

print("Products count:", products_df.count())
print("Orders count:", orders_df.count())
print("Order Items count:", order_items_df.count())

# Keep only delivered orders
delivered_orders = orders_df.filter(
    F.col("order_status") == "Delivered"
).select("order_id")

# Join order items with delivered orders
delivered_items = order_items_df.join(
    delivered_orders,
    on="order_id",
    how="inner"
)

# Calculate product-level metrics
product_metrics = delivered_items.groupBy("product_id").agg(
    F.sum("quantity").alias("units_sold"),
    F.countDistinct("order_id").alias("total_orders"),
    F.round(F.sum("item_total"), 2).alias("total_revenue"),
    F.round(
        F.sum("item_total") / F.sum("quantity"), 2
    ).alias("avg_selling_price")
)

# Include all products, even products with no delivered sales
gold_df = products_df.select(
    "product_id",
    "product_name",
    "category",
    "stock_quantity"
).join(
    product_metrics,
    on="product_id",
    how="left"
)

# Replace missing sales metrics with zero
gold_df = gold_df.fillna({
    "units_sold": 0,
    "total_orders": 0,
    "total_revenue": 0.0,
    "avg_selling_price": 0.0
})

print("Gold Product Performance count:", gold_df.count())
gold_df.printSchema()
gold_df.show(10, truncate=False)

# Write Gold output as Parquet
gold_df.write.mode("overwrite").parquet(output_path)

print("Gold Product Performance written successfully")

job.commit()