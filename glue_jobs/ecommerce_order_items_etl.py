
import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# --------------------------------------------------
# 1. Initialize Glue job
# --------------------------------------------------

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)


# --------------------------------------------------
# 2. Define S3 paths
# --------------------------------------------------

bucket = "s3://bhuvana-ecommerce-data-2026"

raw_path = bucket + "/raw/order_items/order_items.csv"

orders_path = bucket + "/silver/orders/"
products_path = bucket + "/silver/products/"

silver_path = bucket + "/silver/order_items/"
rejected_path = bucket + "/rejected/order_items/"


# --------------------------------------------------
# 3. Read raw Order Items
# --------------------------------------------------

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "false")
    .csv(raw_path)
)

input_count = df.count()

print("Total input records:", input_count)


# --------------------------------------------------
# 4. Clean and cast columns
# --------------------------------------------------

df = df.select(
    F.trim(F.col("order_item_id")).alias("order_item_id"),
    F.trim(F.col("order_id")).alias("order_id"),
    F.trim(F.col("product_id")).alias("product_id"),
    F.col("quantity").cast("int").alias("quantity"),
    F.col("unit_price").cast("double").alias("unit_price"),
    F.col("item_total").cast("double").alias("item_total")
)


# --------------------------------------------------
# 5. Identify duplicate Order Item IDs
# --------------------------------------------------

window_spec = Window.partitionBy("order_item_id")

df = df.withColumn(
    "duplicate_count",
    F.count("*").over(window_spec)
)


# --------------------------------------------------
# 6. Read Silver Orders and Products
# --------------------------------------------------

orders_df = (
    spark.read.parquet(orders_path)
    .select("order_id")
    .distinct()
)

products_df = (
    spark.read.parquet(products_path)
    .select("product_id")
    .distinct()
)


# --------------------------------------------------
# 7. Check foreign-key references
# --------------------------------------------------

df = (
    df.join(
        orders_df.withColumn("_order_exists", F.lit(True)),
        on="order_id",
        how="left"
    )
    .join(
        products_df.withColumn("_product_exists", F.lit(True)),
        on="product_id",
        how="left"
    )
)


# --------------------------------------------------
# 8. Build rejection reasons
# --------------------------------------------------

df = df.withColumn(
    "rejection_reason",
    F.concat_ws(
        "; ",
        F.when(
            F.col("order_item_id").isNull() |
            (F.col("order_item_id") == ""),
            F.lit("Missing order_item_id")
        ),
        F.when(
            F.col("duplicate_count") > 1,
            F.lit("Duplicate order_item_id")
        ),
        F.when(
            F.col("order_id").isNull() |
            (F.col("order_id") == ""),
            F.lit("Missing order_id")
        ),
        F.when(
            F.col("_order_exists").isNull(),
            F.lit("Invalid order_id reference")
        ),
        F.when(
            F.col("product_id").isNull() |
            (F.col("product_id") == ""),
            F.lit("Missing product_id")
        ),
        F.when(
            F.col("_product_exists").isNull(),
            F.lit("Invalid product_id reference")
        ),
        F.when(
            F.col("quantity").isNull() |
            (F.col("quantity") <= 0),
            F.lit("Invalid quantity")
        ),
        F.when(
            F.col("unit_price").isNull() |
            (F.col("unit_price") <= 0),
            F.lit("Invalid unit_price")
        ),
        F.when(
            F.col("item_total").isNull() |
            (F.col("item_total") <= 0),
            F.lit("Invalid item_total")
        ),
        F.when(
            F.abs(
                F.col("item_total") -
                (F.col("quantity") * F.col("unit_price"))
            ) > 0.01,
            F.lit("Item total calculation mismatch")
        )
    )
)


# --------------------------------------------------
# 9. Separate valid and rejected records
# --------------------------------------------------

valid_df = df.filter(
    F.col("rejection_reason") == ""
).select(
    "order_item_id",
    "order_id",
    "product_id",
    "quantity",
    "unit_price",
    "item_total"
)

rejected_df = df.filter(
    F.col("rejection_reason") != ""
).select(
    "order_item_id",
    "order_id",
    "product_id",
    "quantity",
    "unit_price",
    "item_total",
    "rejection_reason"
)


# --------------------------------------------------
# 10. Calculate quality metrics
# --------------------------------------------------

valid_count = valid_df.count()
rejected_count = rejected_df.count()

print("Total input records:", input_count)
print("Valid records:", valid_count)
print("Rejected records:", rejected_count)
print("Total processed:", valid_count + rejected_count)


# --------------------------------------------------
# 11. Write Silver and Rejected data
# --------------------------------------------------

valid_df.write \
    .mode("overwrite") \
    .parquet(silver_path)

print("Silver Order Items written successfully!")

rejected_df.write \
    .mode("overwrite") \
    .parquet(rejected_path)

print("Rejected Order Items written successfully!")


# --------------------------------------------------
# 12. Complete Glue job
# --------------------------------------------------

job.commit()
