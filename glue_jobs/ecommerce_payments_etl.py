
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

raw_path = bucket + "/raw/payments/payments.csv"
orders_path = bucket + "/silver/orders/"

silver_path = bucket + "/silver/payments/"
rejected_path = bucket + "/rejected/payments/"


# --------------------------------------------------
# 3. Read raw Payments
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
    F.trim(F.col("payment_id")).alias("payment_id"),
    F.trim(F.col("order_id")).alias("order_id"),
    F.trim(F.col("payment_method")).alias("payment_method"),
    F.col("payment_amount").cast("double").alias("payment_amount"),
    F.trim(F.col("payment_status")).alias("payment_status")
)


# --------------------------------------------------
# 5. Identify duplicate Payment IDs
# --------------------------------------------------

window_spec = Window.partitionBy("payment_id")

df = df.withColumn(
    "duplicate_count",
    F.count("*").over(window_spec)
)


# --------------------------------------------------
# 6. Read Silver Orders
# --------------------------------------------------

orders_df = (
    spark.read.parquet(orders_path)
    .select("order_id")
    .distinct()
)


# --------------------------------------------------
# 7. Check Order ID references
# --------------------------------------------------

df = df.join(
    orders_df.withColumn("_order_exists", F.lit(True)),
    on="order_id",
    how="left"
)


# --------------------------------------------------
# 8. Build rejection reasons
# --------------------------------------------------

df = df.withColumn(
    "rejection_reason",
    F.concat_ws(
        "; ",
        F.when(
            F.col("payment_id").isNull() |
            (F.col("payment_id") == ""),
            F.lit("Missing payment_id")
        ),
        F.when(
            F.col("duplicate_count") > 1,
            F.lit("Duplicate payment_id")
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
            F.col("payment_method").isNull() |
            (~F.col("payment_method").isin(
                "UPI", "Net Banking", "Debit Card", "Credit Card"
            )),
            F.lit("Invalid payment_method")
        ),
        F.when(
            F.col("payment_amount").isNull() |
            (F.col("payment_amount") <= 0),
            F.lit("Invalid payment_amount")
        ),
        F.when(
            F.col("payment_status").isNull() |
            (~F.col("payment_status").isin(
                "Paid", "Refunded", "Pending"
            )),
            F.lit("Invalid payment_status")
        )
    )
)


# --------------------------------------------------
# 9. Separate valid and rejected records
# --------------------------------------------------

valid_df = df.filter(
    F.col("rejection_reason") == ""
).select(
    "payment_id",
    "order_id",
    "payment_method",
    "payment_amount",
    "payment_status"
)

rejected_df = df.filter(
    F.col("rejection_reason") != ""
).select(
    "payment_id",
    "order_id",
    "payment_method",
    "payment_amount",
    "payment_status",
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

print("Silver Payments written successfully!")

rejected_df.write \
    .mode("overwrite") \
    .parquet(rejected_path)

print("Rejected Payments written successfully!")


# --------------------------------------------------
# 12. Complete Glue job
# --------------------------------------------------

job.commit()
