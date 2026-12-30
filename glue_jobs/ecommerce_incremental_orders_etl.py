
import sys

from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import (
    col, trim, upper, to_date, to_timestamp, lit
)

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

baseline_path = "s3://bhuvana-ecommerce-data-2026/incremental/baseline/"
incoming_path = "s3://bhuvana-ecommerce-data-2026/incremental/incoming/"

# Separate output for this demonstration batch
output_path = (
    "s3://bhuvana-ecommerce-data-2026/"
    "incremental/silver/batch_2026-12-27/"
)

# Read datasets
baseline_df = spark.read.option("header", True).csv(baseline_path)
incoming_df = spark.read.option("header", True).csv(incoming_path)

# Watermark
watermark = "2026-12-26 00:00:00"

incremental_df = incoming_df.filter(
    to_timestamp(col("created_at")) > to_timestamp(lit(watermark))
)

# Exclude existing baseline order IDs
baseline_ids = baseline_df.select("order_id").distinct()

new_orders = incremental_df.join(
    baseline_ids,
    on="order_id",
    how="left_anti"
)

# Clean and convert columns
clean_df = (
    new_orders
    .withColumn("order_id", upper(trim(col("order_id"))))
    .withColumn("customer_id", upper(trim(col("customer_id"))))
    .withColumn("order_date", to_date(col("order_date")))
    .withColumn("order_status", trim(col("order_status")))
    .withColumn("total_amount", col("total_amount").cast("double"))
    .withColumn("created_at", to_timestamp(col("created_at")))
    .withColumn("updated_at", to_timestamp(col("updated_at")))
)

# Validate
valid_df = clean_df.filter(
    col("order_id").isNotNull()
    & col("customer_id").isNotNull()
    & col("order_date").isNotNull()
    & col("order_status").isin(
        "Delivered", "Shipped", "Processing", "Pending", "Cancelled"
    )
    & col("total_amount").isNotNull()
    & (col("total_amount") > 0)
    & col("created_at").isNotNull()
    & col("updated_at").isNotNull()
)

# Exclude all IDs duplicated within this incoming batch
duplicate_ids = (
    valid_df.groupBy("order_id")
    .count()
    .filter(col("count") > 1)
    .select("order_id")
)

valid_df = valid_df.join(
    duplicate_ids, on="order_id", how="left_anti"
)

# Write this batch separately
valid_df.write.mode("overwrite").parquet(output_path)

print("Baseline records:", baseline_df.count())
print("Incoming records:", incoming_df.count())
print("After watermark:", incremental_df.count())
print("New records after baseline check:", new_orders.count())
print("Valid records written:", valid_df.count())

job.commit()
