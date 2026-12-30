
import sys

from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

from pyspark.sql import functions as F
from pyspark.sql.window import Window


# --------------------------------------------------
# 1. Initialize AWS Glue and Spark
# --------------------------------------------------

args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)


# --------------------------------------------------
# 2. Define S3 input and output paths
# --------------------------------------------------

baseline_path = (
    "s3://bhuvana-ecommerce-data-2026/"
    "incremental/baseline/baseline_orders.csv"
)

first_batch_path = (
    "s3://bhuvana-ecommerce-data-2026/"
    "incremental/silver/batch_2026-12-27/"
)

upsert_batch_path = (
    "s3://bhuvana-ecommerce-data-2026/"
    "incremental/upsert/upsert_batch.csv"
)

output_path = (
    "s3://bhuvana-ecommerce-data-2026/"
    "incremental/silver/upsert_snapshot_2026-12-28/"
)


# --------------------------------------------------
# 3. Define a common schema for all datasets
# --------------------------------------------------

def standardize_orders(df):

    return df.select(
        F.col("order_id").cast("string").alias("order_id"),
        F.col("customer_id").cast("string").alias("customer_id"),
        F.to_date(F.col("order_date")).alias("order_date"),
        F.col("order_status").cast("string").alias("order_status"),
        F.col("total_amount").cast("double").alias("total_amount"),
        F.to_timestamp(F.col("created_at")).alias("created_at"),
        F.to_timestamp(F.col("updated_at")).alias("updated_at")
    )


# --------------------------------------------------
# 4. Read baseline orders
# --------------------------------------------------

baseline_raw = (
    spark.read
    .option("header", "true")
    .csv(baseline_path)
)

baseline = standardize_orders(baseline_raw)

print("Baseline records:", baseline.count())


# --------------------------------------------------
# 5. Read first incremental batch
# --------------------------------------------------

first_batch_raw = spark.read.parquet(first_batch_path)

first_batch = standardize_orders(first_batch_raw)

print("First incremental batch:", first_batch.count())


# --------------------------------------------------
# 6. Read second UPSERT batch
# --------------------------------------------------

upsert_raw = (
    spark.read
    .option("header", "true")
    .csv(upsert_batch_path)
)

upsert_batch = standardize_orders(upsert_raw)

print("UPSERT batch records:", upsert_batch.count())


# --------------------------------------------------
# 7. Combine all records
# --------------------------------------------------

all_orders = (
    baseline
    .unionByName(first_batch)
    .unionByName(upsert_batch)
)

print("Total records before merge:", all_orders.count())


# --------------------------------------------------
# 8. Validate incoming data
# --------------------------------------------------

invalid_records = all_orders.filter(
    F.col("order_id").isNull() |
    F.col("customer_id").isNull() |
    F.col("order_date").isNull() |
    F.col("order_status").isNull() |
    F.col("total_amount").isNull() |
    F.col("created_at").isNull() |
    F.col("updated_at").isNull() |
    (F.col("total_amount") <= 0)
)

invalid_count = invalid_records.count()

if invalid_count > 0:
    raise Exception(
        f"UPSERT stopped. Invalid records found: {invalid_count}"
    )


# --------------------------------------------------
# 9. Identify the latest version of each order
# --------------------------------------------------

window_spec = (
    Window
    .partitionBy("order_id")
    .orderBy(F.col("updated_at").desc())
)

merged_orders = (
    all_orders
    .withColumn(
        "row_number",
        F.row_number().over(window_spec)
    )
    .filter(F.col("row_number") == 1)
    .drop("row_number")
)


# --------------------------------------------------
# 10. Validate merged records
# --------------------------------------------------

total_records = merged_orders.count()

unique_order_ids = (
    merged_orders
    .select("order_id")
    .distinct()
    .count()
)

duplicate_records = total_records - unique_order_ids

if duplicate_records != 0:
    raise Exception(
        f"UPSERT failed. Duplicate IDs: {duplicate_records}"
    )

if total_records != 10110:
    raise Exception(
        f"Unexpected record count: {total_records}. "
        "Expected 10110."
    )


# --------------------------------------------------
# 11. Write final merged dataset to S3
# --------------------------------------------------

(
    merged_orders
    .write
    .mode("overwrite")
    .parquet(output_path)
)


# --------------------------------------------------
# 12. Print final results
# --------------------------------------------------

print("UPSERT completed successfully!")
print("Records before merge:", all_orders.count())
print("Records after merge:", total_records)
print("Unique order IDs:", unique_order_ids)
print("Duplicate records:", duplicate_records)
print("Invalid records:", invalid_count)

print("Output location:", output_path)

job.commit()
