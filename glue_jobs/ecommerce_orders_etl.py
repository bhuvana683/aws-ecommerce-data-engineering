
import sys

from pyspark.sql.functions import (
    col,
    trim,
    upper,
    initcap,
    count,
    expr,
    coalesce,
    lit,
    when,
    concat_ws
)

from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job


# --------------------------------------------------
# 1. Initialize Glue job
# --------------------------------------------------

args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)


# --------------------------------------------------
# 2. Define S3 paths
# --------------------------------------------------

input_path = "s3://bhuvana-ecommerce-data-2026/raw/orders/orders.csv"

customers_path = "s3://bhuvana-ecommerce-data-2026/silver/customers/"

silver_path = "s3://bhuvana-ecommerce-data-2026/silver/orders/"

rejected_path = "s3://bhuvana-ecommerce-data-2026/rejected/orders/"


# --------------------------------------------------
# 3. Read Orders from S3 Raw
# --------------------------------------------------

df = (
    spark.read
    .option("header", "true")
    .option("inferSchema", "true")
    .csv(input_path)
)

total_input_records = df.count()

print("Total input records:", total_input_records)


# --------------------------------------------------
# 4. Clean text columns
# --------------------------------------------------

df = df.withColumn(
    "order_id",
    upper(trim(col("order_id")))
)

df = df.withColumn(
    "customer_id",
    upper(trim(col("customer_id")))
)

df = df.withColumn(
    "order_status",
    initcap(trim(col("order_status")))
)


# --------------------------------------------------
# 5. Parse order date safely
# --------------------------------------------------

df = df.withColumn(
    "parsed_order_date",
    expr("try_cast(order_date AS DATE)")
)


# --------------------------------------------------
# 6. Identify duplicate order IDs
# --------------------------------------------------

duplicate_orders = (
    df.filter(
        col("order_id").isNotNull()
        & (col("order_id") != "")
    )
    .groupBy("order_id")
    .agg(count("*").alias("record_count"))
    .filter(col("record_count") > 1)
)

duplicate_records = df.join(
    duplicate_orders.select("order_id"),
    on="order_id",
    how="inner"
)

non_duplicate_records = df.join(
    duplicate_orders.select("order_id"),
    on="order_id",
    how="left_anti"
)


# --------------------------------------------------
# 7. Read customer IDs from Silver Customers
# --------------------------------------------------

customers_df = spark.read.parquet(customers_path)

valid_customer_ids = (
    customers_df
    .select(
        upper(trim(col("customer_id"))).alias("customer_lookup_id")
    )
    .dropDuplicates()
)


# --------------------------------------------------
# 8. Validate customer references
# --------------------------------------------------

orders_with_customers = non_duplicate_records.join(
    valid_customer_ids,
    non_duplicate_records.customer_id
    == valid_customer_ids.customer_lookup_id,
    "left"
)


# --------------------------------------------------
# 9. Define accepted order statuses
# --------------------------------------------------

valid_statuses = [
    "Delivered",
    "Shipped",
    "Processing",
    "Cancelled",
    "Pending"
]


# --------------------------------------------------
# 10. Define validation conditions
# --------------------------------------------------

required_fields_valid = (
    col("order_id").isNotNull()
    & (trim(col("order_id")) != "")
    & col("customer_id").isNotNull()
    & (trim(col("customer_id")) != "")
    & col("order_date").isNotNull()
    & col("order_status").isNotNull()
    & (trim(col("order_status")) != "")
    & col("total_amount").isNotNull()
)

amount_valid = col("total_amount") > 0

date_valid = col("parsed_order_date").isNotNull()

status_valid = col("order_status").isin(valid_statuses)

customer_valid = col("customer_lookup_id").isNotNull()


# --------------------------------------------------
# 11. Combine all validation conditions
# --------------------------------------------------

valid_condition = (
    required_fields_valid
    & amount_valid
    & date_valid
    & status_valid
    & customer_valid
)

final_valid_condition = coalesce(
    valid_condition,
    lit(False)
)


# --------------------------------------------------
# 12. Separate valid and invalid records
# --------------------------------------------------

valid_df = orders_with_customers.filter(
    final_valid_condition
)

invalid_df = orders_with_customers.filter(
    ~final_valid_condition
)


# --------------------------------------------------
# 13. Generate rejection reasons
# --------------------------------------------------

invalid_df = invalid_df.withColumn(
    "rejection_reason",
    concat_ws(
        "; ",

        when(
            col("order_id").isNull()
            | (trim(col("order_id")) == ""),
            lit("Missing order_id")
        ),

        when(
            col("customer_id").isNull()
            | (trim(col("customer_id")) == ""),
            lit("Missing customer_id")
        ),

        when(
            col("order_date").isNull()
            | col("parsed_order_date").isNull(),
            lit("Invalid order_date")
        ),

        when(
            col("order_status").isNull()
            | (trim(col("order_status")) == "")
            | (~col("order_status").isin(valid_statuses)),
            lit("Invalid order_status")
        ),

        when(
            col("total_amount").isNull()
            | (col("total_amount") <= 0),
            lit("Invalid total_amount")
        ),

        when(
            col("customer_id").isNotNull()
            & (trim(col("customer_id")) != "")
            & col("customer_lookup_id").isNull(),
            lit("Unknown customer_id")
        )
    )
)


# --------------------------------------------------
# 14. Remove temporary customer lookup column
# --------------------------------------------------

valid_df = valid_df.drop("customer_lookup_id")

invalid_df = invalid_df.drop("customer_lookup_id")


# --------------------------------------------------
# 15. Add duplicate rejection reason
# --------------------------------------------------

duplicate_records = duplicate_records.withColumn(
    "rejection_reason",
    lit("Duplicate order_id")
)


# --------------------------------------------------
# 16. Combine rejected records
# --------------------------------------------------

rejected_df = duplicate_records.unionByName(
    invalid_df,
    allowMissingColumns=True
)


# --------------------------------------------------
# 17. Convert Silver order_date to DateType
# --------------------------------------------------

valid_df = (
    valid_df
    .withColumn("order_date", col("parsed_order_date"))
    .drop("parsed_order_date")
)

rejected_df = rejected_df.drop("parsed_order_date")


# --------------------------------------------------
# 18. Count records
# --------------------------------------------------

duplicate_count = duplicate_records.count()

non_duplicate_count = non_duplicate_records.count()

valid_count = valid_df.count()

invalid_count = invalid_df.count()

rejected_count = rejected_df.count()

print("Total input records:", total_input_records)

print("Duplicate records:", duplicate_count)

print("Non-duplicate records:", non_duplicate_count)

print("Valid records:", valid_count)

print("Invalid records:", invalid_count)

print("Total rejected records:", rejected_count)


# --------------------------------------------------
# 19. Verify record counts before writing
# --------------------------------------------------

processed_count = valid_count + rejected_count

print("Total processed records:", processed_count)

if total_input_records != processed_count:
    raise Exception(
        "Record count mismatch! Stopping before writing to S3."
    )


# --------------------------------------------------
# 20. Write valid records to Silver
# --------------------------------------------------

valid_df.write.mode("overwrite").parquet(silver_path)

print("Silver orders written successfully.")


# --------------------------------------------------
# 21. Write rejected records
# --------------------------------------------------

rejected_df.write.mode("overwrite").parquet(rejected_path)

print("Rejected orders written successfully.")


# --------------------------------------------------
# 22. Complete Glue job
# --------------------------------------------------

print("Orders ETL completed successfully.")

job.commit()
