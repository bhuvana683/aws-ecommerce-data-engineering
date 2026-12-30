import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import (
    col,
    trunc,
    count,
    sum,
    avg,
    when,
    round
)

# Initialize Glue job
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Step 1: Read Silver Orders data
silver_path = "s3://bhuvana-ecommerce-data-2026/silver/orders/"

orders_df = spark.read.parquet(silver_path)

print("Silver Orders input count:", orders_df.count())

# Step 2: Create monthly order summary
monthly_summary_df = orders_df.groupBy(
    trunc(col("order_date"), "month").alias("order_month")
).agg(

    count("*").alias("total_orders"),

    sum(when(col("order_status") == "Delivered", 1).otherwise(0))
    .alias("delivered_orders"),

    sum(when(col("order_status") == "Shipped", 1).otherwise(0))
    .alias("shipped_orders"),

    sum(when(col("order_status") == "Processing", 1).otherwise(0))
    .alias("processing_orders"),

    sum(when(col("order_status") == "Pending", 1).otherwise(0))
    .alias("pending_orders"),

    sum(when(col("order_status") == "Cancelled", 1).otherwise(0))
    .alias("cancelled_orders"),

    round(sum(col("total_amount")), 2)
    .alias("total_order_value"),

    round(
        sum(
            when(
                col("order_status") == "Delivered",
                col("total_amount")
            ).otherwise(0)
        ), 2
    ).alias("delivered_revenue"),

    round(avg(col("total_amount")), 2)
    .alias("average_order_value")
)

# Step 3: Validate Gold data
summary_count = monthly_summary_df.count()

if summary_count == 0:
    raise Exception("Gold Orders Summary is empty!")

print("Monthly summary records:", summary_count)

monthly_summary_df.orderBy("order_month").show(20, False)

# Step 4: Write Gold data to S3 in Parquet format
gold_path = "s3://bhuvana-ecommerce-data-2026/gold/order_summary/"

monthly_summary_df.write \
    .mode("overwrite") \
    .parquet(gold_path)

print("Gold Orders Summary written successfully!")

# Finish Glue job
job.commit()