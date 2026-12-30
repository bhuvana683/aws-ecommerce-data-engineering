
import sys

from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import date_format

# Initialize Glue job
args = getResolvedOptions(sys.argv, ["JOB_NAME"])

sc = SparkContext.getOrCreate()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args["JOB_NAME"], args)

# S3 paths
input_path = "s3://bhuvana-ecommerce-data-2026/silver/orders/"
output_path = "s3://bhuvana-ecommerce-data-2026/silver_enhanced/orders/"

# Read existing Silver orders
orders_df = spark.read.parquet(input_path)

# Create monthly partition column
orders_df = orders_df.withColumn(
    "order_month",
    date_format("order_date", "yyyy-MM")
)

# Write partitioned Parquet data
orders_df.write \
    .mode("overwrite") \
    .partitionBy("order_month") \
    .parquet(output_path)

job.commit()
