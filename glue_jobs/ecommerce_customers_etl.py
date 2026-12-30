
import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col

# Get job name
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

# Initialize Spark and Glue
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# 1. Read customers data from S3 Raw
input_path = "s3://bhuvana-ecommerce-data-2026/raw/customers/customers.csv"

df = spark.read.option("header", "true").option("inferSchema", "true").csv(input_path)

# 2. Remove duplicate customer records
df = df.dropDuplicates(["customer_id"])

# 3. Remove records with missing customer IDs
df = df.filter(col("customer_id").isNotNull())

# 4. Write cleaned data to S3 Silver in Parquet format
output_path = "s3://bhuvana-ecommerce-data-2026/silver/customers/"

df.write.mode("overwrite").parquet(output_path)

# Commit the Glue job
job.commit()
