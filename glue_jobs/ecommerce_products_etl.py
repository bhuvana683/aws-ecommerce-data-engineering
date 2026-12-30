
import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import (
    col,
    trim,
    when,
    concat_ws,
    count,
    round
)
from pyspark.sql.window import Window

# Initialize Glue job
args = getResolvedOptions(sys.argv, ['JOB_NAME'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Step 1: Read Raw Products CSV
raw_path = "s3://bhuvana-ecommerce-data-2026/raw/products/products.csv"

products_df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "false") \
    .csv(raw_path)

total_records = products_df.count()
print("Total input records:", total_records)

# Step 2: Clean and standardize columns
cleaned_df = products_df \
    .withColumn("product_id", trim(col("product_id"))) \
    .withColumn("product_name", trim(col("product_name"))) \
    .withColumn("category", trim(col("category"))) \
    .withColumn("price", col("price").cast("double")) \
    .withColumn("stock_quantity", col("stock_quantity").cast("int"))

# Step 3: Identify duplicate product IDs
window_spec = Window.partitionBy("product_id")

cleaned_df = cleaned_df.withColumn(
    "duplicate_count",
    count("*").over(window_spec)
)

# Step 4: Apply data quality validations
validated_df = cleaned_df.withColumn(
    "rejection_reason",
    concat_ws(
        "; ",
        when(
            col("product_id").isNull() | (col("product_id") == ""),
            "Missing product_id"
        ),
        when(
            col("product_name").isNull() | (col("product_name") == ""),
            "Missing product_name"
        ),
        when(
            col("category").isNull() | (col("category") == ""),
            "Missing category"
        ),
        when(
            col("price").isNull() | (col("price") <= 0),
            "Invalid price"
        ),
        when(
            col("stock_quantity").isNull() | (col("stock_quantity") < 0),
            "Invalid stock_quantity"
        ),
        when(
            col("duplicate_count") > 1,
            "Duplicate product_id"
        )
    )
)

# Step 5: Separate valid and rejected records
valid_df = validated_df.filter(
    col("rejection_reason") == ""
).select(
    "product_id",
    "product_name",
    "category",
    round(col("price"), 2).alias("price"),
    "stock_quantity"
)

rejected_df = validated_df.filter(
    col("rejection_reason") != ""
).drop("duplicate_count")

# Step 6: Validate record counts
valid_count = valid_df.count()
rejected_count = rejected_df.count()

print("Total input records:", total_records)
print("Valid records:", valid_count)
print("Rejected records:", rejected_count)

if total_records != valid_count + rejected_count:
    raise Exception("Record count reconciliation failed!")

if valid_count == 0:
    raise Exception("No valid product records found!")

# Step 7: Write Silver Products as Parquet
silver_path = "s3://bhuvana-ecommerce-data-2026/silver/products/"

valid_df.write \
    .mode("overwrite") \
    .parquet(silver_path)

print("Silver Products written successfully!")

# Step 8: Write rejected Products
rejected_path = "s3://bhuvana-ecommerce-data-2026/rejected/products/"

rejected_df.write \
    .mode("overwrite") \
    .parquet(rejected_path)

print("Rejected Products written successfully!")

# Finish Glue job
job.commit()
