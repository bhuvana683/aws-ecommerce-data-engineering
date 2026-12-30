
import sys

from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job

from pyspark.context import SparkContext
from pyspark.sql import functions as F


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

customers_path = bucket + "/silver/customers/"
orders_path = bucket + "/silver/orders/"

gold_path = bucket + "/gold/customer_summary/"


# --------------------------------------------------
# 3. Read Silver Customers
# --------------------------------------------------

customers_df = spark.read.parquet(customers_path)

print("Silver Customers count:", customers_df.count())


# --------------------------------------------------
# 4. Read Silver Orders
# --------------------------------------------------

orders_df = spark.read.parquet(orders_path)

print("Silver Orders count:", orders_df.count())


# --------------------------------------------------
# 5. Filter Delivered orders
# --------------------------------------------------

delivered_orders_df = orders_df.filter(
    F.col("order_status") == "Delivered"
)

print(
    "Delivered Orders count:",
    delivered_orders_df.count()
)


# --------------------------------------------------
# 6. Calculate customer order summary
# --------------------------------------------------

summary_df = delivered_orders_df.groupBy(
    "customer_id"
).agg(

    F.count("order_id").alias("total_orders"),

    F.round(
        F.sum("total_amount"), 2
    ).alias("total_spent")

)


# --------------------------------------------------
# 7. Join Customers with Order Summary
# --------------------------------------------------

gold_df = customers_df.join(
    summary_df,
    on="customer_id",
    how="left"
)


# --------------------------------------------------
# 8. Handle customers without delivered orders
# --------------------------------------------------

gold_df = gold_df.fillna({
    "total_orders": 0,
    "total_spent": 0.0
})


# --------------------------------------------------
# 9. Calculate Average Order Value
# --------------------------------------------------

gold_df = gold_df.withColumn(
    "avg_order_value",

    F.when(
        F.col("total_orders") > 0,

        F.round(
            F.col("total_spent") /
            F.col("total_orders"),
            2
        )

    ).otherwise(0.0)
)


# --------------------------------------------------
# 10. Display final schema and metrics
# --------------------------------------------------

gold_df.printSchema()

print("Gold Customer Summary count:", gold_df.count())

gold_df.show(10, truncate=False)


# --------------------------------------------------
# 11. Write Gold data as Parquet
# --------------------------------------------------

gold_df.write \
    .mode("overwrite") \
    .parquet(gold_path)

print("Gold Customer Summary written successfully!")
print("Gold output path:", gold_path)


# --------------------------------------------------
# 12. Complete Glue job
# --------------------------------------------------

job.commit()

print("Gold Customer Summary job completed successfully!")
