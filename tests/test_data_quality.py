
# Import SparkSession to create and manage a Spark application.
from pyspark.sql import SparkSession

# Import col() to refer to DataFrame columns.
from pyspark.sql.functions import col


# ==================================================
# 1. START THE SPARK SESSION
# ==================================================

# SparkSession is the entry point for working with Spark.
# appName() gives our application a name.
# master("local[*]") runs Spark locally using all CPU cores.
# getOrCreate() creates a new session or reuses an existing one.

spark = (
    SparkSession.builder
    .appName("DataQualityTesting")
    .master("local[*]")
    .getOrCreate()
)


# ==================================================
# 2. CREATE SAMPLE CUSTOMER DATA
# ==================================================

# Create sample customer records.
# We intentionally introduce three data quality problems:
# 1. Invalid email address.
# 2. Duplicate customer ID.
# 3. Missing customer ID (None).

data = [
    ("CUST001", "Arun", "arun@gmail.com"),
    ("CUST002", "Priya", "invalid-email"),
    ("CUST002", "Priya", "priya@gmail.com"),
    (None, "Kumar", "kumar@gmail.com")
]

# Define the column names for our DataFrame.
columns = ["customer_id", "customer_name", "email"]

# Convert the Python list into a Spark DataFrame.
df = spark.createDataFrame(data, columns)

# Display the sample customer records.
print("\nSample customer data:")
df.show()


# ==================================================
# 3. CHECK MISSING CUSTOMER IDs
# ==================================================

# col("customer_id") refers to the customer_id column.
# isNull() checks whether the customer ID is NULL.
# filter() selects only rows where the condition is true.
# count() counts the number of matching rows.

null_customer_ids = df.filter(
    col("customer_id").isNull()
).count()


# ==================================================
# 4. CHECK DUPLICATE CUSTOMER IDs
# ==================================================

# groupBy() groups records having the same customer ID.
# count() calculates the number of records in each group.
# filter() selects groups where count is greater than 1.
# isNotNull() excludes NULL customer IDs from this check.
# & means AND: both conditions must be true.
# The final count() counts the duplicate ID groups.

duplicate_customer_ids = (
    df.groupBy("customer_id")
    .count()
    .filter(
        (col("count") > 1) &
        col("customer_id").isNotNull()
    )
    .count()
)


# ==================================================
# 5. CHECK INVALID EMAIL ADDRESSES
# ==================================================

# rlike() checks whether an email matches a regular expression.
# The expression checks for a basic email structure:
# - Characters before @
# - @ symbol
# - Domain name
# - Dot followed by at least two letters
#
# ~ means NOT.
# Therefore, ~rlike() selects emails that do not match.
# count() counts the invalid email records.

invalid_emails = df.filter(
    ~col("email").rlike(
        r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$"
    )
).count()


# ==================================================
# 6. DISPLAY DATA QUALITY RESULTS
# ==================================================

print("\n========== TEST RESULTS ==========")

# Display the number of missing customer IDs.
print("Missing customer IDs:", null_customer_ids)

# Display the number of duplicate customer ID groups.
print("Duplicate customer ID groups:", duplicate_customer_ids)

# Display the number of invalid email addresses.
print("Invalid email addresses:", invalid_emails)

print("==================================")


# ==================================================
# 7. VERIFY RESULTS USING ASSERTIONS
# ==================================================

# assert checks whether a condition is true.
# If the condition is false, Python raises an AssertionError.

# Expected: exactly one missing customer ID.
assert null_customer_ids == 1, "Missing customer ID test failed!"

# Expected: exactly one duplicate customer ID group.
assert duplicate_customer_ids == 1, "Duplicate customer ID test failed!"

# Expected: exactly one invalid email.
assert invalid_emails == 1, "Invalid email test failed!"

# This message appears only when all assertions pass.
print("\nAll data quality tests passed!")


# ==================================================
# 8. STOP THE SPARK SESSION
# ==================================================

# Stop Spark and release the resources used by this application.
spark.stop()
