from pyspark.sql import SparkSession
from pyspark.sql.window import Window
from pyspark.sql.functions import *

# Create SparkSession and connect to Spark cluster
spark = SparkSession.builder \
    .appName('Instacart Gold Dimension Layer') \
    .master("spark://spark-master:7077") \
    .getOrCreate()


# ==========================================
# Read Silver Layer Data
# ==========================================

orders_df = spark.read.format('parquet').load("/opt/spark-data/silver_data/transformed_orders")
order_products_df = spark.read.format('parquet').load("/opt/spark-data/silver_data/transformed_order_products")
products_df = spark.read.format('parquet').load("/opt/spark-data/silver_data/transformed_products")
aisles_df = spark.read.format('parquet').load("/opt/spark-data/silver_data/transformed_aisles")
departments_df = spark.read.format('parquet').load("/opt/spark-data/silver_data/transformed_departments")


# ==========================================
# Create Orders Dimension Table
# ==========================================

# Generate surrogate key for orders dimension
orders_df = orders_df.withColumn(
    'order_dim_key',
    row_number().over(Window.orderBy(col('order_id')))
)

# Select required columns for dimension table
dim_orders_df = orders_df.select(
    'order_dim_key',
    'order_id',
    'user_id',
    'order_number',
    'order_dow',
    'order_hour_of_day',
    'days_since_prior_order',
    'Is_first_order'
)

# Save orders dimension table
dim_orders_df.write \
    .format('parquet') \
    .mode('overwrite') \
    .save("/opt/spark-data/gold_dimension_data/dim_orders")


# ==========================================
# Create Products Dimension Table
# ==========================================

# Generate surrogate key for products dimension
dim_products_df = products_df.withColumn(
    'product_key',
    row_number().over(Window.orderBy("product_id"))
)

# Select required columns for dimension table
dim_products_df = dim_products_df.select(
    'product_key',
    'product_id',
    'product_name',
    'aisle_id',
    'department_id'
)

# Save products dimension table
dim_products_df.write \
    .format('parquet') \
    .mode('overwrite') \
    .save("/opt/spark-data/gold_dimension_data/dim_products")


# ==========================================
# Create Aisles Dimension Table
# ==========================================

# Generate surrogate key for aisles dimension
dim_aisles_df = aisles_df.withColumn(
    'aisle_key',
    row_number().over(Window.orderBy("aisle_id"))
)

# Select required columns for dimension table
dim_aisles_df = dim_aisles_df.select(
    'aisle_key',
    'aisle_id',
    'aisle'
)

# Save aisles dimension table
dim_aisles_df.write \
    .format('parquet') \
    .mode('overwrite') \
    .save("/opt/spark-data/gold_dimension_data/dim_aisles")


# ==========================================
# Create Departments Dimension Table
# ==========================================

# Generate surrogate key for departments dimension
dim_departments_df = departments_df.withColumn(
    'department_key',
    row_number().over(Window.orderBy("department_id"))
)

# Select required columns for dimension table
dim_departments_df = dim_departments_df.select(
    'department_key',
    'department_id',
    'department'
)

# Save departments dimension table
dim_departments_df.write \
    .format('parquet') \
    .mode('overwrite') \
    .save("/opt/spark-data/gold_dimension_data/dim_departments")


# ==========================================
# Save Order Products Data
# Used Later for Fact Table Creation
# ==========================================

# Store cleaned order-products dataset
# This dataset will be joined with dimension tables
# while building the Gold Fact Table
order_products_df.write \
    .format('parquet') \
    .mode('overwrite') \
    .save("/opt/spark-data/gold_dimension_data/order_products")


# ==========================================
# Stop Spark Session
# ==========================================

spark.stop()