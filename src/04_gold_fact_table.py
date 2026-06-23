from pyspark.sql import SparkSession
from pyspark.sql.window import Window
from pyspark.sql.functions import *

# Create SparkSession and connect to Spark cluster
spark = SparkSession.builder \
    .appName('Instacart Gold Fact Layer') \
    .master("spark://spark-master:7077") \
    .getOrCreate()


# ==========================================
# Read Gold Dimension Tables
# ==========================================

# Read Orders Dimension Table
dim_orders_df = spark.read.format('parquet').load(
    "/opt/spark-data/gold_dimension_data/dim_orders"
)

# Read Products Dimension Table
dim_products_df = spark.read.format('parquet').load(
    "/opt/spark-data/gold_dimension_data/dim_products"
)

# Read Aisles Dimension Table
dim_aisles_df = spark.read.format('parquet').load(
    "/opt/spark-data/gold_dimension_data/dim_aisles"
)

# Read Departments Dimension Table
dim_departments_df = spark.read.format('parquet').load(
    "/opt/spark-data/gold_dimension_data/dim_departments"
)

# Read Order Products Dataset
# This dataset contains transactional order details
order_products_df = spark.read.format('parquet').load(
    "/opt/spark-data/gold_dimension_data/order_products"
)


# ==========================================
# Create Fact Table
# ==========================================

# Join transactional data with dimension tables
# to replace business keys with surrogate keys
# and build a Star Schema Fact Table
fact_table = order_products_df \
    .join(dim_orders_df, on='order_id', how="left") \
    .join(dim_products_df, on='product_id', how="left") \
    .join(dim_aisles_df, on='aisle_id', how="left") \
    .join(dim_departments_df, on='department_id', how="left")

# Select only surrogate keys and business measures
# for analytical reporting
fact_table = fact_table.select(
    'order_dim_key',
    'product_key',
    'aisle_key',
    'department_key',
    'add_to_cart_order',
    'reordered',
    'basket_size'
)

# Save Gold Fact Table
# This table serves as the central table
# for business analytics and reporting
fact_table.write \
    .format('parquet') \
    .mode('overwrite') \
    .save("/opt/spark-data/gold_fact_data/fact_table")


# ==========================================
# Stop Spark Session
# ==========================================

spark.stop()