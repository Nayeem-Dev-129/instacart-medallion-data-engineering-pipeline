from pyspark.sql import SparkSession
from pyspark.sql.functions import *

# Create SparkSession and connect to Spark cluster
spark = SparkSession.builder \
    .appName("Instacart Business Insights Layer") \
    .master("spark://spark-master:7077") \
    .getOrCreate()


# ==========================================
# Read Gold Layer Tables
# ==========================================

# Read Fact Table
fact_table = spark.read.format('parquet').load(
    "/opt/spark-data/gold_fact_data/fact_table"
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

# Read Orders Dimension Table
dim_orders_df = spark.read.format('parquet').load(
    "/opt/spark-data/gold_dimension_data/dim_orders"
)


# ==========================================
# Build Analytics Dataset
# ==========================================

# Join Fact Table with Dimension Tables
# This creates a business-friendly dataset
# that can be used for reporting and analytics

analytics_df = fact_table \
    .join(dim_products_df, on='product_key', how='left') \
    .join(dim_aisles_df, on='aisle_key', how='left') \
    .join(dim_departments_df, on='department_key', how='left') \
    .join(dim_orders_df, on='order_dim_key', how='left')


# ==========================================
# Top Products Analysis
# ==========================================

# Identify the most frequently ordered products

top_products = analytics_df.groupBy("product_name") \
    .count() \
    .withColumnRenamed("count", "top_products") \
    .orderBy(col("top_products").desc())

# Save top products analysis

top_products.write \
    .format("parquet") \
    .mode("overwrite") \
    .save("/opt/spark-data/business_insights/top_products")


# ==========================================
# Department Performance Analysis
# ==========================================

# Calculate total orders for each department

department_sales = analytics_df.groupBy("department") \
    .count() \
    .withColumnRenamed("count", "total_orders") \
    .orderBy(col("total_orders").desc())

# Save department performance analysis

department_sales.write \
    .format("parquet") \
    .mode("overwrite") \
    .save("/opt/spark-data/business_insights/department_sales")


# ==========================================
# Aisle Performance Analysis
# ==========================================

# Calculate total orders for each aisle

aisle_sales = analytics_df.groupBy("aisle") \
    .count() \
    .withColumnRenamed("count", "total_orders") \
    .orderBy(col("total_orders").desc())

# Save aisle performance analysis

aisle_sales.write \
    .format("parquet") \
    .mode("overwrite") \
    .save("/opt/spark-data/business_insights/aisle_sales")


# ==========================================
# Reorder Rate Analysis
# ==========================================

# Calculate the percentage of products
# that were reordered by customers

reorder_rate = analytics_df.select(
    avg("reordered").alias("reorder_rate")
)

# Save reorder rate analysis

reorder_rate.write \
    .format("parquet") \
    .mode("overwrite") \
    .save("/opt/spark-data/business_insights/reorder_rate")


# ==========================================
# Orders by Day Analysis
# ==========================================

# Calculate total orders for each day of week

orders_by_day = analytics_df.groupBy("order_dow") \
    .count() \
    .withColumnRenamed("count", "total_orders") \
    .orderBy(col("total_orders").desc())

# Convert numeric day values into
# human-readable day names

orders_by_day_named = orders_by_day.withColumn(
    "day_name",
    when(col("order_dow") == 0, "Sunday")
    .when(col("order_dow") == 1, "Monday")
    .when(col("order_dow") == 2, "Tuesday")
    .when(col("order_dow") == 3, "Wednesday")
    .when(col("order_dow") == 4, "Thursday")
    .when(col("order_dow") == 5, "Friday")
    .when(col("order_dow") == 6, "Saturday")
)

# Save day-wise order analysis

orders_by_day_named.write \
    .format("parquet") \
    .mode("overwrite") \
    .save("/opt/spark-data/business_insights/orders_by_day")


# ==========================================
# Orders by Hour Analysis
# ==========================================

# Calculate total orders for each hour

orders_by_hour = analytics_df.groupBy("order_hour_of_day") \
    .count() \
    .withColumnRenamed("count", "total_orders") \
    .orderBy(col("total_orders").desc())

# Convert hour values into
# business-friendly labels

orders_by_hour_named = orders_by_hour.withColumn(
    "hour_label",
    when(col("order_hour_of_day") == 0, "12 AM")
    .when(col("order_hour_of_day") == 1, "1 AM")
    .when(col("order_hour_of_day") == 2, "2 AM")
    .when(col("order_hour_of_day") == 3, "3 AM")
    .when(col("order_hour_of_day") == 4, "4 AM")
    .when(col("order_hour_of_day") == 5, "5 AM")
    .when(col("order_hour_of_day") == 6, "6 AM")
    .when(col("order_hour_of_day") == 7, "7 AM")
    .when(col("order_hour_of_day") == 8, "8 AM")
    .when(col("order_hour_of_day") == 9, "9 AM")
    .when(col("order_hour_of_day") == 10, "10 AM")
    .when(col("order_hour_of_day") == 11, "11 AM")
    .when(col("order_hour_of_day") == 12, "12 PM")
    .when(col("order_hour_of_day") == 13, "1 PM")
    .when(col("order_hour_of_day") == 14, "2 PM")
    .when(col("order_hour_of_day") == 15, "3 PM")
    .when(col("order_hour_of_day") == 16, "4 PM")
    .when(col("order_hour_of_day") == 17, "5 PM")
    .when(col("order_hour_of_day") == 18, "6 PM")
    .when(col("order_hour_of_day") == 19, "7 PM")
    .when(col("order_hour_of_day") == 20, "8 PM")
    .when(col("order_hour_of_day") == 21, "9 PM")
    .when(col("order_hour_of_day") == 22, "10 PM")
    .when(col("order_hour_of_day") == 23, "11 PM")
)

# Save hourly order analysis

orders_by_hour_named.write \
    .format("parquet") \
    .mode("overwrite") \
    .save("/opt/spark-data/business_insights/orders_by_hour")


# ==========================================
# Top Reordered Products Analysis
# ==========================================

# Identify products with the highest
# number of repeat purchases

top_reordered = analytics_df \
    .filter(col("reordered") == 1) \
    .groupBy("product_name") \
    .count() \
    .withColumnRenamed("count", "reorder_count") \
    .orderBy(col("reorder_count").desc())

# Save reordered products analysis

top_reordered.write \
    .format("parquet") \
    .mode("overwrite") \
    .save("/opt/spark-data/business_insights/top_reordered_products")


# ==========================================
# Top First-Time Ordered Products Analysis
# ==========================================

# Identify products that are most commonly
# purchased for the first time

top_first_time = analytics_df \
    .filter(col("reordered") == 0) \
    .groupBy("product_name") \
    .count() \
    .withColumnRenamed("count", "ordered_first_time") \
    .orderBy(col("ordered_first_time").desc())

# Save first-time ordered products analysis

top_first_time.write \
    .format("parquet") \
    .mode("overwrite") \
    .save("/opt/spark-data/business_insights/top_first_time_products")


# ==========================================
# Stop Spark Session
# ==========================================

spark.stop()