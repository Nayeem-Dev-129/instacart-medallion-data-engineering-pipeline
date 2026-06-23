from pyspark.sql import SparkSession

# Create SparkSession and connect to Spark cluster
spark = SparkSession.builder \
    .appName("Instacart Bronze Layer") \
    .master("spark://spark-master:7077") \
    .getOrCreate()


# ==========================================
# Read Raw Instacart CSV Files
# ==========================================

# Read orders dataset
orders_df = spark.read.format('csv') \
    .option('inferSchema', True) \
    .option('header', True) \
    .load("/opt/spark-data/instacart/orders.csv")

# Read order-products dataset
order_products_df = spark.read.format('csv') \
    .option('inferSchema', True) \
    .option('header', True) \
    .load("/opt/spark-data/instacart/order_products.csv")

# Read products dataset
products_df = spark.read.format('csv') \
    .option('inferSchema', True) \
    .option('header', True) \
    .load("/opt/spark-data/instacart/products.csv")

# Read aisles dataset
aisles_df = spark.read.format('csv') \
    .option('inferSchema', True) \
    .option('header', True) \
    .load("/opt/spark-data/instacart/aisles.csv")

# Read departments dataset
departments_df = spark.read.format('csv') \
    .option('inferSchema', True) \
    .option('header', True) \
    .load("/opt/spark-data/instacart/departments.csv")


# ==========================================
# Bronze Layer
# Store Raw Data in Parquet Format
# ==========================================

# Save orders data as Delta table
orders_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save("/opt/spark-data/bronze_data/stg_orders")

# Save order-products data as Delta table
order_products_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save("/opt/spark-data/bronze_data/stg_order_products")

# Save products data as Delta table
products_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save("/opt/spark-data/bronze_data/stg_products")

# Save aisles data as Delta table
aisles_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save("/opt/spark-data/bronze_data/stg_aisles")

# Save departments data as Delta table
departments_df.write \
    .format("parquet") \
    .mode("overwrite") \
    .save("/opt/spark-data/bronze_data/stg_departments")


# ==========================================
# Stop Spark Session
# ==========================================

spark.stop()