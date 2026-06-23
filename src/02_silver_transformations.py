from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window

# Create SparkSession and connect to Spark cluster
spark = SparkSession.builder \
    .appName("Instacart Silver Layer") \
    .master("spark://spark-master:7077") \
    .getOrCreate()


# ==========================================
# Read Bronze Layer Data (Parquet Files)
# ==========================================

orders_df = spark.read.format('parquet').load("/opt/spark-data/bronze_data/stg_orders")
order_products_df = spark.read.format('parquet').load("/opt/spark-data/bronze_data/stg_order_products")
products_df = spark.read.format('parquet').load("/opt/spark-data/bronze_data/stg_products")
aisles_df = spark.read.format('parquet').load("/opt/spark-data/bronze_data/stg_aisles")
departments_df = spark.read.format('parquet').load("/opt/spark-data/bronze_data/stg_departments")


# ==========================================
# Clean and Transform Orders Dataset
# ==========================================

# Remove duplicate records
orders_df = orders_df.drop_duplicates()

# Remove records with null order_id
orders_df = orders_df.filter(col('order_id').isNotNull())

# Drop unnecessary column
orders_df = orders_df.drop('eval_set')

# Create a flag indicating whether an order is the customer's first order
orders_df = orders_df.withColumn(
    'Is_first_order',
    when(col('days_since_prior_order').isNull(), 'true')
    .otherwise('false')
).withColumn(
    'Is_first_order',
    col('Is_first_order').cast('boolean')
)

# Save transformed orders data to Silver Layer
orders_df.write \
    .format('parquet') \
    .mode('overwrite') \
    .save('/opt/spark-data/silver_data/transformed_orders')


# ==========================================
# Clean and Transform Order Products Dataset
# ==========================================

# Remove duplicate records
order_products_df = order_products_df.dropDuplicates()

# Remove records with null order_id or product_id
order_products_df = order_products_df.filter(col('order_id').isNotNull()) \
                                     .filter(col('product_id').isNotNull())

# Calculate basket size (number of products per order)
order_products_df = order_products_df.withColumn(
    'basket_size',
    count('product_id').over(Window.partitionBy('order_id'))
)

# Save transformed order products data to Silver Layer
order_products_df.write \
    .format('parquet') \
    .mode('overwrite') \
    .save('/opt/spark-data/silver_data/transformed_order_products')


# ==========================================
# Clean and Transform Products Dataset
# ==========================================

# Identify invalid aisle_id values that cannot be converted to integer
products_df.filter(
    expr("try_cast(aisle_id as int) is null") &
    col('aisle_id').isNotNull()
).show(truncate=False)

# Convert aisle_id to integer
products_df = products_df.withColumn(
    'aisle_id',
    expr("try_cast(aisle_id as int)")
)

# Remove records with invalid aisle_id values
products_df = products_df.filter(col('aisle_id').isNotNull())

# Remove duplicate records
products_df = products_df.drop_duplicates()

# Convert department_id to integer
products_df = products_df.withColumn(
    'department_id',
    col('department_id').cast('int')
)

# Remove records with null product_id
products_df = products_df.filter(col('product_id').isNotNull())

# Save transformed products data to Silver Layer
products_df.write \
    .format('parquet') \
    .mode('overwrite') \
    .save('/opt/spark-data/silver_data/transformed_products')


# ==========================================
# Clean and Transform Aisles Dataset
# ==========================================

# Remove duplicate records
aisles_df = aisles_df.dropDuplicates()

# Remove records with null aisle_id
aisles_df = aisles_df.filter(col('aisle_id').isNotNull())

# Standardize aisle names using InitCap
aisles_df = aisles_df.withColumn(
    'aisle',
    initcap('aisle')
)

# Save transformed aisles data to Silver Layer
aisles_df.write \
    .format('parquet') \
    .mode('overwrite') \
    .save('/opt/spark-data/silver_data/transformed_aisles')


# ==========================================
# Clean and Transform Departments Dataset
# ==========================================

# Remove duplicate records
departments_df = departments_df.dropDuplicates()

# Remove records with null department_id
departments_df = departments_df.filter(col('department_id').isNotNull())

# Standardize department names using InitCap
departments_df = departments_df.withColumn(
    'department',
    initcap('department')
)

# Save transformed departments data to Silver Layer
departments_df.write \
    .format('parquet') \
    .mode('overwrite') \
    .save('/opt/spark-data/silver_data/transformed_departments')


# ==========================================
# Stop Spark Session
# ==========================================

spark.stop()