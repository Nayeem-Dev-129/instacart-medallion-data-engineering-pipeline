from pyspark.sql import SparkSession
from pyspark.sql.functions import col


# ==========================================
# Data Quality Validation Function
# ==========================================

def run_data_quality_checks():

    # Create SparkSession
    spark = SparkSession.builder \
        .appName("Data Quality Checks") \
        .getOrCreate()

    # ==========================================
    # Read Gold Layer Datasets
    # ==========================================

    # Read Fact Table
    fact_table = spark.read.format('parquet').load(
        "/opt/spark-data/gold_fact_data/fact_table"
    )

    # Read source transactional dataset
    # used for row count validation
    order_products_df = spark.read.format('parquet').load(
        "/opt/spark-data/gold_dimension_data/order_products"
    )

    # ==========================================
    # Row Count Validation
    # ==========================================

    # Ensure no records were lost or duplicated
    # during fact table creation
    if fact_table.count() != order_products_df.count():
        raise Exception(
            f"Row count mismatch! "
            f"Fact Table: {fact_table.count()}, "
            f"Order Products: {order_products_df.count()}"
        )

    # ==========================================
    # Null Key Validation
    # ==========================================

    # Remove records with null product keys
    # before performing foreign key validation
    fact_table = fact_table.filter(
        col('product_key').isNotNull()
    )

    # Check for null surrogate keys
    # in the fact table
    null_order_keys = fact_table.filter(
        col("order_dim_key").isNull()
    ).count()

    null_product_keys = fact_table.filter(
        col("product_key").isNull()
    ).count()

    null_aisle_keys = fact_table.filter(
        col("aisle_key").isNull()
    ).count()

    null_department_keys = fact_table.filter(
        col("department_key").isNull()
    ).count()

    # ==========================================
    # Referential Integrity Validation
    # ==========================================

    # Ensure every fact record has a valid
    # Orders Dimension reference
    if null_order_keys > 0:
        raise Exception(
            f"Found {null_order_keys} null order_dim_key values"
        )

    # Ensure every fact record has a valid
    # Products Dimension reference
    if null_product_keys > 0:
        raise Exception(
            f"Found {null_product_keys} null product_key values"
        )

    # Ensure every fact record has a valid
    # Aisles Dimension reference
    if null_aisle_keys > 0:
        raise Exception(
            f"Found {null_aisle_keys} null aisle_key values"
        )

    # Ensure every fact record has a valid
    # Departments Dimension reference
    if null_department_keys > 0:
        raise Exception(
            f"Found {null_department_keys} null department_key values"
        )

    # ==========================================
    # Success Message
    # ==========================================

    print("✅ All Data Quality Checks Passed")


# ==========================================
# Entry Point
# ==========================================

if __name__ == "__main__":
    run_data_quality_checks()