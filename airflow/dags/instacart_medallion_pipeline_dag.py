from airflow.sdk import dag, task
from datetime import datetime
import subprocess


# ==========================================
# Bronze Layer Task
# ==========================================

# Executes the Bronze Layer PySpark job
# Responsible for ingesting raw Instacart CSV files
# and storing them in Parquet format

@task
def bronze_layer():

    cmd = [
        "docker",
        "exec",
        "spark-master",
        "/opt/spark/bin/spark-submit",
        "/opt/spark-app/bronze.py"
    ]

    # Execute Spark job inside Spark container
    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True
    )

    # Raise exception if Spark job fails
    if result.returncode != 0:
        raise Exception(result.stderr)

    return "Bronze Layer Completed"


# ==========================================
# Silver Layer Task
# ==========================================

# Executes the Silver Layer PySpark job
# Responsible for data cleaning, validation,
# standardization, and transformations

@task
def silver_layer():

    cmd = [
        "docker",
        "exec",
        "spark-master",
        "/opt/spark/bin/spark-submit",
        "/opt/spark-app/silver.py"
    ]

    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True
    )

    if result.returncode != 0:
        raise Exception(result.stderr)

    return "Silver Layer Completed"


# ==========================================
# Gold Dimension Layer Task
# ==========================================

# Executes the Gold Dimension Layer job
# Creates dimension tables required for
# dimensional modeling and star schema design

@task
def gold_dimension_layer():

    cmd = [
        "docker",
        "exec",
        "spark-master",
        "/opt/spark/bin/spark-submit",
        "/opt/spark-app/gold_dimension.py"
    ]

    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True
    )

    if result.returncode != 0:
        raise Exception(result.stderr)

    return "Gold Dimension Completed"


# ==========================================
# Gold Fact Layer Task
# ==========================================

# Executes the Gold Fact Layer job
# Creates the centralized fact table by
# joining transactional data with dimensions

@task
def gold_fact_layer():

    cmd = [
        "docker",
        "exec",
        "spark-master",
        "/opt/spark/bin/spark-submit",
        "/opt/spark-app/gold_fact.py"
    ]

    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True
    )

    if result.returncode != 0:
        raise Exception(result.stderr)

    return "Gold Fact Completed"


# ==========================================
# Data Quality Validation Task
# ==========================================

# Executes automated data quality checks
# Validates row counts, null values,
# and referential integrity constraints

@task
def data_quality_checks():

    cmd = [
        "docker",
        "exec",
        "spark-master",
        "/opt/spark/bin/spark-submit",
        "/opt/spark-app/data_quality_check.py"
    ]

    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True
    )

    if result.returncode != 0:
        raise Exception(result.stderr)

    return "Data Quality Checks Passed"


# ==========================================
# Business Insights Generation Task
# ==========================================

# Executes the Business Insights PySpark job
# Generates analytical datasets and KPIs
# from the Gold Fact Table and Dimension Tables.
#
# Insights Generated:
# - Top Products
# - Department Sales
# - Aisle Sales
# - Reorder Rate
# - Orders by Day
# - Orders by Hour
# - Top Reordered Products
# - Top First-Time Ordered Products

@task
def business_insights():

    cmd = [
        "docker",
        "exec",
        "spark-master",
        "/opt/spark/bin/spark-submit",
        "/opt/spark-app/business_insights.py"
    ]

    # Execute Spark job inside Spark container
    result = subprocess.run(
        cmd,
        capture_output=True,
        text=True
    )

    # Raise exception if Spark job fails
    if result.returncode != 0:
        raise Exception(result.stderr)

    return "Business Insights Generated"


# ==========================================
# Define Airflow DAG
# ==========================================

# Orchestrates the complete Medallion Architecture
# pipeline including:
#
# Bronze Layer (Raw Data Ingestion)
# Silver Layer (Data Cleaning & Transformation)
# Gold Dimension Layer (Dimension Tables)
# Gold Fact Layer (Fact Table)
# Data Quality Validation
# Business Insights & KPI Generation

@dag(
    dag_id="instacart_etl_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["spark", "etl", "instacart"]
)
def instacart_pipeline():

    # Execute Bronze Layer
    bronze = bronze_layer()

    # Execute Silver Layer
    silver = silver_layer()

    # Execute Gold Dimension Layer
    gold_dim = gold_dimension_layer()

    # Execute Gold Fact Layer
    gold_fact = gold_fact_layer()

    # Execute Data Quality Validation
    dq = data_quality_checks()
    
    # Execute Business Insights Layer
    insights = business_insights()

    # Define task dependencies
    # Bronze → Silver → Gold Dimension
    # → Gold Fact → Data Quality Checks

    bronze >> silver >> gold_dim >> gold_fact >> dq >> insights


# Register DAG with Airflow

instacart_pipeline()