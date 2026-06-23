# 🚀 Instacart Medallion Data Engineering Pipeline using PySpark & Airflow

## 📌 Project Overview

Built an end-to-end Data Engineering pipeline processing over **32.4 million order-product records and 3.4 million orders** using **PySpark, Apache Airflow, and Docker** following the **Medallion Architecture (Bronze → Silver → Gold)**.

The pipeline ingests raw Instacart grocery shopping data, performs large-scale data cleaning and transformations, creates analytical dimension and fact tables, executes automated data quality checks, and generates business insights for downstream analytics.

---

## 📈 Project Highlights

- Processed **32.4+ Million Order-Product Records**
- Processed **3.4+ Million Orders**
- Built **Bronze → Silver → Gold Medallion Architecture**
- Automated using **Apache Airflow**
- Implemented **Parquet Storage**
- Added **Data Quality Validation Framework**
- Containerized using **Docker**

---

## 🎯 Problem Statement

E-commerce platforms generate massive amounts of raw transactional data from customers, products, and orders. This data is often inconsistent, incomplete, and not directly suitable for analytical reporting.

👉This project addresses these challenges by:

*Ingesting raw data into a scalable data lake architecture
*Cleaning and standardizing datasets
*Building analytics-ready data models
*Performing automated data quality validation
*Generating actionable business insights

---

## 🏗️ Architecture

### Medallion Architecture

```text
Raw CSV Files
      │
      ▼
 Bronze Layer
(Data Ingestion)
      │
      ▼
 Silver Layer
(Data Cleaning & Transformation)
      │
      ▼
 Gold Dimension Tables
      │
      ▼
 Gold Fact Table
      │
      ▼
 Data Quality Checks
      │
      ▼
 Business Analytics
```

---

## ⚙️ Tech Stack

| Category | Technology |
|-----------|-----------|
| Language | Python |
| Data Processing | PySpark |
| Storage Layer | Parquet |
| Workflow Orchestration | Apache Airflow |
| Containerization | Docker |
| Version Control | Git & GitHub |
| Dataset | Instacart Market Basket Analysis |

---

## 📥 Dataset

**Dataset:** Instacart Market Basket Analysis

### Files Used

- orders.csv
- order_products.csv
- products.csv
- aisles.csv
- departments.csv

### Dataset Statistics

- 32.4+ Million Order-Product Records
- 3.4+ Million Orders
- 49K+ Products
- 134 Aisles
- 21 Departments

### Dataset Source

Full dataset is not included due to size limitations.

A small sample dataset is provided for testing.

#### Original Dataset:

https://www.kaggle.com/datasets/psparks/instacart-market-basket-analysis

---


## 📂 Project Structure

The project follows a structured layout separating notebooks and visualization outputs:
  
```
instacart-medallion-data-pipeline/
│
├── airflow/
│   └── dags/
│       └── instacart_medallion_pipeline_dag.py
│
├── src/
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_transformations.py
│   ├── 03_gold_dimensions.py
│   ├── 04_gold_fact_table.py
|   ├── 05_data_quality_checks.py
│   └── 06_business_insights.py
│   
├── data/
│   └── sample/
│       ├── orders_sample.csv
│       ├── order_products_sample.csv
│       ├── products_sample.csv
│       ├── aisles_sample.csv
│       └── departments_sample.csv
│
├── output_screenshots/
|   ├── airflow_dag.png
|   |
│   ├── top_products/
│   │   ├── chart.png
│   │   └── table.png
│   │
│   ├── department_sales/
│   │   ├── chart.png
│   │   └── table.png
│   │
│   ├── aisle_sales/
│   │   ├── chart.png
│   │   └── table.png
│   │
│   ├── orders_by_day/
│   │   ├── chart.png
│   │   └── table.png
│   │
│   ├── orders_by_hour/
│   │   ├── chart.png
│   │   └── table.png
│   │
│   ├── reordered_rate.png
│   │
│   ├── top_reordered_products/
│   │   ├── chart.png
│   │   └── table.png
│   │
│   └── top_first_time_ordered_products/
│       ├── chart.png
│       └── table.png
│
├── docker/
│   ├── Dockerfile
│   └── docker-compose.yml
|
├── requirements.txt
├── .gitignore
└── README.md

```

## 🔄 Data Pipeline

### 🥉 Bronze Layer

#### Purpose

- Ingest raw CSV files
- Preserve source data
- Convert data into Parquet format

#### Activities

- Schema inference
- Raw data loading
- Parquet storage

#### Output

- Bronze Orders
- Bronze Products
- Bronze Departments
- Bronze Aisles
- Bronze Order Products

---

### 🥈 Silver Layer

#### Purpose

Transform raw datasets into clean, reliable, analytics-ready datasets.

#### Activities

- Data cleaning
- Null handling
- Duplicate removal
- Data type corrections
- Dataset joins
- Standardization

#### Real-world Data Issues Resolved

- Invalid values
- Data inconsistencies
- Schema mismatches
- Missing records

#### Output

- Cleaned transactional dataset

---

### 🥇 Gold Layer

#### Purpose

Create dimensional models and business-ready datasets.

### Dimension Tables

- Dim Order
- Dim Product
- Dim Department
- Dim Aisle

### Fact Table

- Fact Order Details

### Business Metrics Generated

- Product Orders
- Department Performance
- Aisle Performance
- Reorder Statistics
- Customer Ordering Patterns

---

## ✅ Data Quality Checks

Implemented automated validation checks to ensure data reliability.

### Checks Performed

- Null Value Validation
- Duplicate Record Validation
- Record Count Validation
- Primary Key Validation
- Referential Integrity Checks

### Benefits

- Improved data trustworthiness
- Early detection of pipeline issues
- Reliable downstream analytics

---

## 🌬️ Apache Airflow Orchestration

The pipeline is orchestrated using Apache Airflow through the DAG:

`instacart_medallion_pipeline`

### Airflow DAG

![Airflow DAG](output_screenshots/airflow_dag.png)

### DAG Flow

```text
Bronze Layer
      ↓
Silver Layer
      ↓
Gold Dimension Layer
      ↓
Gold Fact Layer
      ↓
Data Quality Checks Layer
      ↓
Business Insights Layer
```

### Features

- Workflow Scheduling
- Task Dependency Management
- Failure Monitoring
- Pipeline Logging
- Automated Execution

---

## 📊 Business Insights Generated

---

### 🔝 Top Products

![Top Products](output_screenshots/top_products/chart.png)

Shows the most frequently ordered products. These products have the highest demand and contribute significantly to overall sales.

---

### 🏬 Department Sales

![Department Sales](output_screenshots/department_sales/chart.png)

Highlights which departments generate the most orders. This helps identify high-performing categories in the business.

---

### 🛒 Aisle Sales

![Aisle Sales](output_screenshots/aisle_sales/chart.png)

Provides a more granular view of product categories within departments, helping analyze customer preferences at aisle level.

---

### 🔁 Reorder Rate

![Reorder Rate](output_screenshots/reordered_rate.png)

Indicates the proportion of reordered products. A higher reorder rate suggests strong customer retention and product satisfaction.

---

### 🗓️ Orders by Day

![Orders by Day](output_screenshots/orders_by_day/chart.png)

Shows how orders are distributed across different days of the week, helping identify peak shopping days.

---

### ⏰ Orders by Hour

![Orders by Hour](output_screenshots/orders_by_hour/chart.png)

Displays customer activity throughout the day. Typically, peak ordering hours occur during daytime or evening.

---

### 🔄 Top Reordered Products

![Top Reordered Products](output_screenshots/top_reordered_products/chart.png)

Shows products that are most frequently reordered, indicating strong customer loyalty and repeat demand.

---

### 🆕 Top First-Time Ordered Products

![Top First Time Products](output_screenshots/top_first_time_ordered_products/chart.png)

Represents products that are commonly purchased for the first time, helping identify popular entry-point items for customers.

---

## 💡 Key Engineering Concepts Demonstrated

- ETL Pipeline Development
- Medallion Architecture
- Parquet Storage Implementation
- PySpark Transformations
- Workflow Orchestration using Apache Airflow
- Docker-Based Deployment
- Data Quality Monitoring
- Fact & Dimension Modeling
- Large-Scale Data Processing
- Business Insights Generation

---

## 🚀 Future Enhancements

- Real-Time Streaming using Apache Kafka
- Planning to migrate the Bronze, Silver, and Gold layers to Delta Lake
- Cloud Deployment on AWS
- CI/CD Integration
- Data Catalog Integration
- Automated Unit Testing
- Power BI Dashboard Integration

---

## 🚀 Conclusion

This project demonstrates how raw data can be transformed into actionable insights using a structured data engineering approach.

---

## 👤 Author

**Mohammed Nayeem Uddin**
Aspiring Data Engineer

**Skills:** SQL | Python | PySpark | Apache Airflow | Docker | Databricks | Power BI | Git
