# End-to-End Invoice Data Pipeline (Postgres → S3 → Snowflake → dbt → Superset)

![Recording2026-03-10221619-ezgif com-video-to-gif-converter](https://github.com/user-attachments/assets/a0b7e3ca-66a3-47c1-b410-0e847d689853)


## Overview

This project implements an **end-to-end modern data engineering pipeline** that extracts transactional invoice data from PostgreSQL, stores it in Amazon S3, loads it into Snowflake, transforms it using dbt, and visualizes insights using Superset. The pipeline is orchestrated using Apache Airflow.

Snowflake Layers:
* **RAW Layer** – Latest operational data in Snowflake
* **Bronze Layer** – Cleaned staging models
* **Silver Layer** – Business logic transformations
* **Gold Layer** – Dimensional models (fact & dimension tables) for analytics

The system performs **incremental data ingestion**, ensuring only new or updated data is processed daily.

---

## Architecture

```
PostgreSQL
    │
    │ Incremental Extraction
    ▼
Apache Airflow
    │
    │ Export CSV
    ▼
Amazon S3 (Data Lake - Raw Files)
    │
    │ COPY INTO
    ▼
Snowflake RAW Layer
    │
    │ MERGE (Upsert)
    ▼
dbt Snapshot Layer (SCD Type 2)
    │
    ▼
dbt Bronze Models
    │
    ▼
dbt Silver Models
    │
    ▼
dbt Gold Models (Fact + Dimensions)
    │
    ▼
Cube Cloud as Semantic Layer
    │
    ▼    
Apache Superset Dashboard
```

---

## Pipeline Workflow

### 1. Extract Data from PostgreSQL

Airflow extracts **incremental data** based on `created_at` and `updated_at` columns. The extracted data is written to CSV files.

---

### 2. Load Data to Amazon S3

Each table is exported to S3:

```
s3://daily-invoice-pipeline/raw/<table>/<date>.csv
```

Example:

```
s3://daily-invoice-pipeline/raw/customers/2026-03-10.csv
```

---

### 3. Load Data into Snowflake

Airflow loads S3 data into **Snowflake staging tables**.

---

### 4. Merge Staging Data into RAW Tables

A **MERGE (upsert)** operation updates existing records or inserts new ones. This ensures the RAW layer always contains the **latest version of records**.

---

### 5. dbt Snapshots (History Tracking)

The RAW tables keep only the **current state**. Historical changes are stored using **dbt snapshots (SCD Type 2)**.

---

### 6. dbt Transformations

Data is transformed through layered models:

#### Bronze

Basic cleaning and standardization.

#### Silver

Business logic transformations.


#### Gold

Analytics-ready dimensional models.

---

### 7. Analytics Dashboard

Apache Superset dashboards provide insights such as:

* Daily revenue
* Invoice status distribution
* Payment trends
* Customer activity


---

## Airflow DAG

Main DAG: **`full_invoice_pipeline`**

Tasks include:

1. Export Postgres tables to S3
2. Load S3 files into Snowflake staging
3. Merge staging tables into RAW tables
4. Run dbt snapshots
5. Run dbt transformations (bronze → silver → gold)

Pipeline schedule:

```
@daily
```

---

## Incremental Data Processing

The pipeline processes **only new or updated records**, improving efficiency and scalability.

---

## Key Features

✔ Incremental data ingestion
✔ Automated orchestration with Airflow
✔ Data lake storage with S3
✔ Cloud data warehouse using Snowflake
✔ History tracking with dbt snapshots
✔ Dimensional modeling (fact/dimension)
✔ BI dashboard with Superset

