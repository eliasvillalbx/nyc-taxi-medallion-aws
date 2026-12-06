# NYC Taxi Data Lakehouse: Serverless Medallion Architecture on AWS

![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5.3-E25A1C?logo=apachespark&logoColor=white)
![AWS S3](https://img.shields.io/badge/AWS-S3-569A31?logo=amazons3&logoColor=white)
![AWS Glue](https://img.shields.io/badge/AWS-Glue-FF9900?logo=amazonaws&logoColor=white)
![Amazon Athena](https://img.shields.io/badge/Amazon-Athena-232F3E?logo=amazonaws&logoColor=white)

## Overview

This project implements an end-to-end, serverless **Batch ETL Data Pipeline** following the **Medallion Architecture (Bronze, Silver, Gold)** using **PySpark** and **AWS** services. 

Designed to process ~3 million real-world trip records from the *NYC Taxi & Limousine Commission (TLC)* dataset, this pipeline ingests raw Parquet files, enforces strict schema validation, deduplicates records at scale, partitions data for optimal query performance, and serves business-ready KPIs via **Amazon Athena**.

---

## Architecture

```text
[NYC TLC Raw Data] 
       │
       ▼
┌─────────────────────────────────────────────────────────────┐
│                    Amazon S3 (Data Lake)                    │
│                                                             │
│  ┌─────────────┐      ┌─────────────┐      ┌─────────────┐  │
│  │  raw/       │ ───► │  bronze/    │ ───► │  silver/    │  │
│  │ (Landing)   │      │ (Audited)   │      │ (Cleaned &  │  │
│  └─────────────┘      └─────────────┘      │ Partitioned)│  │
│                                            └──────┬──────┘  │
│                                                   │         │
│                                            ┌──────▼──────┐  │
│  * Processed via AWS Glue (PySpark)        │  gold/      │  │
│                                            │ (Aggregated)│  │
│                                            └──────┬──────┘  │
└───────────────────────────────────────────────────┼─────────┘
                                                    │
                                                    ▼
                                         ┌────────────────────┐
                                         │  AWS Glue Crawler  │
                                         │   & Data Catalog   │
                                         └──────────┬─────────┘
                                                    │
                                                    ▼
                                         ┌────────────────────┐
                                         │   Amazon Athena    │
                                         │  (SQL Analytics)   │
                                         └────────────────────┘
```

### Data Layers Breakdown
1. **Bronze Layer (`src/01_bronze_ingest.py`):** Ingests raw data as-is without destructive transformations, appending ingestion audit metadata (`ingestion_timestamp`, `source_file`) and storing in Parquet format.
2. **Silver Layer (`src/02_silver_clean.py`):** Standardizes column names (`snake_case`) and data types, handles nulls, filters anomalous/corrupted records (negative fares/distances, out-of-range dates), deduplicates trips using **PySpark Window Functions (`row_number()`)**, calculates trip duration, and writes partitioned Parquet files (`year`/`month`).
3. **Gold Layer (`src/03_gold_aggregate.py`):** Produces two analytics-ready business tables:
   * `daily_revenue_summary`: Daily trip volume, passenger counts, revenue breakdown, and average tip percentages.
   * `pickup_zone_performance`: Revenue and ticket metrics segmented by pickup zone and payment method.

---

## Repository Structure

```text
nyc-taxi-medallion-aws/
├── data/
│   ├── raw/                     # Landing zone for raw NYC TLC Parquet files (git-ignored)
│   └── warehouse/               # Local simulation of S3 Bronze, Silver, and Gold layers
├── src/
│   ├── 01_bronze_ingest.py      # Raw ingestion + audit metadata
│   ├── 02_silver_clean.py       # Data quality, Window deduplication & partitioning
│   └── 03_gold_aggregate.py     # Business KPI aggregations
├── .gitignore
├── requirements.txt
└── README.md
```

---

## Local Setup & Execution Guide

You can clone and run the entire PySpark pipeline locally without an AWS account.

### Prerequisites
* **Python 3.9 – 3.12**
* **Java JDK 11 or 17** (Required by Apache Spark)
* *(Windows users only)*: `winutils.exe` and `hadoop.dll` configured under `HADOOP_HOME`.

### Step-by-Step Installation

1. **Clone the repository:**
   ```bash
   git clone https://github.com/YOUR-USERNAME/nyc-taxi-medallion-aws.git
   cd nyc-taxi-medallion-aws
   ```

2. **Create and activate a virtual environment:**
   * **Linux / macOS:**
     ```bash
     python3 -m venv venv
     source venv/bin/activate
     ```
   * **Windows (PowerShell):**
     ```powershell
     python -m venv venv
     .\venv\Scripts\Activate.ps1
     ```

3. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

4. **Download the sample dataset (~49 MB, ~2.96M rows):**
   * **Linux / macOS:**
     ```bash
     curl -o data/raw/yellow_tripdata_2024-01.parquet https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet
     ```
   * **Windows (PowerShell):**
     ```powershell
     Invoke-WebRequest -Uri "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet" -OutFile "data\raw\yellow_tripdata_2024-01.parquet"
     ```

5. **Run the pipeline sequentially:**
   ```bash
   python src/01_bronze_ingest.py
   python src/02_silver_clean.py
   python src/03_gold_aggregate.py
   ```

---

## AWS Cloud Deployment

To run this pipeline in a production-like serverless environment on AWS:

1. **Amazon S3:** Create a bucket (e.g., `nyc-taxi-medallion-datalake`) with prefixes `raw/`, `bronze/`, `silver/`, and `gold/`. Upload the raw Parquet file to `raw/`.
2. **IAM Role:** Create an IAM Role for **AWS Glue** with `AWSGlueServiceRole` and S3 read/write permissions.
3. **AWS Glue ETL Jobs:** Create 3 Glue Spark jobs (Glue 4.0, Worker type `G.1X`, 2 workers) using the scripts in `src/`, replacing local paths with `s3://` URIs.
4. **AWS Glue Crawler:** Point a crawler to `s3://<your-bucket>/gold/` to automatically infer schemas and register tables in the **AWS Glue Data Catalog**.
5. **Amazon Athena:** Query the Gold tables directly using standard SQL:
   ```sql
   SELECT 
       trip_date, 
       total_trips, 
       total_revenue, 
       avg_tip_percentage
   FROM nyc_taxi_db.daily_revenue_summary
   ORDER BY trip_date ASC
   LIMIT 10;
   ```

---

## Key Engineering Highlights
* **Partition Pruning:** Partitioning the Silver layer by `year` and `month` reduces data scanned and query costs in Amazon Athena.
* **Idempotency:** Overwrite modes and deterministic deduplication ensure jobs can be safely re-run without duplicating records.
* **Columnar Storage:** End-to-end use of Apache Parquet optimizes compression and analytical read speeds.