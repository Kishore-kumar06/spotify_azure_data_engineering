# 🎵 Spotify End-to-End Azure Data Engineering Project

## 📌 Project Overview

This project demonstrates an **end-to-end Azure Data Engineering pipeline** that incrementally ingests data from **Azure SQL Database**, orchestrates data movement using **Azure Data Factory (ADF)**, transforms the data using **Azure Databricks (PySpark)**, and stores curated datasets in **Azure Data Lake Storage Gen2** as **Delta** format following the **Medallion Architecture (Bronze → Silver → Gold)**.

The solution is designed using **incremental loading**, **idempotent processing**, **streaming ingestion**, **Delta Lake**, and **Databricks Declarative Pipelines** to simulate a resilient  data pipeline.

---

# 📂 Project Architecture

```text
Azure SQL Database
        │
        ▼
Azure Data Factory
(Dynamic Incremental Pipeline)
        │
        ▼
Azure Data Lake Storage Gen2
(Bronze Layer - Parquet)
        │
        ▼
Databricks Auto Loader
(Stream Read)
        │
        ▼
PySpark Transformations
        │
        ▼
Azure Data Lake Storage Gen2
(Silver Layer - Delta Tables)
        │
        ▼
Jinja SQL Transformation
        │
        ▼
Gold Layer
(Curated Analytics Tables)
```

---

# 📊 Source Data

The source system consists of the following dimension and fact tables.

- DimUser
- DimArtist
- DimTrack
- DimDate
- FactStream

These tables were created inside **Azure SQL Database** and populated with sample Spotify streaming data.

---

# ☁ Azure Resources Used

The following Azure resources were used to implement the end-to-end data engineering solution:

- Azure SQL Server
- Azure SQL Database
- Azure Data Factory
- Azure Databricks
- Azure Data Lake Storage Gen2
- Azure Access Connector
- Unity Catalog

---

# 🪙 Data Lake Structure

The Data Lake follows the Medallion Architecture.

```text
ADLS Gen2

├── Bronze
│     ├── parquet files
│     └── checkpoint
│
├── Silver
│     ├── Delta Tables
│     └── Checkpoints
│
└── Gold
      └── Curated Tables
```

---

# 🔄 Incremental Loading Strategy

To support idempotent incremental processing,

a checkpoint JSON file is maintained inside the Bronze layer.

The checkpoint stores the latest processed timestamp.

During every pipeline execution:

- Read last processed timestamp
- Extract only newly inserted records
- Export incremental data
- Update checkpoint timestamp

This prevents duplicate ingestion and enables efficient incremental processing.

---

# ⚙ Azure Data Factory Pipeline

A **dynamic metadata-driven pipeline** was developed to process all source tables.

Pipeline activities include:

- Lookup Activity
- Set Variable
- Copy Activity
- If Condition
- Update Variable
- Delete Activity
- ForEach Activity

The pipeline loops through all source tables and exports them into the Bronze layer as Parquet files.

### Features

- Dynamic Pipeline
- Metadata Driven
- Incremental Load
- Idempotent Processing
- Parameterized Datasets
- AutoResolve Integration Runtime

### Pipeline Execution

![ADF Pipeline](docs/screenshots/sql-to-adls-incremental_load-pipeline.png)

---

# ⚡ Databricks Processing

The Bronze Parquet files are ingested using **Databricks Auto Loader**.

Processing includes:

- Stream Reading
- Schema Inference
- Drop Rescued Data
- Remove Duplicates
- Trim String Columns
- Null Handling
- Data Type Casting
- Write as Delta Tables

The processed data is stored in the Silver layer.

Managed Delta tables are created using Unity Catalog.

---

# 🥈 Silver Layer

The Silver layer stores cleaned and validated datasets.

Tables:

- dimuser
- dimartist
- dimtrack
- dimdate
- factstream

---

# 🥇 Gold Layer

Business-ready datasets are generated using **Jinja SQL Templates**.

The Gold layer joins multiple dimension tables to prepare analytics-ready datasets.

Example joins include:

- DimUser
- DimTrack
- DimDate

These curated datasets are intended for reporting and dashboarding.

---

# 📈 Declarative Pipelines

Databricks Declarative Pipelines were implemented to automate transformations.

Pipeline features:

- Streaming Tables
- Implement Slowly Changing Dimensions (SCD Type 1 & Type 2)
- Automatic Incremental Processing

Pipeline execution:

![Databricks Pipeline](docs/screenshots/pipeline_successful_execution.png)

---

# 📌 Future Enhancements

- Ingest data from external sources (e.g., Spotify API)
- CI/CD using Azure DevOps
- Pipeline Scheduling
- Data Quality Expectations
- Monitoring & Alerting
- Power BI Dashboard
- Unit Testing
- Error Handling Framework

---