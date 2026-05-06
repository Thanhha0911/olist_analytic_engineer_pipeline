# Olist Data Engineering Portfolio

A modern data pipeline project designed to transform raw e-commerce data from Olist (the largest department store in Brazilian marketplaces) into actionable business insights. This project focuses on **dbt** for modeling and **Apache Airflow** for orchestration.

## 🎯 Objective of Project
The primary goal is to build a scalable and maintainable Data Warehouse using a Modern Data Stack. It automates the extraction, loading, and transformation (ELT) processes to provide high-quality data for:
- **Customer Analytics**: Identifying high-value customers and retention patterns.
- **Operational Excellence**: Monitoring delivery SLAs and logistics efficiency.
- **Financial Reporting**: Tracking revenue and payment performance.
- **Product Strategy**: Analyzing category performance and cancellation rates.

## 🏢 Business Context
Olist connects small businesses across Brazil to large marketplaces. This ecosystem generates complex data involving multiple entities: orders, payments, reviews, products, and marketing leads.
This project addresses business challenges such as:
- Calculating **Customer Lifetime Value (LTV)** for targeted marketing.
- Performing **Cohort Analysis** to understand customer retention.
- Predicting **Delivery Delays** to improve customer satisfaction.
- Monitoring **Seller Performance** to maintain marketplace quality.

## 🏗️ Architecture
The project follows a **Medallion Architecture** (Multi-layer) implemented within **DuckDB**:

1.  **Raw Layer**: 1-1 mirror of source data (PostgreSQL/CSV).
2.  **Staging Layer**: Cleaning, deduplication, and standardized naming conventions.
3.  **Intermediate Layer**: Denormalization, feature engineering, and complex joins (e.g., enriching orders with geolocation).
4.  **Marts Layer**: Domain-specific tables (Customer, Finance, Operations, Product) optimized for BI and ML consumption.

## 📊 Data Flow
The following diagram illustrates the automated flow managed by Airflow and dbt:

![Data Pipeline Architecture](pipeline.png)

## 🛠️ Techstack
- **Orchestration**: [Apache Airflow](https://airflow.apache.org/) - Manages DAGs for ingestion and transformation.
- **Transformation**: [dbt (Data Build Tool)](https://www.getdbt.com/) - Handles modular SQL modeling, testing, and documentation.
- **Database/Warehouse**: [DuckDB](https://duckdb.org/) - An in-process SQL OLAP database management system for fast analytical queries.
- **Language**: Python (for ingestion scripts and Airflow) and SQL (for dbt modeling).
- **Documentation**: dbt-generated docs and Markdown data dictionaries.
