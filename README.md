# End-to-End E-Commerce & Supply Chain Lakehouse in Databricks

![Databricks](https://img.shields.io/badge/Databricks-Lakehouse-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-ACID_&_Time_Travel-00ADD8?style=for-the-badge)
![PySpark](https://img.shields.io/badge/PySpark-ETL-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Spark SQL](https://img.shields.io/badge/Spark_SQL-Data_Modeling-336791?style=for-the-badge)

## 1. Business Problem & Project Overview

In e-commerce operations, delayed deliveries directly erode customer satisfaction, driving negative reviews and lowering repeat purchase rates. This project implements an end-to-end **Medallion Lakehouse Architecture (Bronze $\rightarrow$ Silver $\rightarrow$ Gold)** in Databricks using the **Brazilian E-Commerce Public Dataset by Olist** (~100,000 real orders across 9 relational tables).

**Primary analytical objectives:**
* Quantify the exact impact of delivery delays (`actual_delivery_date` vs. `estimated_delivery_date`) on customer review scores.
* Track monthly GMV (Gross Merchandise Value), seasonality, and freight-to-revenue ratios across product categories.
* Measure multi-month customer retention using cohort analysis.
* Demonstrate production-grade data engineering & analytics practices: data quarantine, schema standardization, dimensional modeling (Star Schema), ACID upserts (`MERGE INTO`), Delta Time Travel, and Liquid Clustering.

---

## 2. Lakehouse Architecture

```mermaid
flowchart LR
    subgraph Sources ["Raw Source (Unity Catalog Volumes / DBFS)"]
        CSV[("9 Olist CSV Files<br/>(Orders, Items, Payments,<br/>Reviews, Customers, etc.)")]
    end

    subgraph Bronze ["Bronze Layer (Raw Delta Tables)"]
        B_ALL["bronze_* tables<br/>• Raw schema ingestion<br/>• Multi-line & escape parsing<br/>• Audit metadata (_ingest_ts, _source_file)"]
    end

    subgraph Silver ["Silver Layer (Cleaned & Conformed)"]
        S_CLEAN["silver_orders, silver_customers,<br/>silver_sellers, silver_products,<br/>silver_order_items, silver_order_payments,<br/>silver_order_reviews, silver_geolocation"]
        S_QUAR["silver_orders_quarantine<br/>(Invalid delivery timelines)"]
    end

    subgraph Gold ["Gold Layer (Star Schema + Liquid Clustering)"]
        G_FACT["Fact Tables<br/>• gold_fact_orders<br/>• gold_fact_order_items"]
        G_DIM["Dimension Tables<br/>• gold_dim_customers<br/>• gold_dim_products<br/>• gold_dim_sellers<br/>• gold_dim_date"]
    end

    subgraph BI ["Analytics & Governance"]
        DASH["Databricks AI/BI Dashboard<br/>(KPIs, Delivery Delays, Cohorts)"]
        DELTA["Delta Lake Features<br/>(MERGE INTO, Time Travel, OPTIMIZE)"]
    end

    CSV --> B_ALL
    B_ALL --> S_CLEAN
    B_ALL --> S_QUAR
    S_CLEAN --> G_FACT
    S_CLEAN --> G_DIM
    G_FACT --> DASH
    G_DIM --> DASH
    S_CLEAN -.-> DELTA
    G_FACT -.-> DELTA
