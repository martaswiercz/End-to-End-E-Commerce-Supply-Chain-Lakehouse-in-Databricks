# End-to-End E-Commerce & Supply Chain Lakehouse in Databricks

![Databricks](https://img.shields.io/badge/Databricks-Lakehouse-FF3621?style=for-the-badge&logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-ACID_&_Time_Travel-00ADD8?style=for-the-badge)
![PySpark](https://img.shields.io/badge/PySpark-ETL-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white)
![Spark SQL](https://img.shields.io/badge/Spark_SQL-Data_Modeling-336791?style=for-the-badge)

## 1. Business Problem & Project Overview

In e-commerce operations, delayed deliveries directly erode customer satisfaction, driving negative reviews and lowering repeat purchase rates. This project implements an end-to-end **Medallion Lakehouse Architecture (Bronze -> Silver -> Gold)** in Databricks using the **Brazilian E-Commerce Public Dataset by Olist** (~100,000 real orders across 9 relational tables).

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
```

---

## 3. Data Challenges & Engineering Solutions

During initial data profiling, several critical data quality and modeling traps were identified and resolved:

| Issue Discovered in Profiling | Business / Technical Risk | Solution Implemented |
| :--- | :--- | :--- |
| **Transactional vs. Unique Customer ID** | `customer_id` is regenerated per order; grouping by it breaks retention metrics. | Preserved `customer_id` in `silver_orders` / `silver_customers` for referential integrity, then deduplicated by `customer_unique_id` in `gold_dim_customers` using `ROW_NUMBER()` ordered by the latest purchase date. |
| **Fan-Out Trap (Multi-Granularity)** | Joining `orders`, `order_items`, and `order_payments` directly inflates revenue due to 1:N relationships. | Designed two separate fact tables (`gold_fact_orders` at order grain and `gold_fact_order_items` at line-item grain) with pre-aggregated CTEs and automated revenue reconciliation checks. |
| **Geolocation Duplicates** | `olist_geolocation_dataset` contains multiple lat/lng coordinates per zip code prefix. | Aggregated coordinates (`AVG(lat)`, `AVG(lng)`) by 5-digit zero-padded `zip_code` in `silver_geolocation` before joining to dimensions. |
| **Broken CSV Records in Reviews** | Customer comments contain newline characters and quotes that split rows during ingestion. | Configured Spark CSV reader with `.option("multiLine", "true")` and `.option("escape", '"')`, followed by `ROW_NUMBER()` deduplication on `review_id`. |
| **Corrupted Delivery Timestamps** | Several records had delivery dates earlier than purchase dates or missing delivery dates for `delivered` status. | Isolated anomalous records into `silver_orders_quarantine` with a `_quarantine_reason` audit column rather than silently dropping data. |

---

## 4. Repository Structure

```text
├── notebooks/
│   ├── 01_bronze_ingestion.ipynb         # PySpark automated CSV-to-Delta ingestion with audit metadata
│   ├── 02_silver_transformations.ipynb   # Data profiling, cleaning, deduplication, and quarantine logic
│   ├── 03_gold_star_schema.ipynb         # Dimensional modeling (Star Schema), Liquid Clustering & reconciliation
│   └── 04_delta_lake_features.ipynb      # CDC MERGE INTO simulation, DESCRIBE HISTORY, Time Travel & OPTIMIZE
├── assets/
│   ├── dashboard_overview.png            # Screenshot of Databricks AI/BI Dashboard
│   └── delta_history.png                 # Screenshot of Delta transaction log & Time Travel query
└── README.md
```

---

## 5. Key Business Insights (Dashboard Highlights)

1. **Delivery Delays vs. Customer Satisfaction:** Orders delivered on time or early maintain an average review score of **~4.2–4.3 / 5.0**. Once a delay exceeds 5 days past the estimated date, the average rating drops sharply below **2.0 / 5.0**.
2. **Revenue Seasonality:** Monthly GMV shows steady growth throughout 2017–2018 with a major peak in **November 2017** (Black Friday effect), driven by higher order volume rather than average order value (AOV) expansion.
3. **Freight Cost Share:** Heavy/bulky categories exhibit significantly higher freight-to-total-value ratios (>20%), compressing unit economics compared to high-value, lightweight electronics and health/beauty items.
4. **Customer Retention:** Cohort analysis reveals low repeat-purchase rates (typical for single-transaction marketplace models), highlighting a clear opportunity for post-purchase CRM retention campaigns within the first 30 days.

---

## 6. Dashboard & Delta Lake Proofs

### Databricks AI/BI Dashboard
![Databricks Dashboard](assets/dashboard_overview.png)

### Delta Lake Audit & Time Travel (`DESCRIBE HISTORY`)
![Delta History](assetss/delta_history.png)

---

## 7. How to Reproduce

1. Download the [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) from Kaggle.
2. Upload the 9 CSV files into a Databricks Unity Catalog Volume (e.g., `/Volumes/workspace/default/raw_olist/`) or DBFS.
3. Import the notebooks from `/notebooks` into your Databricks workspace.
4. Update the `raw_path` variable in `01_bronze_ingestion` if necessary, and run notebooks `01` through `04` sequentially.
