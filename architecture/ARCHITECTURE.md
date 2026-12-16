# MedRayAnalytics: System Architecture & Technical Specifications

## 1. System Overview

**MedRayAnalytics** is a hybrid Big Data analytics and clinical decision-support system designed to process, store, query, and visualize large-scale chest radiography collections based on the **NIH ChestX-ray14** dataset.

```
NIH ChestX-ray14 (112k Scans, 42GB)
               │
               ▼
   [Python / Pandas / Pillow]  ──> Data Cleaning, Age Validation, Brightness Extraction
               │
       ┌───────┴───────┐
       ▼               ▼
   [MongoDB]       [Hadoop HDFS]
 (NoSQL Store)    (Block Storage)
       │               │
       ▼               ▼
[Mongo Queries]   [PySpark / Spark SQL]
  Aggregation        Distributed Transforms
       │               │
       └───────┬───────┘
               ▼
     [Matplotlib / Seaborn]  ──> Analytical Visualizations
               │
               ▼
     [Streamlit Dashboard]   ──> Interactive Clinical Console
```

---

## 2. Component Responsibilities

| Component | Technology | Primary Responsibility |
|---|---|---|
| **Data Ingestion** | Python, Pandas | Ingestion of raw NIH `Data_Entry_2017.csv` metadata and radiological images. |
| **Data Preprocessing** | Pandas, NumPy, Pillow | Demographics validation, multi-label parsing, physical dimension & brightness extraction. |
| **NoSQL Database** | MongoDB 7.0 | Document storage of patient records, multikey indexing on `findings`, and fast aggregation pipelines. |
| **Distributed Storage** | Hadoop HDFS | Distributed fault-tolerant storage for raw images and compressed Parquet files. |
| **Big Data Engine** | Apache Spark 3.5 | Distributed DataFrame transformations, multi-label `explode()`, and Spark SQL analytical queries. |
| **Visualisation** | Matplotlib, Seaborn | Generation of publication-quality epidemiology and quality distribution charts. |
| **Interactive Dashboard** | Streamlit | Web-based analytical dashboard with dynamic demographic filtering. |
| **Real-Time Triage** | Kafka / Spark Streaming | Changed requirement demonstration: emergency room prioritisation stream. |

---

## 3. Storage Architecture: Why MongoDB AND HDFS?

A critical design principle in Big Data engineering is selecting the appropriate storage engine for each workload:

1. **Why MongoDB?**
   - Clinical metadata is semi-structured: each patient may have 0, 1, or 5 findings. Relational schemas require complex bridge tables (`Patient_Pathologies`).
   - MongoDB documents natively store array fields (`findings: ["Atelectasis", "Effusion"]`) and support **Multikey Indexes** allowing instantaneous lookups.
   - Ideal for interactive filtering, point lookups by patient ID, and real-time triage alerts.

2. **Why Hadoop HDFS?**
   - Binary radiographic images total ~42 GB. Storing multi-gigabyte binary files in MongoDB via GridFS causes heavy RAM cache eviction and sluggish performance.
   - HDFS breaks large binary files into 128 MB blocks distributed across DataNodes with automated replication (fault tolerance).
   - Parquet metadata files in HDFS use columnar compression (Snappy) which allows Apache Spark to read only requested columns (projection pruning).

---

## 4. Spark SQL Analytics Pipeline

PySpark loads the Parquet metadata stored in HDFS and registers two temporary views:
1. `xray_records`: Unmodified root scans (1 row per radiograph).
2. `xray_findings`: Exploded relational view (1 row per pathology condition).

This enables SQL queries combining standard relational joins, window functions, and aggregation over multi-label medical records.
