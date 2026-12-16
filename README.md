# 🩻 MedRayAnalytics: Big Data Analytics for Medical X-Ray Imaging

[![Python 3.10+](https://img.shields.io/badge/Python-3.10%2B-blue.svg)](https://www.python.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5-orange.svg)](https://spark.apache.org/)
[![MongoDB](https://img.shields.io/badge/MongoDB-7.0-green.svg)](https://www.mongodb.com/)
[![Hadoop HDFS](https://img.shields.io/badge/Hadoop-HDFS%203.2-yellow.svg)](https://hadoop.apache.org/)
[![Streamlit](https://img.shields.io/badge/Streamlit-1.28-red.svg)](https://streamlit.io/)

A complete Big Data Engineering and Analytics system developed for the **NIH ChestX-ray14** dataset. Designed for third-year Computer Science and Engineering (Data Science) academic demonstration, this system combines **NoSQL document storage (MongoDB)**, **distributed file storage (Hadoop HDFS)**, **in-memory distributed processing (Apache Spark & Spark SQL)**, and **interactive visualization (Streamlit)** with an event-driven **real-time diagnostic triage streaming extension (Apache Kafka + Spark Structured Streaming)**.

---

## 📌 Table of Contents
1. [Project Objectives](#-1-project-objectives)
2. [Technology Stack & Justification](#-2-technology-stack--justification)
3. [System Architecture](#-3-system-architecture)
4. [Data Flow Pipeline](#-4-data-flow-pipeline)
5. [Storage Design (MongoDB + HDFS)](#-5-storage-design-mongodb--hdfs)
6. [Analytical Queries & Diagnostic Triage](#-6-analytical-queries--diagnostic-triage)
7. [Changed Requirement: Real-Time Emergency Triage](#-7-changed-requirement-real-time-emergency-triage)
8. [Quick Start & Installation](#-8-quick-start--installation)
9. [Project Directory Structure](#-9-project-directory-structure)
10. [Academic Documentation & Viva Guide](#-10-academic-documentation--viva-guide)

---

## 🎯 1. Project Objectives

1. **Disease Prevalence & Frequency:** Quantify incidence rates across all 14 NIH thoracic pathologies.
2. **Multi-Morbidity & Co-occurrence:** Detect dual and triple co-occurring diseases using distributed self-joins and co-occurrence heatmaps.
3. **Demographic Stratification:** Analyze disease manifestations across age groups (Pediatric, Adult, Senior, Geriatric) and genders.
4. **Scan View Position Disparity:** Contrast outpatient **Posteroanterior (PA)** views against emergency bedside **Anteroposterior (AP)** views.
5. **Photometric Radiograph Quality:** Extract physical pixel intensity (mean brightness and contrast standard deviation) to monitor scan quality.
6. **Diagnostic Triage Support:** Prioritize critical findings (e.g., *Pneumothorax*, *Pulmonary Edema*) for rapid emergency review.

---

## 🛠️ 2. Technology Stack & Justification

| Technology | Purpose in MedRayAnalytics | Academic & Engineering Justification |
|---|---|---|
| **Python 3.10+** | Core Programming | Standard language for data engineering, scientific computing, and Big Data bindings. |
| **Pandas & NumPy** | Data Cleaning & Preprocessing | High-performance vectorised operations for missing-value handling, outlier truncation, and cohort bucketing. |
| **OpenCV & Pillow** | Radiograph Image Processing | Extraction of physical image dimensions and 8-bit grayscale pixel brightness without loading excessive memory buffers. |
| **MongoDB 7.0** | NoSQL Clinical Document Store | Semi-structured JSON/BSON storage for clinical metadata; multikey indexes on array fields; aggregation pipelines. |
| **Hadoop HDFS** | Distributed Block Storage | Scalable, fault-tolerant storage for 42 GB of raw radiograph images and columnar Parquet metadata. |
| **Apache Spark 3.5** | Distributed Big Data Engine | In-memory distributed computing; handles multi-label exploding and relational pairwise co-occurrence matrices. |
| **Spark SQL** | Declarative Distributed Queries | Enables high-level ANSI SQL queries over distributed temporary views with Catalyst optimizer acceleration. |
| **Matplotlib & Seaborn** | Statistical Visualisation | Generation of publication-grade epidemiological charts, age distributions, and correlation heatmaps. |
| **Streamlit** | Clinical Decision Console | Lightweight web dashboard enabling clinicians to dynamically filter and inspect clinical cohorts in real time. |
| **Kafka & Spark Streaming** | Real-Time Triage (Changed Req) | Demonstrates modern event-driven emergency triage by processing incoming scan events with low latency. |

---

## 🏛️ 3. System Architecture

```mermaid
flowchart TD
    subgraph INGESTION ["1. Dataset Layer"]
        A["NIH ChestX-ray14 Archive\n112,120 Scans (42 GB)\nData_Entry_2017.csv"]
    end

    subgraph PREPROCESS ["2. Preprocessing & Feature Extraction"]
        B["Python / Pandas / NumPy\nDemographic Validation & Imputation"]
        C["Pillow / OpenCV\nDimension & Brightness Extraction"]
        A --> B
        A --> C
        B & C --> D["Cleaned Clinical Metadata\n(CSV + Columnar Parquet)"]
    end

    subgraph STORAGE ["3. Storage Layer"]
        E[("MongoDB 7.0\nCollection: xray_records\nMultikey & Compound Indexes")]
        F[("Hadoop HDFS (Distributed)\n/medray/raw_images/\n/medray/processed_metadata/")]
        D -->|Document Ingestion| E
        D -->|Parquet Staging| F
    end

    subgraph PROCESSING ["4. Processing & Analytics Layer"]
        G["PySpark DataFrame Transformations\n(explode, groupBy, self-join)"]
        H["Spark SQL Engine\nViews: xray_records & xray_findings"]
        I["MongoDB Aggregation Pipelines\n($match, $unwind, $group, $sort)"]
        F -->|Read Parquet| G
        G --> H
        E --> I
    end

    subgraph OUTPUT ["5. Visualisation & Clinical Console"]
        J["Matplotlib / Seaborn Charts\n(7 Analytical Visual Figures)"]
        K["Streamlit Interactive Dashboard\nDynamic Demographic Cohort Filtering"]
        H & I --> J
        H & I --> K
    end
```

---

## 🔄 4. Data Flow Pipeline

```mermaid
sequenceDiagram
    autonumber
    actor Clinician as Student / Clinician
    participant Prep as Preprocessing (Pandas/OpenCV)
    participant Mongo as MongoDB (xray_records)
    participant HDFS as Hadoop HDFS (/medray)
    participant Spark as Apache Spark / PySpark
    participant App as Streamlit Dashboard

    Clinician->>Prep: Ingest raw metadata & images
    Note over Prep: Validate age, format gender/view,<br/>extract mean brightness & std dev
    Prep->>Mongo: Ingest documents & build multikey indexes
    Prep->>HDFS: Upload raw PNG images & Parquet files
    Spark->>HDFS: Read distributed Parquet metadata
    Note over Spark: Explode multi-label findings<br/>Register temp views: xray_records & xray_findings
    Spark->>Spark: Execute Spark SQL queries (CTE, window functions, self-joins)
    Mongo->>Mongo: Execute Aggregations (Queries 1 to 5)
    App->>Mongo: Retrieve indexed clinical records
    App->>Spark: Display aggregated epidemiological metrics
    App-->>Clinician: Interactive charts, heatmaps, and triage alerts
```

---

## 💾 5. Storage Design (MongoDB + HDFS)

### Why Both MongoDB and HDFS?
A central concept in Big Data Engineering is **polyglot persistence**:
1. **MongoDB (NoSQL Document Store):**
   - Clinical metadata is semi-structured. Each radiograph can have between 0 and 5 findings. Relational schemas require junction tables and slow joins.
   - Stored in collection `xray_records` with **Multikey Indexes** on `findings` and **Compound Indexes** on `(age, gender, view_position)`.
2. **Hadoop HDFS (Distributed File Storage):**
   - Medical scans contain 42 GB of binary image blobs. Storing binary files in MongoDB via GridFS causes RAM cache thrashing.
   - HDFS breaks binary images into 128 MB blocks with replication across nodes, while Parquet files allow Spark to execute projection pruning (reading only needed columns).

### MongoDB Document Schema:
```json
{
  "image_id": "00000001_000.png",
  "patient_id": "00001",
  "age": 58,
  "gender": "M",
  "view_position": "AP",
  "finding_labels": "Atelectasis|Effusion",
  "findings": ["Atelectasis", "Effusion"],
  "num_findings": 2,
  "has_finding": true,
  "follow_up_num": 0,
  "age_group": "Senior (56-70)",
  "pixel_spacing_x": 0.143,
  "pixel_spacing_y": 0.143,
  "image_quality": {
    "img_width": 1024,
    "img_height": 1024,
    "mean_brightness": 124.5,
    "std_brightness": 46.2
  }
}
```

---

## ⚡ 6. Analytical Queries & Diagnostic Triage

### Highlight: Query 4 (Modified Elderly AP Query)
- **Objective:** Filter patients aged $\ge 60$ undergoing bedside **Anteroposterior (AP)** imaging.
- **Architectural Optimization:**
  ```python
  # Optimized Pipeline: $match is executed BEFORE $unwind
  [
      {"$match": {"age": {"$gte": 60}, "view_position": "AP"}},  # Early Filter
      {"$unwind": "$findings"},                                  # Deconstruct Array
      {"$match": {"findings": {"$ne": "No Finding"}}},
      {"$group": {"_id": "$findings", "count": {"$sum": 1}}},
      {"$sort": {"count": -1}}
  ]
  ```
- **Why this matters in Big Data:**
  1. **Predicate Pushdown & Memory Reduction:** Filtering first prevents unnecessary document expansion in memory. If you unwind first, every finding creates a copy of the document, increasing memory usage by 200–300%.
  2. **Index Acceleration:** MongoDB utilizes the compound index `(age, view_position)` to quickly prune records before processing.

---

## 🚨 7. Changed Requirement: Real-Time Emergency Triage

Hospitals frequently require **immediate emergency triage** rather than waiting for overnight batch processing. If a patient arrives with a tension **Pneumothorax** or **Acute Pulmonary Edema**, every minute counts.

```mermaid
flowchart LR
    A["Hospital Emergency Scanners\n(Incoming Radiographs)"] -->|Event Stream| B["Apache Kafka\nTopic: incoming_scans"]
    B -->|Consumer Stream| C["Spark Structured Streaming\nRule-Based Triage Engine"]
    C -->|Priority Alerts| D[("MongoDB\nurgent_triage Collection")]
    D -->|Real-Time Notification| E["Emergency Room Triage Console\n(Red/Amber/Green Alerts)"]
```

### Deterministic Triage Logic:
- 🔴 **HIGH Priority:** Tension Pneumothorax, Acute Pulmonary Edema, Consolidation, or Geriatric Patient ($\ge 80$) with active disease.
- 🟡 **MEDIUM Priority:** Pleural Effusion, Cardiomegaly, Infiltration.
- 🟢 **LOW / ROUTINE:** Single mild condition or clear radiograph.

---

## 🚀 8. Quick Start & Installation

### Prerequisites
- Python 3.10+
- Docker Desktop (Optional: for running real MongoDB & Hadoop containers)

### Step 1: Install Dependencies
```powershell
cd c:\Users\anupb\Documents\Project\BDA\medray-analytics
pip install -r requirements.txt
```

### Step 2: (Optional) Launch Infrastructure Containers
```powershell
docker-compose up -d mongodb namenode datanode
```
*(Note: If Docker is not running, the system automatically falls back to local simulation so the entire project runs cleanly on any Windows machine.)*

### Step 3: Run the Complete Demo Pipeline
```powershell
python main.py
```
This executes all 7 pipeline steps sequentially:
1. Sample data generation (1,000 synthetic records mimicking NIH ChestX-ray14)
2. Data cleaning & physical image brightness extraction
3. MongoDB ingestion, indexing, and execution of Queries 1 to 5
4. Hadoop HDFS staging & block listing
5. Apache Spark & Spark SQL analytical execution
6. Analytical chart generation into `outputs/charts/`
7. Real-time emergency triage demonstration

### Step 4: Launch the Interactive Streamlit Dashboard
```powershell
streamlit run dashboard/app.py
```

### Step 5: Run Unit Tests
```powershell
python tests/run_tests.py
```

---

## 📂 9. Project Directory Structure

```
medray-analytics/
├── config.py                   # Centralized paths, service credentials & schema constants
├── requirements.txt            # Pinned dependencies
├── docker-compose.yml          # MongoDB 7, Hadoop NameNode/DataNode, Kafka & Zookeeper
├── .env.example                # Environment variable configuration template
├── README.md                   # Complete project reference guide
├── main.py                     # Master pipeline orchestrator CLI
│
├── data/
│   ├── raw/                    # Destination for NIH Data_Entry_2017.csv
│   ├── processed/              # Cleaned CSV & compressed Parquet metadata
│   ├── sample/                 # 1,000 synthetic demo records & sample images
│   └── generate_sample_data.py # Generator for realistic NIH-compliant demo dataset
│
├── preprocessing/
│   ├── data_cleaning.py        # Missing values, age validation, multi-label parsing
│   └── image_features.py       # Pillow/OpenCV image dimension & brightness extraction
│
├── mongodb/
│   ├── connection.py           # Connection management & server ping
│   ├── insert_data.py          # Document formatting, batch insertion & indexing
│   └── queries.py              # Aggregation pipelines (Queries 1 to 5)
│
├── hdfs/
│   └── hdfs_operations.py      # WebHDFS REST API client with local simulation fallback
│
├── spark/
│   ├── spark_session.py        # PySpark session factory & memory tuning
│   ├── processing.py           # DataFrame transforms (explode, co-occurrence self-joins)
│   └── analytics.py            # Spark SQL analytical queries & CSV exports
│
├── sql/
│   └── analytical_queries.sql  # Documented ANSI Spark SQL queries
│
├── streaming/
│   └── triage_stream.py        # Changed Requirement: Kafka & rule-based triage stream
│
├── visualizations/
│   └── charts.py               # Matplotlib & Seaborn analytical figures
│
├── dashboard/
│   └── app.py                  # 7-page interactive Streamlit dashboard
│
├── outputs/
│   ├── charts/                 # Generated PNG figures
│   └── spark_results/          # Spark SQL query output CSV files
│
├── reports/
│   ├── THEORY_DOCUMENTATION.md # Academic theory, 5 Vs, NoSQL, Hadoop & Spark architecture
│   ├── PRACTICAL_DOCUMENTATION.md # Step-by-step practical execution log & query results
│   └── VIVA_PREPARATION.md     # 50+ Viva oral questions with answers & elevator pitch
│
├── architecture/
│   ├── diagrams.py             # Matplotlib architecture diagram generator
│   └── ARCHITECTURE.md         # In-depth architectural specifications
│
└── tests/
    ├── test_preprocessing.py   # Unit tests for data cleaning & validation
    ├── test_mongodb.py         # Unit tests for MongoDB ingestion & queries
    ├── test_spark.py           # Unit tests for Spark transformations & Spark SQL
    └── run_tests.py            # Automated test suite runner
```

---

## 📚 10. Academic Documentation & Viva Guide

- **[THEORY_DOCUMENTATION.md](file:///c:/Users/anupb/Documents/Project/BDA/medray-analytics/reports/THEORY_DOCUMENTATION.md):** Deep-dive into Big Data 5 Vs, NoSQL vs Relational, Hadoop HDFS architecture, Spark Catalyst Optimizer, and CAP theorem.
- **[PRACTICAL_DOCUMENTATION.md](file:///c:/Users/anupb/Documents/Project/BDA/medray-analytics/reports/PRACTICAL_DOCUMENTATION.md):** Detailed step-by-step execution logs, query outputs, and mathematical interpretations.
- **[VIVA_PREPARATION.md](file:///c:/Users/anupb/Documents/Project/BDA/medray-analytics/reports/VIVA_PREPARATION.md):** 50+ oral exam viva questions, project defense strategy, and one-minute elevator pitch.

---
*Developed for academic evaluation in Big Data Analytics (CSE - Data Science).*
