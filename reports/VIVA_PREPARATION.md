# MedRayAnalytics: Comprehensive Viva & Oral Examination Guide

> **Target Audience:** Third-Year Computer Science & Engineering (Data Science) Students  
> **Prepared for:** Final Project Evaluation, Lab Viva Voce, and Technical Defense

---

## 🎤 1. The One-Minute Project Elevator Pitch

> *"Good morning, respected examiners. My project is **MedRayAnalytics: Big Data Analytics for Medical X-Ray Imaging, Diagnostic Triage, and Clinical Metadata** based on the **NIH ChestX-ray14** dataset.*  
> *Diagnostic imaging generates massive volumes of semi-structured clinical metadata and multi-gigabyte binary radiographs that overwhelm traditional relational databases. In this project, I engineered an end-to-end Big Data system using **MongoDB** for flexible document storage with multikey indexing, **Hadoop HDFS** for distributed block storage of image collections and columnar Parquet metadata, and **Apache Spark with Spark SQL** for distributed in-memory transformations and multi-morbidity detection.*  
> *Additionally, to address the critical requirement of emergency care, I demonstrated an event-driven streaming adaptation using **Kafka and Spark Streaming concepts** to prioritize acute life-threatening conditions like Pneumothorax and Edema. The results are served through an interactive **Streamlit dashboard** for clinical decision support."*

---

## 📋 2. Top 50 Viva Questions & Model Answers

### Category A: System Architecture & Design (Questions 1–10)

#### Q1: What is the main problem that MedRayAnalytics solves?
**Answer:** It addresses the Big Data challenges in clinical radiology archives: handling high-volume (42 GB, 112k scans), semi-structured multi-label pathology metadata, and providing low-latency diagnostic triage prioritization to separate acute emergency cases from routine outpatient scans.

#### Q2: Walk me through the high-level architecture of your project.
**Answer:** The architecture follows a 5-layer pipeline:
1. **Dataset Layer:** NIH ChestX-ray14 raw metadata and radiographs.
2. **Preprocessing Layer:** Python, Pandas, and Pillow for cleaning, age outlier correction, and image brightness extraction.
3. **Storage Layer:** Dual storage using MongoDB (NoSQL clinical documents) and Hadoop HDFS (distributed block storage for images and Parquet).
4. **Processing Layer:** Apache Spark and Spark SQL for distributed relational queries and co-occurrence matrix generation.
5. **Visualization Layer:** Matplotlib/Seaborn statistical plots and an interactive Streamlit clinical console.

#### Q3: Why did you use dual storage (MongoDB and HDFS) instead of storing everything in one database?
**Answer:** This implements **polyglot persistence**. Storing 42 GB of binary image files in MongoDB causes heavy RAM cache eviction and degrades query latency due to BSON size limits. Therefore, HDFS handles distributed raw image files and Parquet files, while MongoDB stores structured, indexed clinical metadata for fast point queries and filtering.

#### Q4: What is the difference between Demo Mode and Full Dataset Mode?
**Answer:** Demo mode processes a representative 1,000-record synthetic sample mirroring the NIH schema, ensuring full end-to-end functionality on a student laptop. Full Dataset Mode streams the entire 112,120-record dataset in batches without loading all images into RAM at once.

#### Q5: Is MedRayAnalytics an AI diagnosis tool?
**Answer:** No. It is an educational **Big Data analytics and clinical decision-support system**. It identifies epidemiological patterns, multi-morbidity frequencies, and triage priorities, but does not perform autonomous medical diagnosis.

#### Q6: What are the 14 thoracic pathologies in the dataset?
**Answer:** Atelectasis, Cardiomegaly, Consolidation, Edema, Effusion, Emphysema, Fibrosis, Hernia, Infiltration, Mass, Nodule, Pleural Thickening, Pneumonia, and Pneumothorax.

#### Q7: What are AP and PA view positions, and why do they matter?
**Answer:** PA (Posteroanterior) is the standard view taken while a patient stands upright facing the detector. AP (Anteroposterior) is a portable bedside scan taken from the front, typically reserved for bedridden, ICU, or emergency patients. Clinically, AP scans exhibit significantly higher abnormality rates.

#### Q8: What is Parquet format and why is it preferred over CSV in Big Data?
**Answer:** Apache Parquet is an open-source, columnar storage format. Unlike row-based CSV, Parquet organizes data by columns, enables dictionary encoding and Snappy compression, and allows query engines like Spark to perform **projection pruning** (reading only the required columns) and **predicate pushdown** (skipping non-matching row groups).

#### Q9: What happens if Docker is not available on the demonstration machine?
**Answer:** The application includes automated fallback logic: HDFS operations gracefully simulate block storage in a local directory structure (`data/hdfs_simulation/`), and MongoDB operations alert the user while Spark and Streamlit proceed using the generated Parquet and CSV files.

#### Q10: How does your project avoid unnecessary enterprise complexity?
**Answer:** By using lightweight, containerized services (single-node Hadoop and MongoDB via Docker Compose), standard Python libraries, and clean modular code rather than multi-cluster Kubernetes or cloud vendor-locked APIs.

---

### Category B: MongoDB & NoSQL (Questions 11–20)

#### Q11: Why is MongoDB considered a Document database?
**Answer:** MongoDB stores data as self-describing BSON (Binary JSON) documents. Each document contains key-value pairs where values can include arrays, nested sub-documents, and primitive data types.

#### Q12: What is a Multikey Index in MongoDB?
**Answer:** When an index is created on an array field (such as `findings: ["Atelectasis", "Effusion"]`), MongoDB creates index entries for every individual value in that array. This allows fast searches for scans containing a specific disease.

#### Q13: What indexes did you create on your `xray_records` collection?
**Answer:** 
1. Unique single-field index on `image_id`.
2. Multikey index on `findings`.
3. Single-field indexes on `patient_id`, `age`, `gender`, and `view_position`.
4. Compound index on `(age, gender, view_position)`.
5. Compound index on `(age, view_position)` to accelerate Query 4.

#### Q14: Explain the MongoDB aggregation pipeline.
**Answer:** It is a framework where documents enter a multi-stage pipeline that transforms them into aggregated results. Standard stages include `$match` (filter), `$unwind` (flatten arrays), `$group` (aggregate), `$project` (select fields), and `$sort` (order).

#### Q15: Explain Query 4: What is the Modified Elderly AP Query?
**Answer:** It filters patients aged $\ge 60$ who underwent AP-view imaging, unwinds their findings array, and computes disease frequencies.

#### Q16: In Query 4, why is `$match` placed BEFORE `$unwind`?
**Answer:** For **early filtering (predicate pushdown)**. Unwinding a 1,000-document collection expands it into ~1,400+ documents in memory. By matching `{age: {$gte: 60}, view_position: "AP"}` first, we discard 82% of irrelevant documents *before* unwinding, saving memory and allowing MongoDB to use the compound index on `(age, view_position)`.

#### Q17: What is the `$unwind` stage doing in Query 1?
**Answer:** Since each document has an array of findings (e.g. `["Atelectasis", "Effusion"]`), `$unwind` duplicates the document for each element in the array, producing one document for Atelectasis and one for Effusion, allowing subsequent grouping by individual pathology.

#### Q18: What is BSON and how does it differ from JSON?
**Answer:** BSON is Binary JSON. It extends JSON by supporting additional data types (such as `Date`, `ObjectId`, and `Binary`) and encodes data in a binary format that allows faster parsing and traversal.

#### Q19: What is the maximum document size in MongoDB?
**Answer:** 16 megabytes. This is one of the key architectural reasons why 42 GB of raw medical images are stored in HDFS rather than embedded as binary blobs in MongoDB documents.

#### Q20: What is the `urgent_triage` collection used for?
**Answer:** It stores real-time priority alerts generated by the streaming triage engine, tagged with priority levels (HIGH, MEDIUM, LOW) and triage reasons.

---

### Category C: Hadoop & HDFS (Questions 21–28)

#### Q21: What is HDFS and why was it created?
**Answer:** Hadoop Distributed File System is a distributed, scalable file system designed to run on commodity hardware, providing high-throughput sequential access to very large datasets with built-in fault tolerance.

#### Q22: Explain the roles of the NameNode and DataNode.
**Answer:** The **NameNode** is the master that manages the file system namespace, directory hierarchy, and maps file blocks to DataNodes. **DataNodes** are workers that physically store blocks of data on disk and handle read/write requests from clients.

#### Q23: What is a block in HDFS, and what is the default block size?
**Answer:** Files in HDFS are broken into fixed-size chunks called blocks. The standard default block size in Hadoop 3 is **128 MB** (or 256 MB in some configurations), designed to minimize NameNode metadata overhead and amortize disk seek times.

#### Q24: What is the replication factor in HDFS?
**Answer:** It is the number of times each block is duplicated across different DataNodes for fault tolerance. In production clusters, the default is 3. In our single-node local Docker development environment, it is set to 1.

#### Q25: How does HDFS achieve fault tolerance?
**Answer:** Through block replication across separate physical racks (Rack Awareness). If a DataNode crashes or a hard drive fails, the NameNode detects the missing heartbeats and automatically commands other DataNodes to replicate the lost blocks elsewhere.

#### Q26: What is WebHDFS?
**Answer:** A REST API over HTTP that allows external applications (like our Python client on Windows) to create directories, upload files, read blocks, and list statuses in HDFS without requiring native Hadoop CLI binaries.

#### Q27: What HDFS directories did you create for MedRayAnalytics?
**Answer:**
- `/medray/raw_images/`
- `/medray/processed_metadata/`
- `/medray/analytics_output/`

#### Q28: How does WebHDFS handle two-step file uploads?
**Answer:** When a client issues a `PUT` with `op=CREATE` to the NameNode, the NameNode returns a **307 Temporary Redirect** with the URL of the specific DataNode chosen to receive the data. The client then issues a second `PUT` uploading the actual binary data directly to that DataNode.

---

### Category D: Apache Spark & PySpark (Questions 29–38)

#### Q29: What is Apache Spark and how does it differ from Hadoop MapReduce?
**Answer:** Spark is an open-source distributed general-purpose cluster computing framework. Unlike MapReduce—which writes intermediate results to disk after every map and reduce phase—Spark keeps working datasets in RAM, resulting in up to **100x faster execution** for iterative queries.

#### Q30: What is an RDD in Spark?
**Answer:** Resilient Distributed Dataset. It is the fundamental data abstraction in Spark: an immutable, partitioned, fault-tolerant collection of records that can be operated on in parallel.

#### Q31: What is lazy evaluation in Spark?
**Answer:** Spark distinguishes between **transformations** (like `map()`, `filter()`, `select()`) and **actions** (like `count()`, `collect()`, `show()`). Spark does not execute transformations immediately; instead, it builds an execution lineage graph (DAG) and executes the entire optimized pipeline only when an action is called.

#### Q32: What is the Catalyst Optimizer?
**Answer:** The optimization engine powering Spark SQL. It translates SQL queries and DataFrame operations into an optimized physical execution plan using rule-based optimizations (predicate pushdown, projection pruning) and cost-based optimizations.

#### Q33: How did you handle multi-label findings in PySpark?
**Answer:** I used the `F.explode()` function on an array produced by splitting the pipe-delimited `finding_labels` column. This transforms a single row with multiple findings into multiple rows, each having one finding, enabling standard relational `groupBy()` and counting.

#### Q34: How did you compute the disease co-occurrence matrix in Spark?
**Answer:** By performing a **distributed self-join** on `image_id` over the exploded findings view with the condition `disease_A < disease_B`. Grouping by `(disease_A, disease_B)` and counting occurrences gives the pairwise co-occurrence frequencies without reverse duplicates.

#### Q35: What temporary views did you register in Spark SQL?
**Answer:**
1. `xray_records`: Unmodified root scans (1 row per radiograph).
2. `xray_findings`: Exploded relational view (1 row per diagnosed pathology).

#### Q36: What is projection pruning?
**Answer:** An optimization where the query engine reads only the specific columns required by the query from the underlying Parquet file, skipping all other columns entirely.

#### Q37: What is predicate pushdown in Spark?
**Answer:** Pushing filtering conditions (like `WHERE age >= 60`) down to the file reader layer (e.g., Parquet metadata), allowing Spark to skip reading entire row groups of non-matching records from disk.

#### Q38: Why is PySpark suitable for Big Data?
**Answer:** It provides a Python API to Spark's distributed JVM engine. Python code defines the logic, but the actual computation is distributed across cluster worker nodes in optimized Scala/JVM bytecode.

---

### Category E: Preprocessing & Image Quality (Questions 39–45)

#### Q39: What data cleaning steps did you apply to the raw dataset?
**Answer:**
1. Renamed column headers to clean snake_case.
2. Dropped rows missing critical identifiers or labels.
3. Identified and replaced invalid patient ages ($<0$ or $>110$) with the median age.
4. Standardized gender to 'M' or 'F' and view position to 'PA' or 'AP'.
5. Parsed multi-label pathology strings into arrays and added boolean helper columns.

#### Q40: What image quality statistics were extracted from radiographs?
**Answer:** Physical image width and height, mean pixel brightness (0–255 grayscale scale), and pixel standard deviation (contrast).

#### Q41: Why is radiograph brightness relevant to diagnostic analytics?
**Answer:** Sub-optimal pixel brightness indicates underexposed or overexposed X-rays. Overexposed scans appear too dark, potentially obscuring early nodules or pulmonary infiltrates, while underexposed scans appear washed out.

#### Q42: What libraries were used for image processing?
**Answer:** Pillow (PIL) and OpenCV.

#### Q43: How did you handle the 42 GB dataset size during preprocessing?
**Answer:** By designing batch-oriented processing (`batch_extract_features`) with configurable batch sizes (50 images) and streaming row-level operations, avoiding loading all images into RAM simultaneously.

#### Q44: What is the clinical significance of finding labels containing "No Finding"?
**Answer:** "No Finding" indicates a normal radiograph where no thoracic disease was detected. In our analysis, normal scans are tracked for abnormality rate calculations but excluded during pathology-specific frequency aggregations.

#### Q45: How were patient age groups defined?
**Answer:**
- Pediatric: 0–18 years
- Young Adult: 19–35 years
- Middle Aged: 36–55 years
- Senior: 56–70 years
- Elderly: 71+ years

---

### Category F: Changed Requirement & Real-Time Triage (Questions 46–50)

#### Q46: What was the Changed Requirement in this project?
**Answer:** Adapting the original batch-processing historical analytics architecture to support **real-time emergency triage** for incoming hospital radiograph scans.

#### Q47: Why is batch processing insufficient for emergency hospital triage?
**Answer:** Batch processing runs on scheduled intervals (e.g. nightly), introducing hours of latency. Acute life-threatening conditions like tension Pneumothorax or acute Pulmonary Edema require radiologist alerts within minutes.

#### Q48: What role does Apache Kafka play in the streaming architecture?
**Answer:** Kafka acts as a distributed, high-throughput message broker. It ingests incoming radiograph metadata events from multiple hospital scanners and queues them in a partitioned topic (`incoming_xray_scans`), decoupling scanners from downstream processing.

#### Q49: Explain the rule-based triage prioritization logic you implemented.
**Answer:**
- **HIGH Priority (Red Alert):** Scans exhibiting Pneumothorax, Edema, Consolidation, or patients aged $\ge 80$ with active disease.
- **MEDIUM Priority (Yellow Alert):** Scans with Effusion, Cardiomegaly, or Infiltration.
- **LOW / Routine (Green):** Single mild conditions or normal ("No Finding") radiographs.

#### Q50: How are streaming triage alerts stored and presented?
**Answer:** Alerts are saved in MongoDB's `urgent_triage` collection with timestamps, priority levels, and action reasons, and displayed in real time on the Streamlit emergency triage dashboard.

---

## 📖 3. Quick Reference Glossary of Technical Terms

| Term | Definition |
|---|---|
| **AP View** | Anteroposterior radiograph: X-ray beam passes from front to back; common in emergency/bedside exams. |
| **PA View** | Posteroanterior radiograph: X-ray beam passes from back to front; standard upright outpatient view. |
| **Multi-Morbidity** | Presence of two or more co-occurring medical conditions in a single patient. |
| **BSON** | Binary JSON format used by MongoDB for storage and network transfer. |
| **Multikey Index** | A MongoDB index on an array field that indexes each individual array element. |
| **Predicate Pushdown** | Optimisation where filtering conditions are pushed down to the storage layer before reading data. |
| **Projection Pruning** | Optimisation where only the required columns are retrieved from a columnar file (Parquet). |
| **NameNode** | The master node in HDFS managing the file system metadata and block mapping. |
| **DataNode** | The worker node in HDFS storing actual data blocks on local disk. |
| **Catalyst Optimizer** | The extensible query optimisation engine inside Apache Spark SQL. |
| **Tungsten** | Spark's execution engine that generates compact JVM bytecode for memory and CPU efficiency. |
