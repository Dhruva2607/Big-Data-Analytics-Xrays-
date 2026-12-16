"""
Configuration module for MedRayAnalytics.
Loads environment variables and sets up project-wide path and service constants.
"""

import os
from pathlib import Path
from dotenv import load_dotenv

# Base Directory: root of the medray-analytics project
BASE_DIR = Path(__file__).resolve().parent

# Load .env file if present
load_dotenv(BASE_DIR / ".env")

# --------------------------------------------------------------------------
# Execution Mode
# --------------------------------------------------------------------------
DEMO_MODE = os.getenv("DEMO_MODE", "True").lower() in ("true", "1", "yes")
DEMO_SAMPLE_SIZE = int(os.getenv("DEMO_SAMPLE_SIZE", "1000"))

# --------------------------------------------------------------------------
# Directory Paths
# --------------------------------------------------------------------------
DATA_DIR = BASE_DIR / "data"
DATA_RAW_DIR = DATA_DIR / "raw"
DATA_PROCESSED_DIR = DATA_DIR / "processed"
DATA_SAMPLE_DIR = DATA_DIR / "sample"
SAMPLE_IMAGES_DIR = DATA_SAMPLE_DIR / "images"

OUTPUTS_DIR = BASE_DIR / "outputs"
CHARTS_DIR = OUTPUTS_DIR / "charts"
SPARK_RESULTS_DIR = OUTPUTS_DIR / "spark_results"
REPORTS_DIR = BASE_DIR / "reports"
ARCHITECTURE_DIR = BASE_DIR / "architecture"

# Create directories if they do not exist
for path in [
    DATA_RAW_DIR,
    DATA_PROCESSED_DIR,
    DATA_SAMPLE_DIR,
    SAMPLE_IMAGES_DIR,
    CHARTS_DIR,
    SPARK_RESULTS_DIR,
    REPORTS_DIR,
    ARCHITECTURE_DIR,
]:
    path.mkdir(parents=True, exist_ok=True)

# File Paths
SAMPLE_METADATA_CSV = DATA_SAMPLE_DIR / "sample_metadata.csv"
CLEANED_METADATA_CSV = DATA_PROCESSED_DIR / "cleaned_metadata.csv"
CLEANED_METADATA_PARQUET = DATA_PROCESSED_DIR / "cleaned_metadata.parquet"
RAW_NIH_METADATA_CSV = DATA_RAW_DIR / "Data_Entry_2017.csv"

# --------------------------------------------------------------------------
# MongoDB Settings
# --------------------------------------------------------------------------
MONGO_HOST = os.getenv("MONGO_HOST", "localhost")
MONGO_PORT = int(os.getenv("MONGO_PORT", "27017"))
MONGO_DB_NAME = os.getenv("MONGO_DB_NAME", "medray_analytics")
MONGO_COLLECTION_RECORDS = os.getenv("MONGO_COLLECTION_RECORDS", "xray_records")
MONGO_COLLECTION_TRIAGE = os.getenv("MONGO_COLLECTION_TRIAGE", "urgent_triage")
MONGO_URI = os.getenv("MONGO_URI", f"mongodb://{MONGO_HOST}:{MONGO_PORT}/")

# --------------------------------------------------------------------------
# Hadoop / HDFS Settings
# --------------------------------------------------------------------------
HDFS_NAMENODE_HOST = os.getenv("HDFS_NAMENODE_HOST", "localhost")
HDFS_NAMENODE_PORT = int(os.getenv("HDFS_NAMENODE_PORT", "9000"))
HDFS_WEBHDFS_PORT = int(os.getenv("HDFS_WEBHDFS_PORT", "9870"))
HDFS_BASE_URL = f"hdfs://{HDFS_NAMENODE_HOST}:{HDFS_NAMENODE_PORT}"
WEBHDFS_BASE_URL = f"http://{HDFS_NAMENODE_HOST}:{HDFS_WEBHDFS_PORT}/webhdfs/v1"

HDFS_RAW_IMAGES_DIR = "/medray/raw_images"
HDFS_PROCESSED_METADATA_DIR = "/medray/processed_metadata"
HDFS_ANALYTICS_OUTPUT_DIR = "/medray/analytics_output"

# Local fallback directory when Docker/HDFS is not running
HDFS_SIMULATION_DIR = DATA_DIR / "hdfs_simulation"
HDFS_SIMULATION_DIR.mkdir(parents=True, exist_ok=True)

# --------------------------------------------------------------------------
# Apache Spark Settings
# --------------------------------------------------------------------------
SPARK_APP_NAME = os.getenv("SPARK_APP_NAME", "MedRayAnalytics")
SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
SPARK_DRIVER_MEMORY = os.getenv("SPARK_DRIVER_MEMORY", "2g")

# --------------------------------------------------------------------------
# Kafka / Streaming Settings (Changed Requirement: Real-time Triage)
# --------------------------------------------------------------------------
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC_SCANS = os.getenv("KAFKA_TOPIC_SCANS", "incoming_xray_scans")
SIMULATED_EVENTS_JSON = DATA_SAMPLE_DIR / "simulated_events.json"

# --------------------------------------------------------------------------
# NIH ChestX-ray14 Disease Taxonomy
# --------------------------------------------------------------------------
PATHOLOGY_LIST = [
    "Atelectasis",
    "Cardiomegaly",
    "Consolidation",
    "Edema",
    "Effusion",
    "Emphysema",
    "Fibrosis",
    "Hernia",
    "Infiltration",
    "Mass",
    "Nodule",
    "Pleural_Thickening",
    "Pneumonia",
    "Pneumothorax",
]
NO_FINDING = "No Finding"
