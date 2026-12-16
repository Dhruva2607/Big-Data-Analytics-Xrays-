"""
SparkSession Factory Module.
Initializes and configures the PySpark session for local distributed simulation on Windows.
"""

import sys
import os
from pathlib import Path
from pyspark.sql import SparkSession

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import config

def get_spark_session(app_name=None):
    """
    Build and return a PySpark SparkSession configured for local cluster simulation.
    Configured with conservative memory and partition allocations suitable for development laptops.
    """
    name = app_name or config.SPARK_APP_NAME

    # Fix Windows PySpark worker Python environment matching
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    print(f"[PySpark] Initializing SparkSession: '{name}' on master '{config.SPARK_MASTER}'...")

    builder = (
        SparkSession.builder
        .appName(name)
        .master(config.SPARK_MASTER)
        .config("spark.driver.memory", config.SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.ui.enabled", "false")  # Keep console lightweight
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
    )

    spark = builder.getOrCreate()
    # Suppress verbose log4j messages
    spark.sparkContext.setLogLevel("WARN")

    print(f"  - Spark version: {spark.version}")
    print(f"  - Master: {spark.sparkContext.master}")
    return spark

def stop_spark_session(spark):
    """Gracefully terminate SparkSession."""
    if spark:
        print("[PySpark] Shutting down SparkSession...")
        spark.stop()

if __name__ == "__main__":
    spark = get_spark_session("MedRayTest")
    print("Spark initialized successfully.")
    stop_spark_session(spark)
