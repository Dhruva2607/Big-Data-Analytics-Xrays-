"""
MedRayAnalytics - Master Pipeline Orchestrator.
Executes the end-to-end Big Data workflow:
1. Sample Data Generation (Demo Mode)
2. Preprocessing & Image Feature Extraction
3. MongoDB Document Ingestion & Aggregation Queries
4. Hadoop HDFS Staging & Verification
5. PySpark Distributed Processing & Spark SQL Analytics
6. Analytical Visualizations
7. Real-Time Emergency Triage Demonstration

Usage:
    python main.py                    # Run complete demo pipeline (default)
    python main.py --step preprocess  # Run only cleaning & preprocessing
    python main.py --step mongodb     # Run only MongoDB ingestion & queries
    python main.py --step hdfs        # Run only HDFS operations
    python main.py --step spark       # Run only PySpark & Spark SQL
    python main.py --step visualize   # Run only chart generation
    python main.py --step triage      # Run only real-time triage demo
    python main.py --step all         # Run all steps sequentially
"""

import sys
import time
import argparse
from pathlib import Path

# Set up project path
PROJECT_ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(PROJECT_ROOT))

import config

def print_banner():
    """Print academic project terminal banner."""
    banner = r"""
╔════════════════════════════════════════════════════════════════════════════════╗
║                            MEDRAYANALYTICS                                     ║
║   Big Data Analytics for Medical X-Ray Imaging, Triage & Clinical Metadata     ║
║                    Academic Implementation (CSE - Data Science)                ║
╚════════════════════════════════════════════════════════════════════════════════╝
"""
    print(banner)

def step_1_sample_data():
    """Generate representative sample dataset if raw data is absent."""
    print("\n" + "="*80)
    print("STEP 1: DATASET INITIALIZATION")
    print("="*80)

    if config.RAW_NIH_METADATA_CSV.exists():
        print(f"[Dataset] Full NIH ChestX-ray14 dataset detected at: {config.RAW_NIH_METADATA_CSV}")
    else:
        print("[Dataset] Demo Mode Active: Generating 1,000 synthetic NIH-compliant records...")
        from data.generate_sample_data import generate_nih_sample_dataset, generate_sample_xray_images
        df = generate_nih_sample_dataset(num_records=config.DEMO_SAMPLE_SIZE)
        generate_sample_xray_images(df, count=25)
    print("Step 1 Complete.\n")

def step_2_preprocessing():
    """Run data cleaning, schema validation, and image feature extraction."""
    print("\n" + "="*80)
    print("STEP 2: PREPROCESSING & IMAGE QUALITY EXTRACTION")
    print("="*80)
    from preprocessing.data_cleaning import run_cleaning_pipeline
    from preprocessing.image_features import add_image_features_to_metadata

    cleaned_df = run_cleaning_pipeline()
    enriched_df = add_image_features_to_metadata(cleaned_df)

    # Re-save enriched dataset to CSV and Parquet
    enriched_df.to_parquet(config.CLEANED_METADATA_PARQUET, index=False)
    csv_out = enriched_df.copy()
    if "findings" in csv_out.columns:
        csv_out["findings"] = csv_out["findings"].apply(lambda x: "|".join(x) if isinstance(x, list) else str(x))
    csv_out.to_csv(config.CLEANED_METADATA_CSV, index=False)
    print("Step 2 Complete.\n")
    return enriched_df

def step_3_mongodb(df=None):
    """Run MongoDB document ingestion, indexing, and aggregation pipelines."""
    print("\n" + "="*80)
    print("STEP 3: MONGODB NO-SQL STORAGE & AGGREGATION QUERIES")
    print("="*80)
    import pandas as pd
    from mongodb.connection import check_connection
    from mongodb.insert_data import setup_mongodb
    from mongodb.queries import run_all_queries

    if df is None:
        if config.CLEANED_METADATA_PARQUET.exists():
            df = pd.read_parquet(config.CLEANED_METADATA_PARQUET)
        else:
            df = pd.read_csv(config.CLEANED_METADATA_CSV)

    if check_connection():
        setup_mongodb(df)
        run_all_queries()
    else:
        print("[MongoDB] Warning: MongoDB service is not running on port 27017.")
        print("  - To enable: run `docker-compose up -d mongodb` or start MongoDB locally.")
        print("  - Proceeding without blocking the remaining pipeline...")
    print("Step 3 Complete.\n")

def step_4_hdfs():
    """Run HDFS staging, uploads, and file inspection."""
    print("\n" + "="*80)
    print("STEP 4: HADOOP HDFS DISTRIBUTED FILE SYSTEM STAGING")
    print("="*80)
    from hdfs.hdfs_operations import run_hdfs_pipeline
    run_hdfs_pipeline()
    print("Step 4 Complete.\n")

def step_5_spark():
    """Run Apache Spark transformations and Spark SQL analytical queries."""
    print("\n" + "="*80)
    print("STEP 5: APACHE SPARK & SPARK SQL DISTRIBUTED ANALYTICS")
    print("="*80)
    from spark.spark_session import get_spark_session, stop_spark_session
    from spark.processing import run_spark_transformations
    from spark.analytics import run_all_spark_sql

    spark = get_spark_session("MedRayPipeline")
    try:
        run_spark_transformations(spark)
        run_all_spark_sql(spark)
    except Exception as e:
        print(f"[PySpark] Error during Spark execution: {e}")
    finally:
        stop_spark_session(spark)
    print("Step 5 Complete.\n")

def step_6_visualizations():
    """Generate analytical charts and heatmaps."""
    print("\n" + "="*80)
    print("STEP 6: ANALYTICAL VISUALIZATION ENGINE")
    print("="*80)
    from visualizations.charts import generate_all_visualizations
    from architecture.diagrams import draw_system_architecture, draw_streaming_triage_diagram

    generate_all_visualizations()
    draw_system_architecture()
    draw_streaming_triage_diagram()
    print("Step 6 Complete.\n")

def step_7_streaming_triage():
    """Run real-time emergency triage demonstration."""
    print("\n" + "="*80)
    print("STEP 7: REAL-TIME EMERGENCY TRIAGE DEMONSTRATION")
    print("="*80)
    from streaming.triage_stream import run_triage_demonstration
    run_triage_demonstration()
    print("Step 7 Complete.\n")

def main():
    parser = argparse.ArgumentParser(description="MedRayAnalytics Big Data Pipeline")
    parser.add_argument(
        "--step",
        choices=["sample", "preprocess", "mongodb", "hdfs", "spark", "visualize", "triage", "all"],
        default="all",
        help="Specify pipeline execution stage (default: all)"
    )
    args = parser.parse_args()

    print_banner()
    start_time = time.time()

    if args.step in ["sample", "all"]:
        step_1_sample_data()

    df = None
    if args.step in ["preprocess", "all"]:
        df = step_2_preprocessing()

    if args.step in ["mongodb", "all"]:
        step_3_mongodb(df)

    if args.step in ["hdfs", "all"]:
        step_4_hdfs()

    if args.step in ["spark", "all"]:
        step_5_spark()

    if args.step in ["visualize", "all"]:
        step_6_visualizations()

    if args.step in ["triage", "all"]:
        step_7_streaming_triage()

    elapsed = round(time.time() - start_time, 2)
    print("="*80)
    print(f"PIPELINE RUN COMPLETE in {elapsed}s")
    print("="*80)
    print("To launch the interactive clinical dashboard, execute:")
    print("  streamlit run dashboard/app.py\n")

if __name__ == "__main__":
    main()
