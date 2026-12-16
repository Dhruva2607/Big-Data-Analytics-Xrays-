"""
PySpark Data Transformation & Analytical Processing Engine.
Executes distributed DataFrame transformations:
- Parquet ingestion from HDFS/local store
- Multi-label disease explosion with split() & explode()
- Demographic cohort segmentation
- Disease co-occurrence matrix generation
- AP vs PA clinical scan comparisons
- Photometric image quality analysis
"""

import sys
from pathlib import Path
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import config

def load_dataset(spark, parquet_path=None):
    """
    Load cleaned Parquet dataset into a PySpark distributed DataFrame.
    Falls back to CSV if Parquet is not present.
    """
    path = parquet_path or config.CLEANED_METADATA_PARQUET
    path = Path(path)

    # Check simulated HDFS path as well
    sim_parquet = config.HDFS_SIMULATION_DIR / "medray/processed_metadata/cleaned_metadata.parquet"
    if sim_parquet.exists():
        path = sim_parquet

    print(f"[PySpark Processing] Loading distributed dataset from: {path}")

    if path.exists():
        df = spark.read.parquet(str(path))
    else:
        # Fallback to CSV
        csv_path = config.CLEANED_METADATA_CSV
        print(f"  - Notice: Parquet not found, falling back to CSV: {csv_path}")
        df = spark.read.option("header", "true").option("inferSchema", "true").csv(str(csv_path))

    print(f"  - Dataset row count: {df.count()}")
    return df

def explode_findings(df):
    """
    Transform multi-label findings into single pathology rows using explode().
    Essential for relational aggregation over multi-label medical annotations.
    """
    print("[PySpark Processing] Exploding multi-label findings array into individual pathology records...")

    # If findings column is a string (e.g. from CSV or flat Parquet), split into array
    if dict(df.dtypes).get("findings") == "string":
        df_array = df.withColumn("findings_arr", F.split(F.col("findings"), r"\|"))
    elif "findings" in df.columns:
        df_array = df.withColumn("findings_arr", F.col("findings"))
    else:
        df_array = df.withColumn("findings_arr", F.split(F.col("finding_labels"), r"\|"))

    # Explode array into individual rows
    exploded = df_array.withColumn("pathology", F.explode(F.col("findings_arr")))
    # Filter out normal scans for pathology-specific aggregations
    exploded_pathologies = exploded.filter(
        (F.col("pathology") != config.NO_FINDING) & 
        (F.col("pathology").isNotNull()) & 
        (F.trim(F.col("pathology")) != "")
    )
    return exploded_pathologies

def compute_pathology_prevalence(df_exploded):
    """
    Compute occurrence count and relative percentage for each pathology.
    """
    total_abnormal_cases = df_exploded.select("image_id").distinct().count()
    counts = (
        df_exploded.groupBy("pathology")
        .agg(F.count("*").alias("case_count"))
        .withColumn("percentage", F.round((F.col("case_count") / total_abnormal_cases) * 100, 2))
        .orderBy(F.desc("case_count"))
    )
    return counts

def compute_disease_cooccurrence_pairs(df):
    """
    Generate co-occurrence matrix of dual-diagnoses (co-morbidities).
    Uses self-join on image_id where disease A < disease B to count pairwise co-occurrences.
    """
    print("[PySpark Processing] Computing disease co-occurrence pairs via distributed self-join...")
    exploded = explode_findings(df).select("image_id", "pathology")

    # Self-join on image_id with lexicographical ordering to avoid reverse duplicates (A-B vs B-A)
    d1 = exploded.alias("d1")
    d2 = exploded.alias("d2")

    pairs = (
        d1.join(d2, (F.col("d1.image_id") == F.col("d2.image_id")) & (F.col("d1.pathology") < F.col("d2.pathology")))
        .groupBy(F.col("d1.pathology").alias("disease_a"), F.col("d2.pathology").alias("disease_b"))
        .agg(F.count("*").alias("cooccurrence_count"))
        .orderBy(F.desc("cooccurrence_count"))
    )
    return pairs

def compute_gender_disease_distribution(df_exploded):
    """
    Compare disease prevalence between male and female patient cohorts.
    """
    pivot = (
        df_exploded.groupBy("pathology")
        .pivot("gender", ["M", "F"])
        .count()
        .na.fill(0)
        .withColumn("total", F.col("M") + F.col("F"))
        .orderBy(F.desc("total"))
    )
    return pivot

def compute_view_position_demographics(df):
    """
    Analyze AP (Anteroposterior) vs PA (Posteroanterior) scan distributions and patient ages.
    Clinical background:
      - PA view is standard standing upright examination.
      - AP view is portable/bedside scan for immobile, ICU, or emergency room patients.
    """
    stats = (
        df.groupBy("view_position")
        .agg(
            F.count("*").alias("total_scans"),
            F.round(F.avg("age"), 1).alias("avg_patient_age"),
            F.min("age").alias("min_age"),
            F.max("age").alias("max_age"),
            F.sum(F.when(F.col("has_finding") == True, 1).otherwise(0)).alias("abnormal_scans")
        )
        .withColumn("abnormal_rate_pct", F.round((F.col("abnormal_scans") / F.col("total_scans")) * 100, 2))
    )
    return stats

def compute_image_quality_metrics(df):
    """
    Assess radiograph photometric statistics: mean brightness & pixel intensity variance.
    """
    if "mean_brightness" in df.columns:
        metrics = df.select(
            F.round(F.avg("mean_brightness"), 2).alias("overall_avg_brightness"),
            F.round(F.min("mean_brightness"), 2).alias("min_brightness"),
            F.round(F.max("mean_brightness"), 2).alias("max_brightness"),
            F.round(F.avg("std_brightness"), 2).alias("avg_contrast_std")
        )
        return metrics
    return None

def run_spark_transformations(spark):
    """
    Execute all core PySpark transformations and return summary result DataFrames.
    """
    df = load_dataset(spark)
    df_exploded = explode_findings(df)

    prev_df = compute_pathology_prevalence(df_exploded)
    cooccur_df = compute_disease_cooccurrence_pairs(df)
    gender_df = compute_gender_disease_distribution(df_exploded)
    view_df = compute_view_position_demographics(df)
    quality_df = compute_image_quality_metrics(df)

    print("\n" + "="*80)
    print("PYSPARK DISTRIBUTED TRANSFORMATIONS OUTPUT")
    print("="*80)
    print("\n[1] Top 10 Pathologies by Prevalence:")
    prev_df.show(10, truncate=False)

    print("\n[2] Top 10 Disease Co-occurrence Pairs (Multi-Morbidity):")
    cooccur_df.show(10, truncate=False)

    print("\n[3] Gender Distribution by Disease:")
    gender_df.show(10, truncate=False)

    print("\n[4] View Position (AP vs PA) Clinical Demographics:")
    view_df.show(truncate=False)

    if quality_df:
        print("\n[5] Image Quality Photometric Metrics:")
        quality_df.show(truncate=False)

    print("="*80)

    return {
        "prevalence": prev_df,
        "cooccurrence": cooccur_df,
        "gender": gender_df,
        "view_stats": view_df,
        "quality": quality_df
    }

if __name__ == "__main__":
    from spark.spark_session import get_spark_session, stop_spark_session
    spark = get_spark_session("PySparkTransformationsTest")
    try:
        run_spark_transformations(spark)
    finally:
        stop_spark_session(spark)
