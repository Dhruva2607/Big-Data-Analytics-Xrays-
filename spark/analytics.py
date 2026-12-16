"""
Spark SQL Analytical Query Execution Module.
Registers temporary views over distributed DataFrames and executes analytical queries
for diagnostic triage, demographic pattern identification, and multi-morbidity detection.
"""

import sys
from pathlib import Path
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import config
from spark.processing import load_dataset, explode_findings

def register_views(spark, df):
    """
    Register core Spark SQL Temporary Views:
    1. 'xray_records': Root level clinical scans (1 row per radiograph)
    2. 'xray_findings': Exploded view (1 row per diagnosed pathology condition)
    """
    print("[Spark SQL] Registering distributed temporary views 'xray_records' and 'xray_findings'...")
    df.createOrReplaceTempView("xray_records")

    exploded = explode_findings(df)
    exploded.createOrReplaceTempView("xray_findings")
    print("  - Views successfully created and registered in Spark catalog.")

# =========================================================================
# Spark SQL Analytical Queries
# =========================================================================

def sql_query_1_top_pathologies(spark):
    """
    SQL Query 1: Top Pathologies by Frequency and Prevalence Percentage
    Objective: Identify the most common pulmonary diseases and their relative share of abnormal scans.
    """
    query = """
    WITH TotalCases AS (
        SELECT COUNT(DISTINCT image_id) as total_abnormal FROM xray_findings
    )
    SELECT
        f.pathology,
        COUNT(*) as total_cases,
        ROUND((COUNT(*) * 100.0) / MAX(t.total_abnormal), 2) as prevalence_pct
    FROM xray_findings f
    CROSS JOIN TotalCases t
    GROUP BY f.pathology
    ORDER BY total_cases DESC
    LIMIT 10
    """
    return spark.sql(query)

def sql_query_2_gender_distribution(spark):
    """
    SQL Query 2: Gender-wise Disease Distribution
    Objective: Compare pathology frequencies across male and female patient cohorts using conditional aggregation.
    """
    query = """
    SELECT
        pathology,
        COUNT(CASE WHEN gender = 'M' THEN 1 END) as male_cases,
        COUNT(CASE WHEN gender = 'F' THEN 1 END) as female_cases,
        ROUND((COUNT(CASE WHEN gender = 'M' THEN 1 END) * 100.0) / COUNT(*), 1) as male_ratio_pct,
        COUNT(*) as total_cases
    FROM xray_findings
    GROUP BY pathology
    ORDER BY total_cases DESC
    """
    return spark.sql(query)

def sql_query_3_elderly_triage_analysis(spark):
    """
    SQL Query 3: Elderly Bedside Triage Analysis (Age >= 60 in AP Scan View)
    Objective: Assess high-risk pathology concentration among geriatric patients receiving portable bedside AP imaging.
    """
    query = """
    SELECT
        pathology,
        COUNT(*) as elderly_ap_cases,
        ROUND(AVG(age), 1) as avg_patient_age,
        MIN(age) as min_age,
        MAX(age) as max_age
    FROM xray_findings
    WHERE age >= 60 AND view_position = 'AP'
    GROUP BY pathology
    ORDER BY elderly_ap_cases DESC
    """
    return spark.sql(query)

def sql_query_4_view_position_demographics(spark):
    """
    SQL Query 4: Scan View Comparison (AP vs PA)
    Objective: Compare patient volume, average age, and disease abnormality rate between AP and PA scan views.
    """
    query = """
    SELECT
        view_position,
        COUNT(*) as total_scans,
        ROUND(AVG(age), 1) as avg_age,
        SUM(CASE WHEN has_finding = true THEN 1 ELSE 0 END) as abnormal_count,
        ROUND((SUM(CASE WHEN has_finding = true THEN 1 ELSE 0 END) * 100.0) / COUNT(*), 2) as abnormality_rate_pct
    FROM xray_records
    GROUP BY view_position
    ORDER BY total_scans DESC
    """
    return spark.sql(query)

def sql_query_5_multimorbidity_ranking(spark):
    """
    SQL Query 5: Multi-Morbidity Patient Triage Prioritization
    Objective: Rank patients with severe multi-morbidity (>= 2 concurrent conditions) for immediate clinical review.
    """
    query = """
    SELECT
        patient_id,
        image_id,
        age,
        gender,
        view_position,
        num_findings,
        finding_labels
    FROM xray_records
    WHERE num_findings >= 2
    ORDER BY num_findings DESC, age DESC
    LIMIT 15
    """
    return spark.sql(query)

def sql_query_6_age_cohort_epidemiology(spark):
    """
    SQL Query 6: Age Cohort Epidemiology
    Objective: Analyze disease volume and dominant conditions across clinical age brackets.
    """
    query = """
    SELECT
        age_group,
        COUNT(DISTINCT image_id) as total_scans,
        COUNT(CASE WHEN has_finding = true THEN 1 END) as abnormal_scans,
        ROUND((COUNT(CASE WHEN has_finding = true THEN 1 END) * 100.0) / COUNT(DISTINCT image_id), 2) as morbidity_rate_pct
    FROM xray_records
    GROUP BY age_group
    ORDER BY age_group ASC
    """
    return spark.sql(query)

def run_all_spark_sql(spark):
    """
    Execute all Spark SQL queries, display formatted terminal tables,
    and save CSV summaries to outputs/spark_results/ for reporting.
    """
    df = load_dataset(spark)
    register_views(spark, df)

    queries = [
        ("Query 1: Top Pathologies by Frequency", sql_query_1_top_pathologies(spark)),
        ("Query 2: Gender-wise Disease Distribution", sql_query_2_gender_distribution(spark)),
        ("Query 3: Elderly Bedside AP Triage Analysis", sql_query_3_elderly_triage_analysis(spark)),
        ("Query 4: View Position (AP vs PA) Demographics", sql_query_4_view_position_demographics(spark)),
        ("Query 5: Multi-Morbidity Patient Prioritization", sql_query_5_multimorbidity_ranking(spark)),
        ("Query 6: Age Cohort Clinical Epidemiology", sql_query_6_age_cohort_epidemiology(spark))
    ]

    print("\n" + "="*80)
    print("MEDRAYANALYTICS - SPARK SQL ANALYTICAL EXECUTION")
    print("="*80)

    config.SPARK_RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    results = {}

    for title, result_df in queries:
        print(f"\n--- {title} ---")
        result_df.show(15, truncate=False)

        # Convert to pandas for local export
        pdf = result_df.toPandas()
        filename = title.split(":")[0].lower().replace(" ", "_") + ".csv"
        out_csv = config.SPARK_RESULTS_DIR / filename
        pdf.to_csv(out_csv, index=False)
        results[title] = pdf

    print(f"\n[Spark SQL] All query result tables saved to: {config.SPARK_RESULTS_DIR}")
    print("="*80 + "\n")
    return results

if __name__ == "__main__":
    from spark.spark_session import get_spark_session, stop_spark_session
    spark = get_spark_session("SparkSQLAnalyticsTest")
    try:
        run_all_spark_sql(spark)
    finally:
        stop_spark_session(spark)
