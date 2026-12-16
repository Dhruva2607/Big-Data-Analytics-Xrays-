"""
MongoDB Aggregation Pipeline Module.
Implements the required analytical and clinical queries:
1. Query 1: Pathology Frequency (Unwind, match, group, sort)
2. Query 2: Multi-morbidity Analysis (2+ simultaneous pathologies)
3. Query 3: Age & Gender Distribution
4. Query 4: Modified Elderly AP Query (Deep-dive comparison: $match before $unwind)
5. Query 5: Image Quality & Radiograph Brightness Statistics
"""

import sys
from pathlib import Path
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import config
from mongodb.connection import get_collection, check_connection

def query_1_pathology_frequency(collection):
    """
    Query 1: Pathology Frequency
    Objective: Calculate the total occurrences of each detected pathology across all scans.
    Aggregation stages:
      1. $match: Filter for scans having at least one confirmed finding.
      2. $unwind: Deconstruct the 'findings' array into individual documents.
      3. $match: Exclude 'No Finding' labels if present.
      4. $group: Group by pathology name and sum count.
      5. $sort: Order descending by frequency.
    """
    pipeline = [
        {"$match": {"has_finding": True}},
        {"$unwind": "$findings"},
        {"$match": {"findings": {"$ne": config.NO_FINDING}}},
        {"$group": {"_id": "$findings", "total_cases": {"$sum": 1}}},
        {"$sort": {"total_cases": -1}}
    ]

    results = list(collection.aggregate(pipeline))
    formatted = [{"pathology": r["_id"], "count": r["total_cases"]} for r in results]
    return formatted

def query_2_multimorbidity(collection, limit=15):
    """
    Query 2: Multi-morbidity Analysis
    Objective: Identify clinical cases presenting with 2 or more co-occurring pathologies.
    Aggregation stages:
      1. $match: num_findings >= 2
      2. $project: select relevant triage attributes (patient_id, age, view_position, findings, count)
      3. $sort: order by severity / number of conditions descending
      4. $limit: return top sample records
    """
    pipeline = [
        {"$match": {"num_findings": {"$gte": 2}}},
        {
            "$project": {
                "_id": 0,
                "image_id": 1,
                "patient_id": 1,
                "age": 1,
                "gender": 1,
                "view_position": 1,
                "findings": 1,
                "num_findings": 1
            }
        },
        {"$sort": {"num_findings": -1, "age": -1}},
        {"$limit": limit}
    ]

    results = list(collection.aggregate(pipeline))
    return results

def query_3_age_gender_analysis(collection):
    """
    Query 3: Age Cohort and Gender Pathology Distribution
    Objective: Analyze how diseases manifest across demographic age brackets and genders.
    Aggregation stages:
      1. $match: confirmed pathology records
      2. $unwind: explode findings array
      3. $match: exclude 'No Finding'
      4. $group: compound group on {age_group, gender, pathology}
      5. $sort: chronological order by age group and frequency
    """
    pipeline = [
        {"$match": {"has_finding": True}},
        {"$unwind": "$findings"},
        {"$match": {"findings": {"$ne": config.NO_FINDING}}},
        {
            "$group": {
                "_id": {
                    "age_group": "$age_group",
                    "gender": "$gender",
                    "pathology": "$findings"
                },
                "case_count": {"$sum": 1}
            }
        },
        {
            "$project": {
                "_id": 0,
                "age_group": "$_id.age_group",
                "gender": "$_id.gender",
                "pathology": "$_id.pathology",
                "case_count": 1
            }
        },
        {"$sort": {"age_group": 1, "case_count": -1}}
    ]

    results = list(collection.aggregate(pipeline))
    return results

def query_4a_original_pathology_query(collection):
    """
    Baseline for Query 4: Standard Pathology Frequency across the entire patient population.
    Unwinds first, then groups without filtering by age or view position.
    """
    pipeline = [
        {"$unwind": "$findings"},
        {"$match": {"findings": {"$ne": config.NO_FINDING}}},
        {"$group": {"_id": "$findings", "count": {"$sum": 1}}},
        {"$sort": {"count": -1}}
    ]
    return list(collection.aggregate(pipeline))

def query_4b_modified_elderly_ap_query(collection):
    """
    Query 4: Modified Elderly AP Query
    Objective: Filter elderly patients (Age >= 60) who underwent Anteroposterior (AP) imaging.
    
    IMPORTANT BIG DATA ARCHITECTURAL CONCEPT:
    Notice that the $match filter for {age: {$gte: 60}, view_position: "AP"} is placed
    BEFORE the $unwind stage!
    
    Why this is critical:
    1. Pipeline Optimization (Early Filtering / Predicate Pushdown):
       Placing $match before $unwind dramatically reduces the number of documents in memory.
       If you unwind first, every array element creates a new document, expanding the dataset
       by 2x-3x. Filtering first discards irrelevant documents before memory expansion.
    2. Index Utilization:
       MongoDB can leverage the compound index {age: 1, view_position: 1} to filter records
       in O(log N) index lookups rather than scanning every document.
    """
    pipeline = [
        # Stage 1: Filter BEFORE unwinding (Early Reduction)
        {
            "$match": {
                "age": {"$gte": 60},
                "view_position": "AP"
            }
        },
        # Stage 2: Deconstruct findings array for matching records only
        {"$unwind": "$findings"},
        # Stage 3: Eliminate normal scans
        {"$match": {"findings": {"$ne": config.NO_FINDING}}},
        # Stage 4: Aggregate counts
        {"$group": {"_id": "$findings", "elderly_ap_count": {"$sum": 1}}},
        # Stage 5: Sort descending
        {"$sort": {"elderly_ap_count": -1}}
    ]
    results = list(collection.aggregate(pipeline))
    formatted = [{"pathology": r["_id"], "count": r["elderly_ap_count"]} for r in results]
    return formatted

def query_5_image_quality_stats(collection):
    """
    Query 5: Image Quality & Radiograph Brightness Metrics
    Objective: Calculate mean, min, max pixel intensity and scan resolution statistics.
    """
    pipeline = [
        {"$match": {"image_quality": {"$exists": True}}},
        {
            "$group": {
                "_id": None,
                "avg_brightness": {"$avg": "$image_quality.mean_brightness"},
                "min_brightness": {"$min": "$image_quality.mean_brightness"},
                "max_brightness": {"$max": "$image_quality.mean_brightness"},
                "avg_std_brightness": {"$avg": "$image_quality.std_brightness"},
                "avg_width": {"$avg": "$image_quality.img_width"},
                "avg_height": {"$avg": "$image_quality.img_height"},
                "total_scans_evaluated": {"$sum": 1}
            }
        },
        {"$project": {"_id": 0}}
    ]
    results = list(collection.aggregate(pipeline))
    return results[0] if results else {}

def explain_query_4_differences(collection):
    """
    Provide explicit educational explanation of Query 4 modifications and results.
    """
    orig_res = query_4a_original_pathology_query(collection)
    mod_res = query_4b_modified_elderly_ap_query(collection)

    explanation = {
        "original_query_description": (
            "Calculates overall pathology counts across ALL age groups and both AP/PA view positions."
        ),
        "modified_query_description": (
            "Calculates pathology counts ONLY for patients aged >= 60 undergoing bedside/portable AP scans."
        ),
        "what_changed": (
            "Added an initial $match stage: {'age': {'$gte': 60}, 'view_position': 'AP'} "
            "positioned ahead of the $unwind stage."
        ),
        "why_placed_first": (
            "1. Computational Efficiency: Reducing the working document set before $unwind avoids "
            "unnecessary document replication in memory.\n"
            "2. Index Acceleration: Allows MongoDB to use the compound index on (age, view_position) "
            "for an immediate index scan, preventing collection-wide table scans."
        ),
        "clinical_significance": (
            "Elderly patients undergoing AP views are frequently bedridden, immobile, or critically ill. "
            "The modified query highlights acute cardiopulmonary conditions like Edema, Effusion, and "
            "Cardiomegaly which are significantly more prevalent in this vulnerable subgroup."
        ),
        "original_top_3": orig_res[:3] if orig_res else [],
        "modified_top_3": mod_res[:3] if mod_res else []
    }
    return explanation

def run_all_queries(collection=None):
    """
    Execute all 5 MongoDB analytical queries and print formatted academic results.
    """
    coll = collection or get_collection()
    if not check_connection():
        print("[MongoDB Queries] ERROR: MongoDB is not reachable.")
        return None

    print("\n" + "="*80)
    print("MEDRAYANALYTICS - MONGODB AGGREGATION QUERY RESULTS")
    print("="*80)

    # 1. Pathology Frequency
    print("\n--- QUERY 1: Pathology Frequency ($unwind, $group, $sort) ---")
    q1 = query_1_pathology_frequency(coll)
    q1_df = pd.DataFrame(q1)
    print(q1_df.head(10).to_string(index=False) if not q1_df.empty else "No records found.")

    # 2. Multi-morbidity
    print("\n--- QUERY 2: Multi-morbidity Analysis (num_findings >= 2) ---")
    q2 = query_2_multimorbidity(coll, limit=5)
    for idx, doc in enumerate(q2, 1):
        print(f"  {idx}. Patient: {doc['patient_id']} | Age: {doc['age']} | View: {doc['view_position']} | "
              f"Diseases ({doc['num_findings']}): {', '.join(doc['findings'])}")

    # 3. Age & Gender
    print("\n--- QUERY 3: Age Group & Gender Pathology Distribution ---")
    q3 = query_3_age_gender_analysis(coll)
    q3_df = pd.DataFrame(q3)
    print(q3_df.head(10).to_string(index=False) if not q3_df.empty else "No records found.")

    # 4. Modified Query
    print("\n--- QUERY 4: Modified Elderly AP Query (Deep-Dive Comparison) ---")
    q4_exp = explain_query_4_differences(coll)
    print("What Changed: ", q4_exp["what_changed"])
    print("Why Placed First: ", q4_exp["why_placed_first"])
    print("Clinical Finding: ", q4_exp["clinical_significance"])
    print("Modified Top Pathologies in Elderly AP Scans:")
    print(pd.DataFrame(query_4b_modified_elderly_ap_query(coll)).head(5).to_string(index=False))

    # 5. Image Quality
    print("\n--- QUERY 5: Radiograph Image Quality & Brightness Statistics ---")
    q5 = query_5_image_quality_stats(coll)
    for k, v in q5.items():
        print(f"  - {k}: {round(v, 2) if isinstance(v, float) else v}")

    print("\n" + "="*80)
    return {
        "query_1": q1,
        "query_2": q2,
        "query_3": q3,
        "query_4": query_4b_modified_elderly_ap_query(coll),
        "query_4_explanation": q4_exp,
        "query_5": q5
    }

if __name__ == "__main__":
    run_all_queries()
