"""
MongoDB Document Ingestion and Indexing Module.
Converts cleaned clinical metadata DataFrames into MongoDB documents and manages collection indexes.
"""

import sys
from pathlib import Path
import numpy as np
import pandas as pd
from pymongo.errors import BulkWriteError

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import config
from mongodb.connection import get_collection, get_database, check_connection

def prepare_documents(df):
    """
    Convert pandas DataFrame rows into structured BSON/JSON documents.
    Embeds image quality statistics as a sub-document.
    Converts numpy/pandas types to native Python types for MongoDB compatibility.
    """
    print(f"[MongoDB Ingestion] Preparing {len(df)} documents for ingestion...")
    documents = []

    for _, row in df.iterrows():
        # Ensure findings is a python list of clean strings
        findings = row.get("findings", [])
        if isinstance(findings, str):
            findings = [f.strip() for f in findings.split("|") if f.strip()]
        elif isinstance(findings, (list, np.ndarray)):
            findings = [str(f).strip() for f in findings if str(f).strip()]
        else:
            findings = []

        doc = {
            "image_id": str(row.get("image_id", "")),
            "patient_id": str(row.get("patient_id", "")),
            "age": int(row.get("age", 0)),
            "gender": str(row.get("gender", "M")),
            "view_position": str(row.get("view_position", "PA")),
            "finding_labels": str(row.get("finding_labels", "")),
            "findings": findings,
            "num_findings": int(row.get("num_findings", 0)),
            "has_finding": bool(row.get("has_finding", False)),
            "follow_up_num": int(row.get("follow_up_num", 0)),
            "age_group": str(row.get("age_group", "Unknown")),
            "pixel_spacing_x": float(row.get("pixel_spacing_x", 0.143)) if pd.notna(row.get("pixel_spacing_x")) else 0.143,
            "pixel_spacing_y": float(row.get("pixel_spacing_y", 0.143)) if pd.notna(row.get("pixel_spacing_y")) else 0.143,
            "image_quality": {
                "img_width": int(row.get("img_width", row.get("original_width", 1024))),
                "img_height": int(row.get("img_height", row.get("original_height", 1024))),
                "mean_brightness": float(row.get("mean_brightness", 120.0)) if pd.notna(row.get("mean_brightness")) else 120.0,
                "std_brightness": float(row.get("std_brightness", 45.0)) if pd.notna(row.get("std_brightness")) else 45.0
            }
        }
        documents.append(doc)

    return documents

def create_indexes(collection):
    """
    Create single-field, multikey, and compound indexes to accelerate analytics and triage filtering.
    """
    print("[MongoDB Indexing] Creating performance and analytical indexes...")

    # Single field indexes
    collection.create_index("image_id", unique=True, name="idx_image_id_unique")
    collection.create_index("patient_id", name="idx_patient_id")
    collection.create_index("age", name="idx_age")
    collection.create_index("gender", name="idx_gender")
    collection.create_index("view_position", name="idx_view_position")

    # Multikey index on findings array (enables fast indexing into array elements)
    collection.create_index("findings", name="idx_findings_multikey")
    collection.create_index("has_finding", name="idx_has_finding")
    collection.create_index("num_findings", name="idx_num_findings")

    # Compound index for demographic triage queries: age, gender, view_position
    collection.create_index(
        [("age", 1), ("gender", 1), ("view_position", 1)],
        name="idx_demographics_compound"
    )

    # Compound index for age + view_position (directly optimizes Query 4)
    collection.create_index(
        [("age", 1), ("view_position", 1)],
        name="idx_age_view_compound"
    )

    indexes = collection.list_indexes()
    print("  - Active Indexes on collection:")
    for idx in indexes:
        print(f"    * {idx['name']}: {idx['key']}")

def insert_records(collection, documents, batch_size=500):
    """
    Insert prepared documents into MongoDB using batch operations.
    """
    if not documents:
        print("[MongoDB Ingestion] No documents to insert.")
        return 0

    print(f"[MongoDB Ingestion] Ingesting {len(documents)} documents in batches of {batch_size}...")
    total_inserted = 0

    for i in range(0, len(documents), batch_size):
        batch = documents[i : i + batch_size]
        try:
            result = collection.insert_many(batch, ordered=False)
            total_inserted += len(result.inserted_ids)
        except BulkWriteError as bwe:
            # Handle duplicates gracefully
            inserted_count = bwe.details.get("nInserted", 0)
            total_inserted += inserted_count
            print(f"  - Warning: Duplicate keys skipped in batch {i // batch_size + 1}")

    print(f"[MongoDB Ingestion] Ingestion complete. Total records in collection: {collection.count_documents({})}")
    return total_inserted

def setup_mongodb(df, drop_existing=True):
    """
    End-to-end setup: connects, optionally resets collection, ingests records, and builds indexes.
    """
    if not check_connection():
        print(f"[MongoDB] ERROR: Unable to reach MongoDB at {config.MONGO_URI}")
        print("  - Please ensure MongoDB is running (e.g., via Docker Compose).")
        return False

    collection = get_collection(config.MONGO_COLLECTION_RECORDS)
    if drop_existing:
        print(f"[MongoDB] Dropping existing collection '{collection.name}' for fresh demo setup...")
        collection.drop()

    docs = prepare_documents(df)
    insert_records(collection, docs)
    create_indexes(collection)
    return True

if __name__ == "__main__":
    from preprocessing.data_cleaning import run_cleaning_pipeline
    from preprocessing.image_features import add_image_features_to_metadata

    df = run_cleaning_pipeline()
    df_enriched = add_image_features_to_metadata(df)
    success = setup_mongodb(df_enriched)
    if success:
        print("\nMongoDB initialization successful.")
