"""
Data Cleaning & Metadata Standardization Module.
Transforms raw NIH ChestX-ray14 clinical metadata into structured, validated tabular formats.
"""

import sys
from pathlib import Path
import pandas as pd
import numpy as np

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import config

def load_metadata(filepath):
    """
    Load raw CSV file handling encoding and basic validation.
    """
    filepath = Path(filepath)
    if not filepath.exists():
        raise FileNotFoundError(f"Metadata file not found at: {filepath}")

    print(f"[Data Cleaning] Loading raw metadata from: {filepath}")
    df = pd.read_csv(filepath)
    print(f"  - Loaded {len(df)} rows, {len(df.columns)} columns")
    return df

def clean_metadata(df):
    """
    Standardize column names, remove nulls, validate patient age, and clean categorical fields.
    """
    print("[Data Cleaning] Cleaning metadata fields and validating patient demographics...")
    cleaned = df.copy()

    # Column mapping to standard clean snake_case
    column_mapping = {
        "Image Index": "image_id",
        "Finding Labels": "finding_labels",
        "Follow-up #": "follow_up_num",
        "Patient ID": "patient_id",
        "Patient Age": "age",
        "Patient Gender": "gender",
        "View Position": "view_position",
        "OriginalImage[Width]": "original_width",
        "OriginalImage[Height]": "original_height",
        "OriginalImagePixelSpacing[x]": "pixel_spacing_x",
        "OriginalImagePixelSpacing[y]": "pixel_spacing_y"
    }

    # Rename existing columns
    cleaned = cleaned.rename(columns={k: v for k, v in column_mapping.items() if k in cleaned.columns})

    # Drop records missing critical keys
    initial_count = len(cleaned)
    cleaned = cleaned.dropna(subset=["image_id", "finding_labels"])
    if len(cleaned) < initial_count:
        print(f"  - Dropped {initial_count - len(cleaned)} rows with missing critical IDs")

    # Demographics Validation: Age (must be 0 - 110)
    # Cast to numeric
    cleaned["age"] = pd.to_numeric(cleaned["age"], errors="coerce")
    median_age = int(cleaned["age"].median()) if not cleaned["age"].dropna().empty else 50
    # Flag or replace out-of-bounds ages (NIH dataset is known to have erroneous ages like 414Y)
    invalid_age_mask = (cleaned["age"] < 0) | (cleaned["age"] > 110) | (cleaned["age"].isna())
    if invalid_age_mask.sum() > 0:
        print(f"  - Corrected {invalid_age_mask.sum()} invalid patient age records with median ({median_age})")
        cleaned.loc[invalid_age_mask, "age"] = median_age
    cleaned["age"] = cleaned["age"].astype(int)

    # Gender Standardisation (M or F)
    cleaned["gender"] = cleaned["gender"].astype(str).str.strip().str.upper()
    cleaned["gender"] = cleaned["gender"].apply(lambda g: g if g in ["M", "F"] else "M")

    # View Position Standardisation (PA or AP)
    cleaned["view_position"] = cleaned["view_position"].astype(str).str.strip().str.upper()
    cleaned["view_position"] = cleaned["view_position"].apply(lambda v: v if v in ["PA", "AP"] else "PA")

    # Patient ID string format
    cleaned["patient_id"] = cleaned["patient_id"].astype(str).str.strip()

    # Follow-up number integer format
    if "follow_up_num" in cleaned.columns:
        cleaned["follow_up_num"] = pd.to_numeric(cleaned["follow_up_num"], errors="coerce").fillna(0).astype(int)

    return cleaned

def parse_pathology_labels(df):
    """
    Parse pipe-separated multi-label findings into clean Python lists and add helper flags.
    """
    print("[Data Cleaning] Parsing multi-label clinical findings...")
    df = df.copy()

    def split_findings(finding_str):
        if not isinstance(finding_str, str) or finding_str.strip() == "":
            return []
        tokens = [f.strip() for f in finding_str.split("|") if f.strip() != ""]
        return tokens

    df["findings"] = df["finding_labels"].apply(split_findings)

    # Boolean indicating presence of disease
    df["has_finding"] = df["findings"].apply(
        lambda f_list: not (len(f_list) == 1 and f_list[0] == config.NO_FINDING or len(f_list) == 0)
    )

    # Number of actual pathology conditions (excluding "No Finding")
    df["num_findings"] = df["findings"].apply(
        lambda f_list: 0 if (len(f_list) == 1 and f_list[0] == config.NO_FINDING or len(f_list) == 0) else len(f_list)
    )

    return df

def create_age_groups(df):
    """
    Group patient ages into standard demographic cohorts for epidemiological analysis.
    """
    print("[Data Cleaning] Categorising patient demographics into clinical age cohorts...")
    df = df.copy()

    bins = [-1, 18, 35, 55, 70, 150]
    labels = ["Pediatric (0-18)", "Young Adult (19-35)", "Middle Aged (36-55)", "Senior (56-70)", "Elderly (71+)"]

    df["age_group"] = pd.cut(df["age"], bins=bins, labels=labels)
    return df

def run_cleaning_pipeline(input_path=None, output_dir=None):
    """
    Complete end-to-end preprocessing pipeline.
    Reads raw CSV, executes cleaning transformations, and writes out cleaned CSV and Parquet.
    """
    input_file = Path(input_path) if input_path else (
        config.RAW_NIH_METADATA_CSV if config.RAW_NIH_METADATA_CSV.exists() else config.SAMPLE_METADATA_CSV
    )
    out_dir = Path(output_dir) if output_dir else config.DATA_PROCESSED_DIR
    out_dir.mkdir(parents=True, exist_ok=True)

    df_raw = load_metadata(input_file)
    df_cleaned = clean_metadata(df_raw)
    df_parsed = parse_pathology_labels(df_cleaned)
    df_final = create_age_groups(df_parsed)

    # Save to CSV
    csv_out = out_dir / "cleaned_metadata.csv"
    # Format list as string representation for CSV
    df_to_csv = df_final.copy()
    df_to_csv["findings"] = df_to_csv["findings"].apply(lambda lst: "|".join(lst))
    df_to_csv.to_csv(csv_out, index=False)
    print(f"[Data Cleaning] Cleaned CSV written to: {csv_out}")

    # Save to Parquet for high-performance Big Data processing with PySpark
    parquet_out = out_dir / "cleaned_metadata.parquet"
    # PyArrow supports list types natively
    df_final.to_parquet(parquet_out, engine="pyarrow", index=False)
    print(f"[Data Cleaning] Cleaned Parquet written to: {parquet_out}")

    return df_final

if __name__ == "__main__":
    # Ensure sample data exists if raw NIH data is absent
    if not config.SAMPLE_METADATA_CSV.exists():
        from data.generate_sample_data import generate_nih_sample_dataset
        generate_nih_sample_dataset(config.DEMO_SAMPLE_SIZE)

    cleaned_df = run_cleaning_pipeline()
    print("\nSummary of Preprocessed Metadata:")
    print(cleaned_df[["image_id", "patient_id", "age", "gender", "view_position", "num_findings", "has_finding"]].head(10))
