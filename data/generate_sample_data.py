"""
Generate realistic sample data mirroring the NIH ChestX-ray14 dataset.
Creates:
1. data/sample/sample_metadata.csv (1,000 records adhering to Data_Entry_2017.csv schema)
2. data/sample/images/*.png (Sample 64x64 synthetic X-ray grayscale images for feature extraction)
"""

import sys
from pathlib import Path
import numpy as np
import pandas as pd
from PIL import Image

# Add project root to sys.path
PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import config

def generate_nih_sample_dataset(num_records=1000, random_seed=42):
    """
    Generate synthetic records strictly following NIH ChestX-ray14 Data_Entry_2017.csv format:
    Columns:
    - Image Index
    - Finding Labels
    - Follow-up #
    - Patient ID
    - Patient Age
    - Patient Gender
    - View Position
    - OriginalImage[Width]
    - OriginalImage[Height]
    - OriginalImagePixelSpacing[x]
    - OriginalImagePixelSpacing[y]
    """
    np.random.seed(random_seed)
    print(f"[Sample Generator] Generating {num_records} synthetic NIH ChestX-ray14 records...")

    # Realistic Patient pool (approx 320 unique patients to simulate repeat follow-up visits)
    num_patients = max(50, int(num_records * 0.32))
    patient_ids = [f"{i:05d}" for i in range(1, num_patients + 1)]

    # Weights matching epidemiological distributions from NIH publication
    # ~53% No Finding, ~47% Disease
    pathologies = config.PATHOLOGY_LIST
    # Infiltration, Effusion, Atelectasis have highest prevalence
    pathology_weights = [
        0.11,  # Atelectasis
        0.06,  # Cardiomegaly
        0.05,  # Consolidation
        0.03,  # Edema
        0.13,  # Effusion
        0.03,  # Emphysema
        0.02,  # Fibrosis
        0.01,  # Hernia
        0.19,  # Infiltration
        0.06,  # Mass
        0.07,  # Nodule
        0.04,  # Pleural_Thickening
        0.02,  # Pneumonia
        0.08   # Pneumothorax
    ]
    pathology_weights = np.array(pathology_weights) / sum(pathology_weights)

    records = []
    patient_followups = {}
    for idx in range(1, num_records + 1):
        # Pick patient and assign sequential follow-up number to guarantee unique image_id
        p_id = np.random.choice(patient_ids)
        followup = patient_followups.get(p_id, 0)
        patient_followups[p_id] = followup + 1
        image_index = f"{p_id}_{followup:03d}.png"

        # Demographics
        # Normal distribution centered around 54, std dev 16
        age = int(np.clip(np.random.normal(54, 16), 1, 98))
        gender = np.random.choice(["M", "F"], p=[0.56, 0.44])

        # View position: PA is dominant in standard radiography, AP common for bedside/elderly
        if age >= 65:
            view_position = np.random.choice(["PA", "AP"], p=[0.50, 0.50])
        else:
            view_position = np.random.choice(["PA", "AP"], p=[0.72, 0.28])

        # Findings
        is_normal = np.random.rand() < 0.52
        if is_normal:
            finding_labels = config.NO_FINDING
        else:
            # 1 to 3 co-occurring pathologies
            k = np.random.choice([1, 2, 3], p=[0.68, 0.24, 0.08])
            chosen = np.random.choice(pathologies, size=k, replace=False, p=pathology_weights)
            finding_labels = "|".join(sorted(chosen))

        # Image properties
        res_choice = np.random.choice([1024, 2048, 512], p=[0.85, 0.10, 0.05])
        width = res_choice
        height = res_choice
        spacing = round(float(np.random.uniform(0.14, 0.17)), 4)

        records.append({
            "Image Index": image_index,
            "Finding Labels": finding_labels,
            "Follow-up #": followup,
            "Patient ID": p_id,
            "Patient Age": age,
            "Patient Gender": gender,
            "View Position": view_position,
            "OriginalImage[Width]": width,
            "OriginalImage[Height]": height,
            "OriginalImagePixelSpacing[x]": spacing,
            "OriginalImagePixelSpacing[y]": spacing
        })

    df = pd.DataFrame(records)
    # Save to sample metadata CSV
    config.SAMPLE_METADATA_CSV.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(config.SAMPLE_METADATA_CSV, index=False)
    print(f"[Sample Generator] Saved metadata to: {config.SAMPLE_METADATA_CSV}")
    print(f"  - Total records: {len(df)}")
    print(f"  - Unique patients: {df['Patient ID'].nunique()}")
    print(f"  - Gender distribution: {dict(df['Patient Gender'].value_counts())}")
    print(f"  - View distribution: {dict(df['View Position'].value_counts())}")
    return df

def generate_sample_xray_images(metadata_df, count=30):
    """
    Generate small synthetic grayscale image files simulating chest X-ray radiographs.
    Used for image dimension and brightness extraction verification.
    """
    config.SAMPLE_IMAGES_DIR.mkdir(parents=True, exist_ok=True)
    print(f"[Sample Generator] Generating {count} synthetic X-ray image files in {config.SAMPLE_IMAGES_DIR}...")

    # Pick the first 'count' image indices from dataframe
    image_names = metadata_df["Image Index"].head(count).tolist()

    for idx, name in enumerate(image_names):
        # Create a 64x64 synthetic radiograph-like gradient
        x = np.linspace(-1, 1, 64)
        y = np.linspace(-1, 1, 64)
        xx, yy = np.meshgrid(x, y)
        
        # Rib cage & lung cavity simulation (elliptical shadows)
        radius = np.sqrt(xx**2 + yy**2)
        base = np.exp(-radius**2 * 1.5) * 160
        noise = np.random.normal(30, 10, (64, 64))
        img_array = np.clip(base + noise + np.random.randint(-15, 25), 0, 255).astype(np.uint8)

        img = Image.fromarray(img_array, mode="L")
        img_path = config.SAMPLE_IMAGES_DIR / name
        img.save(img_path)

    print(f"[Sample Generator] Generated {count} synthetic test images successfully.")

if __name__ == "__main__":
    df = generate_nih_sample_dataset(config.DEMO_SAMPLE_SIZE)
    generate_sample_xray_images(df, count=30)
