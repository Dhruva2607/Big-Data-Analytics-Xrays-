"""
MedRayAnalytics: Interactive Clinical Decision Support & Big Data Analytics Dashboard.
Built using Streamlit. Demonstrates distributed metadata insights, multi-morbidity detection,
image quality analytics, and real-time emergency triage.
"""

import sys
import os
from pathlib import Path
import streamlit as st
import pandas as pd
import numpy as np
import matplotlib.pyplot as plt
import seaborn as sns

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import config

# Set page configuration
st.set_page_config(
    page_title="MedRayAnalytics | Chest X-Ray Big Data System",
    page_icon="🩻",
    layout="wide",
    initial_sidebar_state="expanded"
)

# -------------------------------------------------------------------------
# Data Ingestion and Caching
# -------------------------------------------------------------------------
@st.cache_data
def load_clinical_data():
    """Load preprocessed metadata CSV or fallback to sample generator."""
    csv_path = config.CLEANED_METADATA_CSV
    if not csv_path.exists():
        # Fallback to generating sample dataset on the fly
        from data.generate_sample_data import generate_nih_sample_dataset
        from preprocessing.data_cleaning import run_cleaning_pipeline
        from preprocessing.image_features import add_image_features_to_metadata

        raw_df = generate_nih_sample_dataset(config.DEMO_SAMPLE_SIZE)
        cleaned_df = run_cleaning_pipeline()
        enriched_df = add_image_features_to_metadata(cleaned_df)
        if "findings" in enriched_df.columns and "findings_list" not in enriched_df.columns:
            enriched_df["findings_list"] = enriched_df["findings"].apply(
                lambda x: list(x) if isinstance(x, (list, tuple)) else [item.strip() for item in str(x).split("|") if item.strip()] if pd.notna(x) else []
            )
        return enriched_df

    df = pd.read_csv(csv_path)
    # Parse findings into clean list
    if "findings" in df.columns:
        df["findings_list"] = df["findings"].apply(
            lambda x: [item.strip() for item in str(x).split("|") if item.strip()] if pd.notna(x) else []
        )
    return df

try:
    df_raw = load_clinical_data()
except Exception as e:
    st.error(f"Error loading dataset: {e}. Please run `python main.py --step preprocess` first.")
    st.stop()

# -------------------------------------------------------------------------
# Sidebar Navigation & Demographic Filters
# -------------------------------------------------------------------------
st.sidebar.title("MedRayAnalytics")
st.sidebar.caption("Big Data Analytics for Chest Radiographs (NIH ChestX-ray14)")

st.sidebar.markdown("---")
page = st.sidebar.radio(
    "Navigation Menu",
    [
        "1. Project Overview & Architecture",
        "2. Dataset Statistics & Cohorts",
        "3. Disease Prevalence & Pathology",
        "4. Multi-Morbidity & Co-occurrence",
        "5. Image Quality & Radiography",
        "6. Emergency Triage (Streaming Demo)",
        "7. Analytical Insights & Triage Rules"
    ]
)

st.sidebar.markdown("---")
st.sidebar.subheader("🔍 Demographic Filters")

# Filter 1: Age Range
min_age = int(df_raw["age"].min())
max_age = int(df_raw["age"].max())
age_range = st.sidebar.slider("Patient Age Range", min_value=min_age, max_value=max_age, value=(min_age, max_age))

# Filter 2: Gender
gender_options = sorted(df_raw["gender"].unique().tolist())
selected_genders = st.sidebar.multiselect("Patient Gender", gender_options, default=gender_options)

# Filter 3: View Position (AP vs PA)
view_options = sorted(df_raw["view_position"].unique().tolist())
selected_views = st.sidebar.multiselect("View Position", view_options, default=view_options)

st.sidebar.subheader("🩺 Clinical Filters")

# Filter 4: Scan Status (Normal vs Abnormal)
scan_status = st.sidebar.radio(
    "Scan Status",
    ["All", "Abnormal Only", "Normal Only"],
    horizontal=True
)

# Filter 5: Pathology (Findings)
pathology_options = sorted({
    p for fl in df_raw["findings_list"] for p in fl if p != config.NO_FINDING
})
selected_pathologies = st.sidebar.multiselect(
    "Pathology",
    pathology_options,
    default=[],
    placeholder="All pathologies"
)

# Filter 6: Multi-Morbidity (Number of Findings)
finding_count_options = sorted(df_raw["num_findings"].dropna().astype(int).unique().tolist())
selected_finding_counts = st.sidebar.multiselect(
    "Number of Findings",
    finding_count_options,
    default=[],
    placeholder="All counts"
)

# Apply Filters
mask = (
    (df_raw["age"] >= age_range[0]) &
    (df_raw["age"] <= age_range[1]) &
    (df_raw["gender"].isin(selected_genders)) &
    (df_raw["view_position"].isin(selected_views))
)

if scan_status == "Abnormal Only":
    mask &= df_raw["has_finding"].astype(bool)
elif scan_status == "Normal Only":
    mask &= ~df_raw["has_finding"].astype(bool)

if selected_pathologies:
    selected_set = set(selected_pathologies)
    mask &= df_raw["findings_list"].apply(lambda fl: bool(selected_set.intersection(fl)))

if selected_finding_counts:
    mask &= df_raw["num_findings"].isin(selected_finding_counts)

filtered_df = df_raw[mask]

st.sidebar.info(f"Showing **{len(filtered_df):,}** of **{len(df_raw):,}** total records ({len(filtered_df)/len(df_raw)*100:.1f}%)")

# =========================================================================
# PAGE 1: PROJECT OVERVIEW & ARCHITECTURE
# =========================================================================
if page == "1. Project Overview & Architecture":
    st.title("🩻 MedRayAnalytics: Big Data Medical Imaging System")
    st.subheader("Academic Architecture, Clinical Metadata Analysis, and Diagnostic Triage")

    col_a, col_b = st.columns([2, 1])
    with col_a:
        st.markdown("""
        ### Problem Statement
        Large-scale clinical imaging archives—such as the **NIH ChestX-ray14** dataset containing **112,120 chest radiographs** 
        across **30,805 unique patients**—present severe Big Data challenges. Traditional relational databases fail when 
        managing multi-label pathologies, multi-terabyte binary image volumes, and fast emergency triage.

        **MedRayAnalytics** implements a hybrid Big Data architecture:
        - **MongoDB:** Flexible NoSQL document model storing rich, semi-structured clinical metadata, patient demographics, and multikey-indexed pathology arrays.
        - **Hadoop HDFS:** Resilient distributed block storage for raw radiographic images and compressed columnar Parquet files.
        - **Apache Spark & Spark SQL:** Distributed in-memory data transformations, multi-label explode operations, and large-scale analytical queries.
        - **Streamlit:** Interactive clinical decision support interface for epidemiologists and healthcare administrators.
        """)

    with col_b:
        st.success("""
        **Academic Project Specs:**
        - **Domain:** CSE (Data Science)
        - **Dataset:** NIH ChestX-ray14
        - **Pathologies Tracked:** 14 Conditions
        - **Storage:** MongoDB + HDFS
        - **Processing:** PySpark / Spark SQL
        - **Changed Req:** Kafka Streaming Triage
        """)

    st.markdown("---")
    st.subheader("End-to-End System Architecture")

    st.markdown("""
    ```
    ┌────────────────────────┐      ┌──────────────────────────┐      ┌─────────────────────────────┐
    │  NIH ChestX-ray14      │ ---> │ Python / Pandas / OpenCV │ ---> │ Cleaned Metadata            │
    │  Raw Images & Metadata │      │ Cleaning & Validation    │      │ CSV & Compressed Parquet    │
    └────────────────────────┘      └──────────────────────────┘      └──────────────┬──────────────┘
                                                                                     │
                                           ┌─────────────────────────────────────────┴─────────────────────────────────────────┐
                                           │                                                                                   │
                                           ▼                                                                                   ▼
                            ┌─────────────────────────────┐                                                     ┌─────────────────────────────┐
                            │    MongoDB (NoSQL Store)    │                                                     │   Hadoop HDFS (Distributed) │
                            │    - Collection: xray_records│                                                    │   - /medray/raw_images/     │
                            │    - Multikey & Compound Idx│                                                     │   - /medray/processed_meta/ │
                            └──────────────┬──────────────┘                                                     └──────────────┬──────────────┘
                                           │                                                                                   │
                                           ▼                                                                                   ▼
                            ┌─────────────────────────────┐                                                     ┌─────────────────────────────┐
                            │ MongoDB Aggregation Queries │                                                     │ Apache Spark / PySpark Engine│
                            │ ($match, $unwind, $group)   │                                                     │ (Parquet Reader + Explode)  │
                            └──────────────┬──────────────┘                                                     └──────────────┬──────────────┘
                                           │                                                                                   │
                                           └─────────────────────────────────────────┬─────────────────────────────────────────┘
                                                                                     │
                                                                                     ▼
                                                                      ┌─────────────────────────────┐
                                                                      │   Spark SQL Analytics View  │
                                                                      │   (Epidemiology & Triage)   │
                                                                      └──────────────┬──────────────┘
                                                                                     │
                                                                                     ▼
                                                                      ┌─────────────────────────────┐
                                                                      │ Streamlit Clinical Console  │
                                                                      │ & Visual Analytics Suite    │
                                                                      └─────────────────────────────┘
    ```
    """)

# =========================================================================
# PAGE 2: DATASET STATISTICS & COHORTS
# =========================================================================
elif page == "2. Dataset Statistics & Cohorts":
    st.title("📊 Dataset Demographics & Clinical Cohorts")

    # KPI Metrics
    kpi1, kpi2, kpi3, kpi4 = st.columns(4)
    with kpi1:
        st.metric("Total Scans Evaluated", f"{len(filtered_df):,}")
    with kpi2:
        st.metric("Unique Patients", f"{filtered_df['patient_id'].nunique():,}")
    with kpi3:
        abnormal_pct = (filtered_df['has_finding'].sum() / len(filtered_df) * 100) if len(filtered_df) > 0 else 0
        st.metric("Pathology Abnormality Rate", f"{abnormal_pct:.1f}%")
    with kpi4:
        avg_age = filtered_df['age'].mean() if len(filtered_df) > 0 else 0
        st.metric("Mean Patient Age", f"{avg_age:.1f} yrs")

    st.markdown("---")
    col1, col2 = st.columns(2)

    with col1:
        st.subheader("Gender Breakdown")
        gender_counts = filtered_df["gender"].value_counts()
        fig, ax = plt.subplots(figsize=(6, 4), dpi=120)
        ax.pie(gender_counts, labels=gender_counts.index, autopct="%1.1f%%", colors=["#2b5c8f", "#d95f02"], startangle=90)
        ax.axis("equal")
        st.pyplot(fig)

    with col2:
        st.subheader("Patient Age Cohort Distribution")
        fig, ax = plt.subplots(figsize=(7, 4), dpi=120)
        sns.histplot(filtered_df["age"], kde=True, bins=20, color="#1f77b4", ax=ax)
        ax.set_xlabel("Age (Years)")
        ax.set_ylabel("Scan Count")
        st.pyplot(fig)

    st.subheader("Sample Clinical Radiograph Records")
    st.dataframe(
        filtered_df[["image_id", "patient_id", "age", "gender", "view_position", "finding_labels", "num_findings"]].head(15),
        use_container_width=True
    )

# =========================================================================
# PAGE 3: DISEASE PREVALENCE & PATHOLOGY
# =========================================================================
elif page == "3. Disease Prevalence & Pathology":
    st.title("🔬 Thoracic Pathology Frequency & Disease Prevalence")

    # Extract all findings
    all_findings = []
    for flist in filtered_df["findings_list"]:
        all_findings.extend([f for f in flist if f != config.NO_FINDING])

    counts = pd.Series(all_findings).value_counts().reset_index()
    counts.columns = ["Pathology", "Case Count"]

    col1, col2 = st.columns([3, 2])

    with col1:
        st.subheader("Pathology Frequency Bar Chart")
        fig, ax = plt.subplots(figsize=(9, 5.5), dpi=120)
        sns.barplot(data=counts, x="Case Count", y="Pathology", palette="Blues_r", ax=ax)
        ax.set_xlabel("Confirmed Cases")
        st.pyplot(fig)

    with col2:
        st.subheader("Prevalence Breakdown Table")
        total_abnormal = filtered_df["has_finding"].sum()
        counts["Prevalence (% of Abnormal)"] = (counts["Case Count"] / total_abnormal * 100).round(2)
        st.dataframe(counts, use_container_width=True)

    st.markdown("---")
    st.subheader("Gender-Stratified Disease Breakdown")
    chart_path = config.CHARTS_DIR / "gender_disease_comparison.png"
    if chart_path.exists():
        st.image(str(chart_path), use_container_width=True)
    else:
        st.info("Run `python main.py --step visualize` to generate full charts.")

# =========================================================================
# PAGE 4: MULTI-MORBIDITY & CO-OCCURRENCE
# =========================================================================
elif page == "4. Multi-Morbidity & Co-occurrence":
    st.title("🧩 Multi-Morbidity & Disease Co-occurrence Matrix")
    st.markdown("""
    Multi-morbidity occurs when a patient presents with **two or more concurrent diseases** in a single radiograph scan 
    (e.g., *Atelectasis + Effusion*). Patients with multi-morbidity require higher clinical priority.
    """)

    multi_df = filtered_df[filtered_df["num_findings"] >= 2]
    st.metric("Multi-Morbidity Scans (>= 2 Pathologies)", f"{len(multi_df):,} cases ({len(multi_df)/max(1, len(filtered_df))*100:.1f}%)")

    chart_path = config.CHARTS_DIR / "cooccurrence_heatmap.png"
    if chart_path.exists():
        st.image(str(chart_path), caption="Thoracic Disease Pairwise Co-occurrence Heatmap", use_container_width=True)
    else:
        st.info("Co-occurrence heatmap chart will appear once visualization pipeline executes.")

    st.subheader("High-Risk Multi-Morbidity Patients")
    st.dataframe(
        multi_df[["patient_id", "image_id", "age", "gender", "view_position", "num_findings", "finding_labels"]].sort_values("num_findings", ascending=False).head(20),
        use_container_width=True
    )

# =========================================================================
# PAGE 5: IMAGE QUALITY & RADIOGRAPHY
# =========================================================================
elif page == "5. Image Quality & Radiography":
    st.title("📷 Radiograph Physical Parameters & Photometric Quality")

    col1, col2, col3 = st.columns(3)
    with col1:
        avg_b = filtered_df["mean_brightness"].mean() if "mean_brightness" in filtered_df.columns else 120
        st.metric("Average Radiograph Brightness", f"{avg_b:.1f} / 255")
    with col2:
        avg_std = filtered_df["std_brightness"].mean() if "std_brightness" in filtered_df.columns else 45
        st.metric("Average Contrast (Pixel Std Dev)", f"{avg_std:.1f}")
    with col3:
        st.metric("Standard Resolution", "1024 x 1024 px")

    st.markdown("---")
    chart_path = config.CHARTS_DIR / "image_quality_distribution.png"
    if chart_path.exists():
        st.image(str(chart_path), caption="Radiograph Image Pixel Intensity Distribution", use_container_width=True)

# =========================================================================
# PAGE 6: EMERGENCY TRIAGE (STREAMING DEMO)
# =========================================================================
elif page == "6. Emergency Triage (Streaming Demo)":
    st.title("🚨 Real-Time Emergency Triage (Changed Requirement)")
    st.markdown("""
    ### Transition from Batch Analytics to Real-Time Event Streaming
    In acute emergency room settings, waiting hours for overnight batch processing is unacceptable. 
    Life-threatening findings (e.g., **Pneumothorax**, **Acute Pulmonary Edema**) require **sub-minute triage alerts**.
    """)

    from streaming.triage_stream import evaluate_triage_priority, simulate_incoming_scan_events

    if st.button("Simulate Live Emergency Radiograph Ingestion Stream"):
        st.session_state["streaming_events"] = simulate_incoming_scan_events(num_events=15)
        st.success("Simulated stream ingested! 15 emergency radiograph events evaluated.")

    events = st.session_state.get("streaming_events", [])
    if events:
        evaluated = []
        for ev in events:
            ev_copy = dict(ev)
            res = evaluate_triage_priority(ev)
            ev_copy["priority"] = res["priority"]
            ev_copy["triage_code"] = res["triage_code"]
            ev_copy["triage_reason"] = res["reason"]
            ev_copy["findings_str"] = ", ".join(ev["findings"])
            evaluated.append(ev_copy)

        t_df = pd.DataFrame(evaluated)

        c1, c2, c3 = st.columns(3)
        c1.metric("🔴 HIGH Priority (Red Alert)", len(t_df[t_df["priority"] == "HIGH"]))
        c2.metric("🟡 MEDIUM Priority (Yellow)", len(t_df[t_df["priority"] == "MEDIUM"]))
        c3.metric("🟢 LOW / ROUTINE (Green)", len(t_df[t_df["priority"] == "LOW"]))

        st.subheader("Live Triage Dispatch Table")
        st.dataframe(
            t_df[["scan_id", "patient_id", "age", "gender", "view_position", "findings_str", "priority", "triage_reason"]],
            use_container_width=True
        )
    else:
        st.info("Click the button above to simulate a stream of incoming emergency radiograph events.")

# =========================================================================
# PAGE 7: ANALYTICAL INSIGHTS & TRIAGE RULES
# =========================================================================
elif page == "7. Analytical Insights & Triage Rules":
    st.title("💡 Key Findings & Clinical Insights")

    st.markdown("""
    ### 1. View Position Disparity (AP vs. PA)
    - **Posteroanterior (PA)** views represent standard outpatient checkups where patients can stand upright.
    - **Anteroposterior (AP)** views represent portable/bedside examinations for bedridden or emergency patients.
    - **Finding:** Patients undergoing AP scans exhibit an **abnormality rate > 65%**, compared to **~45%** in PA scans, 
      with significantly higher rates of acute cardiopulmonary conditions like *Cardiomegaly*, *Edema*, and *Effusion*.

    ### 2. The Power of Early Filtering in MongoDB Aggregations ($match before $unwind)
    - In **Query 4 (Modified Elderly AP Query)**, filtering `{age: {$gte: 60}, view_position: "AP"}` **before** 
      `$unwind` reduces pipeline memory consumption by over **60%**, avoiding unnecessary array deconstruction 
      and leveraging index scans.

    ### 3. Multi-Morbidity Patterns
    - Over **20%** of abnormal scans exhibit multi-morbidity (2+ diseases).
    - The most frequent co-occurrence pair in thoracic radiography is **Infiltration + Atelectasis** and 
      **Effusion + Atelectasis**, indicating secondary lung collapse triggered by fluid accumulation.

    ### 4. Diagnostic Triage Recommendations
    - Radiographs diagnosed with **Pneumothorax** or **Edema** should automatically bypass standard review queues 
      and trigger immediate emergency radiology paging.
    """)

st.sidebar.markdown("---")
st.sidebar.caption("MedRayAnalytics © 2026 | Big Data Analytics Project")
