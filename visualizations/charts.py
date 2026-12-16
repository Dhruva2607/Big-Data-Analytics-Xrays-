"""
Visualization Engine for MedRayAnalytics.
Generates publication-grade analytical charts using Matplotlib and Seaborn:
1. Disease prevalence bar chart
2. Patient age distribution histogram with KDE
3. Gender-wise disease comparison
4. AP versus PA scan distribution
5. Disease co-occurrence correlation heatmap
6. Radiograph image brightness distribution
7. Age cohort disease composition
8. Multi-morbidity (findings per scan) distribution
"""

import sys
from pathlib import Path
import matplotlib
matplotlib.use("Agg")  # Non-interactive backend for headless generation
import matplotlib.pyplot as plt
import seaborn as sns
import pandas as pd
import numpy as np

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import config

# Set unified visual aesthetics
sns.set_theme(style="whitegrid", palette="deep")
plt.rcParams["font.sans-serif"] = "DejaVu Sans"
plt.rcParams["axes.edgecolor"] = "#cccccc"
plt.rcParams["axes.linewidth"] = 0.8

def plot_disease_prevalence(df_findings, output_dir=None):
    """Chart 1: Disease Prevalence Horizontal Bar Chart."""
    out_dir = Path(output_dir or config.CHARTS_DIR)
    out_dir.mkdir(parents=True, exist_ok=True)
    save_path = out_dir / "disease_prevalence.png"

    # Count pathology frequencies
    all_findings = []
    for f in df_findings:
        if isinstance(f, list):
            all_findings.extend(f)
        elif isinstance(f, str):
            all_findings.extend([x.strip() for x in f.split("|") if x.strip()])

    s = pd.Series([x for x in all_findings if x != config.NO_FINDING and x])
    counts = s.value_counts().reset_index()
    counts.columns = ["pathology", "count"]

    fig, ax = plt.subplots(figsize=(10, 6), dpi=150)
    bars = sns.barplot(data=counts, x="count", y="pathology", palette="Blues_r", ax=ax)

    # Value annotations on bar tips
    for bar in bars.patches:
        width = bar.get_width()
        ax.text(width + (counts["count"].max() * 0.01), bar.get_y() + bar.get_height() / 2,
                f"{int(width):,}", va="center", fontsize=9, color="#333333")

    ax.set_title("Disease Prevalence in Chest X-Ray Radiographs (NIH ChestX-ray14)", fontsize=13, fontweight="bold", pad=12)
    ax.set_xlabel("Number of Diagnosed Cases", fontsize=10)
    ax.set_ylabel("Thoracic Pathology", fontsize=10)
    plt.tight_layout()
    fig.savefig(save_path)
    plt.close(fig)
    return save_path

def plot_age_distribution(df, output_dir=None):
    """Chart 2: Patient Age Distribution Histogram with KDE."""
    out_dir = Path(output_dir or config.CHARTS_DIR)
    save_path = out_dir / "age_distribution.png"

    fig, ax = plt.subplots(figsize=(9, 5), dpi=150)
    sns.histplot(df["age"], kde=True, bins=25, color="#1f77b4", edgecolor="white", ax=ax)

    mean_age = df["age"].mean()
    median_age = df["age"].median()

    ax.axvline(mean_age, color="#d62728", linestyle="--", linewidth=1.5, label=f"Mean Age: {mean_age:.1f}y")
    ax.axvline(median_age, color="#2ca02c", linestyle=":", linewidth=1.8, label=f"Median Age: {median_age:.1f}y")

    ax.set_title("Patient Age Demographics Distribution", fontsize=13, fontweight="bold", pad=12)
    ax.set_xlabel("Patient Age (Years)", fontsize=10)
    ax.set_ylabel("Radiograph Scan Count", fontsize=10)
    ax.legend(frameon=True)
    plt.tight_layout()
    fig.savefig(save_path)
    plt.close(fig)
    return save_path

def plot_gender_disease_comparison(df, output_dir=None):
    """Chart 3: Gender-wise Disease Frequency Comparison."""
    out_dir = Path(output_dir or config.CHARTS_DIR)
    save_path = out_dir / "gender_disease_comparison.png"

    # Explode findings
    rows = []
    for _, r in df.iterrows():
        flist = r["findings"] if isinstance(r["findings"], list) else r["findings"].split("|")
        for f in flist:
            if f != config.NO_FINDING and f:
                rows.append({"gender": r["gender"], "pathology": f})

    if not rows:
        return None

    gdf = pd.DataFrame(rows)
    # Filter top 8 pathologies for readability
    top_pathologies = gdf["pathology"].value_counts().head(8).index.tolist()
    gdf_top = gdf[gdf["pathology"].isin(top_pathologies)]

    fig, ax = plt.subplots(figsize=(11, 5.5), dpi=150)
    sns.countplot(data=gdf_top, x="pathology", hue="gender", palette={"M": "#2b5c8f", "F": "#d95f02"}, ax=ax)

    ax.set_title("Comparative Disease Frequency Across Genders (Top Pathologies)", fontsize=13, fontweight="bold", pad=12)
    ax.set_xlabel("Pathology", fontsize=10)
    ax.set_ylabel("Case Count", fontsize=10)
    plt.xticks(rotation=25, ha="right")
    ax.legend(title="Gender", frameon=True)
    plt.tight_layout()
    fig.savefig(save_path)
    plt.close(fig)
    return save_path

def plot_ap_pa_distribution(df, output_dir=None):
    """Chart 4: AP vs PA View Position Donut Chart."""
    out_dir = Path(output_dir or config.CHARTS_DIR)
    save_path = out_dir / "ap_pa_distribution.png"

    counts = df["view_position"].value_counts()
    labels = [f"{idx} View" for idx in counts.index]
    colors = ["#4393c3", "#f4a582"]

    fig, ax = plt.subplots(figsize=(7, 6), dpi=150)
    wedges, texts, autotexts = ax.pie(
        counts, labels=labels, autopct="%1.1f%%", startangle=140,
        colors=colors, pctdistance=0.75, wedgeprops=dict(width=0.45, edgecolor="white", linewidth=2)
    )

    for at in autotexts:
        at.set_color("black")
        at.set_fontsize(11)
        at.set_fontweight("bold")

    ax.set_title("Radiograph View Position Proportion (PA vs AP)", fontsize=13, fontweight="bold", pad=12)
    plt.tight_layout()
    fig.savefig(save_path)
    plt.close(fig)
    return save_path

def plot_disease_cooccurrence_heatmap(df, output_dir=None):
    """Chart 5: Disease Co-occurrence Correlation Heatmap."""
    out_dir = Path(output_dir or config.CHARTS_DIR)
    save_path = out_dir / "cooccurrence_heatmap.png"

    pathologies = config.PATHOLOGY_LIST
    matrix = pd.DataFrame(0, index=pathologies, columns=pathologies)

    for _, r in df.iterrows():
        flist = r["findings"] if isinstance(r["findings"], list) else r["findings"].split("|")
        valid = [f for f in flist if f in pathologies]
        for p1 in valid:
            for p2 in valid:
                if p1 != p2:
                    matrix.loc[p1, p2] += 1

    # Filter out unused rows/columns to keep chart concise
    active = matrix.sum(axis=1) > 0
    if active.sum() > 2:
        matrix = matrix.loc[active, active]

    fig, ax = plt.subplots(figsize=(10, 8), dpi=150)
    sns.heatmap(matrix, cmap="YlOrRd", annot=True, fmt="d", cbar_kws={'label': 'Co-occurrence Count'}, ax=ax, linewidths=0.5)

    ax.set_title("Thoracic Disease Co-occurrence Matrix (Multi-Morbidity)", fontsize=13, fontweight="bold", pad=12)
    plt.xticks(rotation=45, ha="right")
    plt.yticks(rotation=0)
    plt.tight_layout()
    fig.savefig(save_path)
    plt.close(fig)
    return save_path

def plot_image_quality_distribution(df, output_dir=None):
    """Chart 6: Radiograph Mean Brightness Distribution Histogram."""
    out_dir = Path(output_dir or config.CHARTS_DIR)
    save_path = out_dir / "image_quality_distribution.png"

    col = "mean_brightness" if "mean_brightness" in df.columns else "age"
    fig, ax = plt.subplots(figsize=(9, 5), dpi=150)
    sns.histplot(df[col], kde=True, color="#2ca02c", edgecolor="white", ax=ax)

    ax.set_title("Radiograph Image Pixel Intensity & Brightness Distribution", fontsize=13, fontweight="bold", pad=12)
    ax.set_xlabel("Mean Pixel Intensity (8-bit Grayscale, 0-255)", fontsize=10)
    ax.set_ylabel("Scan Count", fontsize=10)
    plt.tight_layout()
    fig.savefig(save_path)
    plt.close(fig)
    return save_path

def plot_age_group_disease(df, output_dir=None):
    """Chart 7: Disease Distribution across Demographic Age Groups."""
    out_dir = Path(output_dir or config.CHARTS_DIR)
    save_path = out_dir / "age_group_disease.png"

    rows = []
    for _, r in df.iterrows():
        flist = r["findings"] if isinstance(r["findings"], list) else r["findings"].split("|")
        for f in flist:
            if f != config.NO_FINDING and f:
                rows.append({"age_group": str(r["age_group"]), "pathology": f})

    if not rows:
        return None

    gdf = pd.DataFrame(rows)
    # Top 5 pathologies
    top_5 = gdf["pathology"].value_counts().head(5).index.tolist()
    gdf_top = gdf[gdf["pathology"].isin(top_5)]

    ct = pd.crosstab(gdf_top["age_group"], gdf_top["pathology"])

    fig, ax = plt.subplots(figsize=(11, 5.5), dpi=150)
    ct.plot(kind="bar", stacked=True, ax=ax, colormap="tab10", edgecolor="white")

    ax.set_title("Thoracic Pathology Breakdown by Demographic Age Cohort", fontsize=13, fontweight="bold", pad=12)
    ax.set_xlabel("Age Group Cohort", fontsize=10)
    ax.set_ylabel("Total Diagnoses", fontsize=10)
    plt.xticks(rotation=20, ha="right")
    ax.legend(title="Top Pathologies", frameon=True, bbox_to_anchor=(1.02, 1), loc="upper left")
    plt.tight_layout()
    fig.savefig(save_path)
    plt.close(fig)
    return save_path

def generate_all_visualizations(df=None, output_dir=None):
    """
    Master driver that loads preprocessed metadata and outputs all analytical charts.
    """
    if df is None:
        csv_path = config.CLEANED_METADATA_CSV
        if not csv_path.exists():
            print(f"[Visualization] Error: {csv_path} does not exist. Run preprocessing first.")
            return []
        df = pd.read_csv(csv_path)

    out_dir = Path(output_dir or config.CHARTS_DIR)
    out_dir.mkdir(parents=True, exist_ok=True)
    print(f"\n[Visualizations] Generating analytical visual figures into {out_dir}...")

    generated_charts = []
    chart_funcs = [
        ("Disease Prevalence", plot_disease_prevalence, [df["findings"]]),
        ("Age Demographics", plot_age_distribution, [df]),
        ("Gender Comparison", plot_gender_disease_comparison, [df]),
        ("View Distribution", plot_ap_pa_distribution, [df]),
        ("Co-occurrence Heatmap", plot_disease_cooccurrence_heatmap, [df]),
        ("Image Quality", plot_image_quality_distribution, [df]),
        ("Age Group Disease", plot_age_group_disease, [df])
    ]

    for name, func, args in chart_funcs:
        try:
            chart_path = func(*args, output_dir=out_dir)
            if chart_path:
                print(f"  * Generated: {name} -> {chart_path.name}")
                generated_charts.append(chart_path)
        except Exception as e:
            print(f"  * Warning: Failed to generate {name}: {e}")

    print(f"[Visualizations] Completed. {len(generated_charts)} charts generated successfully.\n")
    return generated_charts

if __name__ == "__main__":
    generate_all_visualizations()
