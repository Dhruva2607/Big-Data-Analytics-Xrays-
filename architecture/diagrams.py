"""
Architecture & Data Flow Diagram Generator.
Renders professional architecture, data pipeline, and streaming workflow diagrams
using Matplotlib and saves them to the architecture/ directory.
"""

import sys
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as patches

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import config

def draw_system_architecture(output_path=None):
    """Render overall End-to-End System Architecture diagram."""
    save_path = output_path or (config.ARCHITECTURE_DIR / "system_architecture.png")

    fig, ax = plt.subplots(figsize=(14, 8), dpi=150)
    ax.set_xlim(0, 14)
    ax.set_ylim(0, 9)
    ax.axis("off")

    # Title
    ax.text(7, 8.5, "MedRayAnalytics: End-to-End System Architecture",
            ha="center", va="center", fontsize=15, fontweight="bold", color="#1a237e")

    def draw_box(x, y, w, h, title, subtitle, color, text_color="white"):
        rect = patches.FancyBboxPatch(
            (x, y), w, h, boxstyle="round,pad=0.2",
            facecolor=color, edgecolor="#333333", linewidth=1.2
        )
        ax.add_patch(rect)
        ax.text(x + w/2, y + h/2 + 0.15, title, ha="center", va="center",
                fontsize=10, fontweight="bold", color=text_color)
        ax.text(x + w/2, y + h/2 - 0.25, subtitle, ha="center", va="center",
                fontsize=8, color=text_color)

    def draw_arrow(x1, y1, x2, y2, label=""):
        arrow = patches.FancyArrowPatch(
            (x1, y1), (x2, y2),
            arrowstyle="-|>", mutation_scale=15, color="#424242", linewidth=1.5
        )
        ax.add_patch(arrow)
        if label:
            ax.text((x1 + x2)/2, (y1 + y2)/2 + 0.15, label,
                    ha="center", va="bottom", fontsize=7.5, color="#212121")

    # Layer 1: Ingestion
    draw_box(0.5, 6.2, 3.2, 1.2, "NIH ChestX-ray14", "112,120 Scans (42GB)\nData_Entry_2017.csv", "#1565C0")
    draw_arrow(3.9, 6.8, 5.0, 6.8, "Raw Metadata")

    # Layer 2: Preprocessing
    draw_box(5.0, 6.2, 3.8, 1.2, "Data Preprocessing", "Pandas, NumPy, Pillow\nValidation & Feature Extract", "#0288D1")
    draw_arrow(8.8, 6.8, 9.8, 6.8, "Cleaned Parquet/CSV")

    # Layer 3: Storage
    draw_box(9.8, 6.2, 3.7, 1.2, "Cleaned Metadata Store", "Parquet (Columnar)\n& Clean Tabular CSV", "#0097A7")

    # Fork to HDFS and MongoDB
    draw_arrow(11.6, 6.0, 11.6, 4.8, "Ingest Metadata")
    draw_arrow(6.9, 6.0, 3.5, 4.8, "Store Metadata")

    # Layer 4: Hybrid Storage
    draw_box(1.5, 3.6, 4.0, 1.2, "MongoDB (NoSQL)", "Collection: xray_records\nMultikey & Compound Idx", "#2E7D32")
    draw_box(9.5, 3.6, 4.0, 1.2, "Hadoop HDFS (Distributed)", "/medray/raw_images/\n/medray/processed_meta/", "#EF6C00")

    # Arrow from HDFS to Spark
    draw_arrow(11.5, 3.4, 11.5, 2.4, "Read Parquet")

    # Arrow from Mongo to Mongo Aggregation
    draw_arrow(3.5, 3.4, 3.5, 2.4, "Aggregation")

    # Layer 5: Processing
    draw_box(1.5, 1.2, 4.0, 1.2, "MongoDB Analytics", "Queries 1-5 ($unwind,\n$match, $group, $sort)", "#388E3C")
    draw_box(9.5, 1.2, 4.0, 1.2, "Apache Spark / PySpark", "Spark SQL Catalog Views\nDistributed Transformations", "#E65100")

    # Merge into Visualisation and Dashboard
    draw_arrow(5.7, 1.8, 6.8, 1.8)
    draw_arrow(9.3, 1.8, 8.2, 1.8)

    draw_box(6.0, 1.0, 2.5, 1.6, "Streamlit Console", "Interactive Analytics\n& Clinical Triage UI", "#6A1B9A")

    plt.tight_layout()
    fig.savefig(save_path)
    plt.close(fig)
    print(f"[Architecture] System Architecture diagram saved to: {save_path}")
    return save_path

def draw_streaming_triage_diagram(output_path=None):
    """Render Real-Time Triage Streaming Workflow diagram."""
    save_path = output_path or (config.ARCHITECTURE_DIR / "streaming_architecture.png")

    fig, ax = plt.subplots(figsize=(13, 6), dpi=150)
    ax.set_xlim(0, 13)
    ax.set_ylim(0, 6)
    ax.axis("off")

    ax.text(6.5, 5.5, "Real-Time Emergency Diagnostic Triage Architecture (Changed Requirement)",
            ha="center", va="center", fontsize=13, fontweight="bold", color="#b71c1c")

    def draw_box(x, y, w, h, title, subtitle, color):
        rect = patches.FancyBboxPatch(
            (x, y), w, h, boxstyle="round,pad=0.2",
            facecolor=color, edgecolor="#212121", linewidth=1.2
        )
        ax.add_patch(rect)
        ax.text(x + w/2, y + h/2 + 0.15, title, ha="center", va="center",
                fontsize=9.5, fontweight="bold", color="white")
        ax.text(x + w/2, y + h/2 - 0.25, subtitle, ha="center", va="center",
                fontsize=8, color="white")

    def draw_arrow(x1, y1, x2, y2, label=""):
        arrow = patches.FancyArrowPatch(
            (x1, y1), (x2, y2),
            arrowstyle="-|>", mutation_scale=15, color="#37474f", linewidth=1.5
        )
        ax.add_patch(arrow)
        if label:
            ax.text((x1 + x2)/2, (y1 + y2)/2 + 0.15, label,
                    ha="center", va="bottom", fontsize=7.5, color="#212121")

    draw_box(0.5, 2.5, 2.6, 1.4, "Emergency Scanners", "Hospital Radiographs\nHigh-volume DICOM/PNG", "#1565C0")
    draw_arrow(3.3, 3.2, 4.2, 3.2, "Event Stream")

    draw_box(4.2, 2.5, 2.8, 1.4, "Apache Kafka", "Topic: incoming_scans\nDistributed Event Broker", "#C2185B")
    draw_arrow(7.2, 3.2, 8.1, 3.2, "Stream Ingest")

    draw_box(8.1, 2.5, 3.0, 1.4, "Spark Structured Streaming", "Rule-Based Triage Engine\nMicro-Batch Execution", "#E65100")
    draw_arrow(11.3, 3.2, 12.0, 3.2)

    # Down to Alert DB & Dashboard
    draw_arrow(9.6, 2.3, 9.6, 1.2, "High Priority Alerts")
    draw_box(7.8, 0.2, 3.6, 1.0, "MongoDB urgent_triage", "Immediate Persistence\nTTL / Priority Indexed", "#2E7D32")

    plt.tight_layout()
    fig.savefig(save_path)
    plt.close(fig)
    print(f"[Architecture] Streaming Triage diagram saved to: {save_path}")
    return save_path

if __name__ == "__main__":
    draw_system_architecture()
    draw_streaming_triage_diagram()
