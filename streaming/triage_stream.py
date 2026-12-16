"""
Real-Time Emergency Diagnostic Triage Demonstration.
Adapts the batch Big Data analytics architecture to real-time event streaming.

Changed Requirement Architectural Rationale:
1. Original Architecture (Batch Processing):
   - NIH ChestX-ray14 metadata collected periodically -> Cleaned via Pandas/OpenCV ->
     Staged into HDFS/MongoDB -> Batch PySpark analytics.
   - Limitation: Hours of latency. Unsuitable for emergency rooms where tension pneumothorax
     or acute pulmonary edema requires triage within minutes.

2. Modified Architecture (Real-Time Event Streaming):
   - Radiography Imaging Equipment -> Kafka Message Broker (Topic: incoming_xray_scans) ->
     Spark Structured Streaming Engine -> Rule-Based Clinical Triage Engine ->
     MongoDB `urgent_triage` Collection -> Live Emergency Dashboard Alert.

3. Why Apache Kafka:
   - Provides distributed, fault-tolerant message queuing that decouples high-volume hospital
     radiology image emitters from downstream analytical consumers.

4. Why Spark Structured Streaming:
   - Provides unified SQL/DataFrame APIs for micro-batch stream processing, handling out-of-order
     events and windowed evaluations with exactly-once fault tolerance.
"""

import sys
import json
import time
from datetime import datetime
from pathlib import Path
import numpy as np

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import config
from mongodb.connection import get_collection, check_connection

# =========================================================================
# Rule-Based Emergency Clinical Triage
# =========================================================================

def evaluate_triage_priority(scan_event):
    """
    Deterministic rule-based clinical triage engine.
    Categorizes emergency risk level based on diagnosed acute thoracic findings and patient age:
    - HIGH: Tension Pneumothorax, Acute Pulmonary Edema, Massive Consolidation, or Geriatric (age >= 80)
    - MEDIUM: Pleural Effusion, Cardiomegaly, Infiltration
    - LOW / ROUTINE: Single mild pathology or No Finding
    """
    findings = scan_event.get("findings", [])
    age = scan_event.get("age", 0)

    findings_set = set(findings)

    # High severity life-threatening acute emergencies
    high_risk_conditions = {"Pneumothorax", "Edema", "Consolidation"}
    critical_matches = findings_set.intersection(high_risk_conditions)

    if critical_matches:
        return {
            "priority": "HIGH",
            "triage_code": "RED_ALERT",
            "reason": f"Acute life-threatening finding detected: {', '.join(critical_matches)}"
        }

    if age >= 80 and len(findings) > 0 and config.NO_FINDING not in findings:
        return {
            "priority": "HIGH",
            "triage_code": "AMBER_ALERT",
            "reason": f"Geriatric patient (Age {age}) with active pulmonary pathology ({', '.join(findings)})"
        }

    # Medium risk conditions
    medium_risk_conditions = {"Effusion", "Cardiomegaly", "Infiltration"}
    medium_matches = findings_set.intersection(medium_risk_conditions)
    if medium_matches:
        return {
            "priority": "MEDIUM",
            "triage_code": "YELLOW_ALERT",
            "reason": f"Potentially progressive thoracic finding: {', '.join(medium_matches)}"
        }

    return {
        "priority": "LOW",
        "triage_code": "GREEN_ROUTINE",
        "reason": "Routine finding or clear radiograph; standard queue priority"
    }

# =========================================================================
# Synthetic Event Producer (Simulates Incoming Radiograph Scans)
# =========================================================================

def simulate_incoming_scan_events(num_events=25):
    """
    Simulate incoming real-time radiograph events emitted by hospital emergency rooms.
    """
    np.random.seed(int(time.time()) % 10000)
    events = []

    possible_findings = config.PATHOLOGY_LIST + [config.NO_FINDING, config.NO_FINDING]

    for i in range(1, num_events + 1):
        scan_id = f"SCAN_{datetime.now().strftime('%Y%m%d%H%M%S')}_{i:03d}"
        patient_id = f"EMERG_{np.random.randint(1000, 9999)}"
        age = int(np.clip(np.random.normal(58, 18), 18, 92))
        gender = np.random.choice(["M", "F"])
        view_position = np.random.choice(["AP", "PA"], p=[0.60, 0.40])  # Emergency is AP heavy

        # Select 1-2 findings
        k = np.random.choice([1, 2], p=[0.7, 0.3])
        chosen = list(np.random.choice(possible_findings, size=k, replace=False))
        if config.NO_FINDING in chosen and len(chosen) > 1:
            chosen = [c for c in chosen if c != config.NO_FINDING]

        event = {
            "scan_id": scan_id,
            "patient_id": patient_id,
            "age": age,
            "gender": gender,
            "view_position": view_position,
            "findings": chosen,
            "emitted_at": datetime.utcnow().isoformat() + "Z"
        }
        events.append(event)

    # Persist simulated events to local JSON file for repeatable inspection
    config.SIMULATED_EVENTS_JSON.parent.mkdir(parents=True, exist_ok=True)
    with open(config.SIMULATED_EVENTS_JSON, "w") as f:
        json.dump(events, f, indent=2)

    return events

# =========================================================================
# Stream Processing & Alert Storage in MongoDB
# =========================================================================

def process_and_store_triage_alerts(events):
    """
    Process streaming scan events, apply triage rules, and record alerts in MongoDB `urgent_triage`.
    """
    print(f"\n[Streaming Triage] Ingesting & processing stream of {len(events)} scan events...")
    alerts = []

    for ev in events:
        evaluation = evaluate_triage_priority(ev)
        alert_record = {
            "scan_id": ev["scan_id"],
            "patient_id": ev["patient_id"],
            "age": ev["age"],
            "gender": ev["gender"],
            "view_position": ev["view_position"],
            "findings": ev["findings"],
            "priority": evaluation["priority"],
            "triage_code": evaluation["triage_code"],
            "triage_reason": evaluation["reason"],
            "processed_at": datetime.utcnow().isoformat() + "Z"
        }
        alerts.append(alert_record)

    # Store in MongoDB if available
    mongo_ok = check_connection()
    if mongo_ok:
        triage_coll = get_collection(config.MONGO_COLLECTION_TRIAGE)
        triage_coll.drop()  # Reset for demonstration
        triage_coll.create_index("priority", name="idx_triage_priority")
        triage_coll.create_index("processed_at", name="idx_triage_time")
        triage_coll.insert_many(alerts)
        print(f"[Streaming Triage] Ingested {len(alerts)} alerts into MongoDB collection: '{config.MONGO_COLLECTION_TRIAGE}'")
    else:
        print("[Streaming Triage] Notice: MongoDB offline. Alerts processed in-memory for demonstration.")

    return alerts

def run_triage_demonstration():
    """
    Execute full streaming triage demonstration.
    """
    print("\n" + "="*80)
    print("MEDRAYANALYTICS - REAL-TIME EMERGENCY TRIAGE DEMONSTRATION")
    print("="*80)
    print("Architecture Transition: Batch Analytics -> Event-Driven Streaming")
    print("Simulating arrival of emergency room X-ray events...")

    events = simulate_incoming_scan_events(num_events=20)
    alerts = process_and_store_triage_alerts(events)

    # Summarize triage distribution
    high_alerts = [a for a in alerts if a["priority"] == "HIGH"]
    med_alerts = [a for a in alerts if a["priority"] == "MEDIUM"]
    low_alerts = [a for a in alerts if a["priority"] == "LOW"]

    print("\n--- TRIAGE STREAM EVALUATION SUMMARY ---")
    print(f"  * Total Scans Processed:  {len(alerts)}")
    print(f"  * [HIGH PRIORITY - RED]:  {len(high_alerts)}")
    print(f"  * [MEDIUM PRIORITY - YEL]: {len(med_alerts)}")
    print(f"  * [LOW / ROUTINE - GRN]:  {len(low_alerts)}")

    print("\n--- TOP HIGH PRIORITY EMERGENCY DISPATCHES ---")
    for a in high_alerts[:5]:
        print(f"  [!] {a['triage_code']} | Patient: {a['patient_id']} (Age {a['age']}, {a['gender']}, View: {a['view_position']})")
        print(f"      Findings: {', '.join(a['findings'])}")
        print(f"      Action Reason: {a['triage_reason']}")

    print("="*80 + "\n")
    return alerts

if __name__ == "__main__":
    run_triage_demonstration()
