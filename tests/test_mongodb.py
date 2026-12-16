"""
Unit tests for MongoDB connection, document preparation, and query execution.
Gracefully skips tests if MongoDB is not running locally.
"""

import sys
import unittest
from pathlib import Path
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import config
try:
    from mongodb.connection import check_connection, get_collection, PYMONGO_AVAILABLE
    from mongodb.insert_data import prepare_documents
    from mongodb.queries import (
        query_1_pathology_frequency,
        query_2_multimorbidity,
        query_4b_modified_elderly_ap_query
    )
except ImportError:
    PYMONGO_AVAILABLE = False

class TestMongoDB(unittest.TestCase):

    def setUp(self):
        if not PYMONGO_AVAILABLE:
            self.skipTest("PyMongo library is not installed. Skipping MongoDB tests.")
        self.mongo_available = check_connection()
        self.sample_df = pd.DataFrame([
            {
                "image_id": "test_001.png",
                "patient_id": "P001",
                "age": 68,
                "gender": "M",
                "view_position": "AP",
                "finding_labels": "Atelectasis|Effusion",
                "findings": ["Atelectasis", "Effusion"],
                "num_findings": 2,
                "has_finding": True,
                "follow_up_num": 0,
                "age_group": "Senior (56-70)",
                "img_width": 1024,
                "img_height": 1024,
                "mean_brightness": 125.0,
                "std_brightness": 42.0
            },
            {
                "image_id": "test_002.png",
                "patient_id": "P002",
                "age": 30,
                "gender": "F",
                "view_position": "PA",
                "finding_labels": "No Finding",
                "findings": ["No Finding"],
                "num_findings": 0,
                "has_finding": False,
                "follow_up_num": 0,
                "age_group": "Young Adult (19-35)",
                "img_width": 1024,
                "img_height": 1024,
                "mean_brightness": 118.0,
                "std_brightness": 44.0
            }
        ])

    def test_document_preparation(self):
        docs = prepare_documents(self.sample_df)
        self.assertEqual(len(docs), 2)
        self.assertIn("image_quality", docs[0])
        self.assertEqual(docs[0]["image_quality"]["img_width"], 1024)
        self.assertIsInstance(docs[0]["findings"], list)

    def test_queries_with_live_db(self):
        if not self.mongo_available:
            self.skipTest("MongoDB service not active on localhost:27017. Skipping live DB test.")

        test_coll = get_collection("test_xray_records")
        test_coll.drop()

        docs = prepare_documents(self.sample_df)
        test_coll.insert_many(docs)

        # Test Query 1
        q1 = query_1_pathology_frequency(test_coll)
        self.assertTrue(len(q1) > 0)

        # Test Query 2
        q2 = query_2_multimorbidity(test_coll)
        self.assertEqual(len(q2), 1)
        self.assertEqual(q2[0]["patient_id"], "P001")

        # Test Query 4
        q4 = query_4b_modified_elderly_ap_query(test_coll)
        self.assertTrue(len(q4) > 0)

        # Cleanup
        test_coll.drop()

if __name__ == "__main__":
    unittest.main()
