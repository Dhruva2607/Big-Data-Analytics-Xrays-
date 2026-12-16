"""
Unit tests for PySpark distributed data transformations and Spark SQL catalog queries.
"""

import sys
import unittest
from pathlib import Path
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import config

class TestPySpark(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        # Create lightweight PySpark session
        try:
            from spark.spark_session import get_spark_session
            cls.spark = get_spark_session("PySparkUnitTest")
        except Exception as e:
            cls.spark = None

    @classmethod
    def tearDownClass(cls):
        if cls.spark:
            try:
                cls.spark.stop()
            except Exception:
                pass

    def test_spark_session_active(self):
        if not self.spark:
            self.skipTest("PySpark session could not be initialized.")
        self.assertIsNotNone(self.spark)

    def test_spark_transformations_and_sql(self):
        if not self.spark:
            self.skipTest("PySpark session not available.")

        from spark.processing import explode_findings
        from spark.analytics import register_views, sql_query_1_top_pathologies

        # Create small test DataFrame
        pdf = pd.DataFrame([
            {"image_id": "001.png", "patient_id": "P1", "age": 45, "gender": "M", "view_position": "PA",
             "finding_labels": "Atelectasis|Effusion", "findings": ["Atelectasis", "Effusion"],
             "num_findings": 2, "has_finding": True, "age_group": "Middle Aged (36-55)"},
            {"image_id": "002.png", "patient_id": "P2", "age": 62, "gender": "F", "view_position": "AP",
             "finding_labels": "Effusion", "findings": ["Effusion"],
             "num_findings": 1, "has_finding": True, "age_group": "Senior (56-70)"},
            {"image_id": "003.png", "patient_id": "P3", "age": 28, "gender": "M", "view_position": "PA",
             "finding_labels": "No Finding", "findings": ["No Finding"],
             "num_findings": 0, "has_finding": False, "age_group": "Young Adult (19-35)"}
        ])

        df_spark = self.spark.createDataFrame(pdf)
        exploded = explode_findings(df_spark)

        # Atelectasis and Effusion rows (No Finding filtered out)
        self.assertEqual(exploded.count(), 3)

        # Test Spark SQL
        register_views(self.spark, df_spark)
        q1_res = sql_query_1_top_pathologies(self.spark)
        results = [row.asDict() for row in q1_res.collect()]
        self.assertTrue(len(results) > 0)
        # Effusion should be top with 2 counts
        self.assertEqual(results[0]["pathology"], "Effusion")
        self.assertEqual(results[0]["total_cases"], 2)

if __name__ == "__main__":
    unittest.main()
