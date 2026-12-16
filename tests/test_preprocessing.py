"""
Unit tests for data cleaning, metadata validation, and image feature extraction.
"""

import sys
import unittest
from pathlib import Path
import pandas as pd
import numpy as np

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

import config
from preprocessing.data_cleaning import clean_metadata, parse_pathology_labels, create_age_groups

class TestPreprocessing(unittest.TestCase):

    def setUp(self):
        # Create a synthetic dirty test dataframe
        self.raw_data = pd.DataFrame({
            "Image Index": ["00001_000.png", "00002_000.png", "00003_000.png", "00004_000.png"],
            "Finding Labels": ["Atelectasis|Effusion", "No Finding", "Infiltration", None],
            "Follow-up #": [0, 1, 2, 0],
            "Patient ID": ["00001", "00002", "00003", "00004"],
            "Patient Age": [45, 414, -5, 65],  # 414 and -5 are erroneous
            "Patient Gender": ["M", "F", "x", "M"],
            "View Position": ["PA", "AP", "invalid", "PA"],
            "OriginalImage[Width]": [1024, 1024, 1024, 1024],
            "OriginalImage[Height]": [1024, 1024, 1024, 1024]
        })

    def test_cleaning_drops_null_findings(self):
        cleaned = clean_metadata(self.raw_data)
        self.assertEqual(len(cleaned), 3, "Rows with missing finding labels must be dropped.")

    def test_age_outlier_correction(self):
        cleaned = clean_metadata(self.raw_data)
        # Outlier ages (414, -5) must be replaced with reasonable median values
        self.assertTrue((cleaned["age"] >= 0).all() and (cleaned["age"] <= 110).all())

    def test_gender_and_view_standardization(self):
        cleaned = clean_metadata(self.raw_data)
        self.assertTrue(set(cleaned["gender"].unique()).issubset({"M", "F"}))
        self.assertTrue(set(cleaned["view_position"].unique()).issubset({"PA", "AP"}))

    def test_parse_pathology_labels(self):
        cleaned = clean_metadata(self.raw_data)
        parsed = parse_pathology_labels(cleaned)

        self.assertIn("findings", parsed.columns)
        self.assertIn("num_findings", parsed.columns)
        self.assertIn("has_finding", parsed.columns)

        # First row has 2 findings: Atelectasis, Effusion
        row1 = parsed.iloc[0]
        self.assertEqual(row1["num_findings"], 2)
        self.assertTrue(row1["has_finding"])

        # Second row is "No Finding" -> num_findings = 0, has_finding = False
        row2 = parsed.iloc[1]
        self.assertEqual(row2["num_findings"], 0)
        self.assertFalse(row2["has_finding"])

    def test_create_age_groups(self):
        cleaned = clean_metadata(self.raw_data)
        grouped = create_age_groups(cleaned)
        self.assertIn("age_group", grouped.columns)
        self.assertFalse(grouped["age_group"].isna().any())

if __name__ == "__main__":
    unittest.main()
