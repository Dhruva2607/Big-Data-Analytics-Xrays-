"""
Test runner script.
Executes all unit tests in the tests/ directory.
"""

import sys
import unittest
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

def run_all_tests():
    print("="*80)
    print("RUNNING MEDRAYANALYTICS TEST SUITE")
    print("="*80)

    loader = unittest.TestLoader()
    suite = loader.discover(start_dir=str(PROJECT_ROOT / "tests"), pattern="test_*.py")

    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)

    print("="*80)
    if result.wasSuccessful():
        print("ALL TESTS PASSED SUCCESSFULLY! (100% OK)")
        return 0
    else:
        print(f"TEST FAILURES DETECTED: {len(result.failures)} failures, {len(result.errors)} errors")
        return 1

if __name__ == "__main__":
    sys.exit(run_all_tests())
