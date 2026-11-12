"""Fetch the instructor-published input and two ground-truth files (unchanged)."""
from __future__ import annotations
import csv
from pathlib import Path
from urllib.request import urlopen, Request

ROOT = Path(__file__).resolve().parents[1]
# Pin the instructor's dataset revision so later upstream edits cannot silently
# change the test input or the expected decisions for an existing submission.
DATASET_COMMIT = "f2d373cfb251fcf64ecf6b599f521429d8a58c9f"
BASE = ("https://raw.githubusercontent.com/Siya-Moghe/project-datasets/"
        f"{DATASET_COMMIT}/fraud_monitoring_system")
FILES = {
    "data/input/transactions.csv": f"{BASE}/input/transactions.csv",
    "data/ground_truth/ground_truth_transaction_decisions.csv": f"{BASE}/ground_truth/ground_truth_transaction_decisions.csv",
    "data/ground_truth/ground_truth_account_risk_alerts.csv": f"{BASE}/ground_truth/ground_truth_account_risk_alerts.csv",
}
EXPECTED_ROWS = {
    "data/input/transactions.csv": 2000,
    "data/ground_truth/ground_truth_transaction_decisions.csv": 1990,
    "data/ground_truth/ground_truth_account_risk_alerts.csv": 129,
}


def main():
    for rel, url in FILES.items():
        path = ROOT / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        req = Request(url, headers={"User-Agent": "fraud-monitoring-course-project/1.0"})
        try:
            with urlopen(req, timeout=45) as resp:
                data = resp.read()
        except Exception as e:
            raise SystemExit(f"Failed to fetch {url}: {e}. Check your internet connection.")
        text = data.decode("utf-8-sig")
        with __import__("io").StringIO(text) as f:
            rows = list(csv.DictReader(f))
        if len(rows) != EXPECTED_ROWS[rel]:
            raise SystemExit(f"Unexpected row count for {rel}: {len(rows)} (expected {EXPECTED_ROWS[rel]})")
        path.write_text(text, encoding="utf-8")
        print(f"OK {rel}: {len(rows)} records")
    print("Published data successfully retrieved and validated.")


if __name__ == "__main__":
    main()
