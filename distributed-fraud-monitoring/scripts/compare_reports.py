"""Summarize what changed across verifier reports from baseline and experiments."""
import argparse
import json
from pathlib import Path


def main():
    p = argparse.ArgumentParser()
    p.add_argument("files", nargs="+", type=Path)
    a = p.parse_args()
    print(f"{'RUN':<18} {'PASS':<7} {'DECISIONS':>10} {'DEC Δ':>8} {'ALERTS':>8} {'ALERT Δ':>8}")
    for path in a.files:
        r = json.loads(path.read_text())
        d = r.get("transaction_decisions", {})
        al = r.get("account_risk_alerts", {})
        print(f"{r.get('run_id','?'):<18} {str(r.get('pass')):<7} "
              f"{d.get('actual_rows',0):>10} {d.get('mismatched_count',0)+d.get('missing_count',0)+d.get('extra_count',0):>8} "
              f"{al.get('actual_rows',0):>8} {al.get('mismatched_count',0)+al.get('missing_count',0)+al.get('extra_count',0):>8}")


if __name__ == "__main__":
    main()
