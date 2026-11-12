"""Run on VM3: compare Spark/Iceberg output with instructor's ground truth.

Exit codes: 0 = exact match on deterministic fields, 2 = incorrect, 1 = load/error.
"""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json
import re
import sys
from pathlib import Path

DECISION_FIELDS = (
    "transaction_id", "source_account", "destination_account", "event_timestamp",
    "amount", "currency", "r1_triggered", "r2_triggered", "r3_triggered",
    "r4_triggered", "r5_risk_score", "r5_block_triggered", "decision",
    "related_alert_ids",
)
ALERT_FIELDS = (
    "alert_id", "rule_id", "source_account", "destination_account",
    "trigger_transaction_id", "finding_scope", "window_start", "window_end",
    "observed_count", "observed_amount_inr", "count_threshold",
    "amount_threshold_inr", "supporting_transaction_ids", "explanation",
)
NUMBERS = {"amount", "observed_amount_inr", "amount_threshold_inr"}
INTEGERS = {"r5_risk_score", "observed_count", "count_threshold"}
BOOLEANS = {"r1_triggered", "r2_triggered", "r3_triggered", "r4_triggered", "r5_block_triggered"}
TIMESTAMPS = {"event_timestamp", "window_start", "window_end"}
ARRAYS = {"related_alert_ids", "supporting_transaction_ids"}


def normalize(v, field):
    if v is None or v == "":
        return None
    if field in NUMBERS:
        return format(Decimal(str(v)), ".2f")
    if field in INTEGERS:
        return int(v)
    if field in BOOLEANS:
        token = str(v).strip().lower()
        if token in ("true", "1"):
            return True
        if token in ("false", "0"):
            return False
        raise ValueError(f"Invalid boolean for {field}: {v!r}")
    if field in TIMESTAMPS:
        if not isinstance(v, datetime):
            v = datetime.fromisoformat(str(v).replace("Z", "+00:00"))
        if v.tzinfo is not None:
            v = v.astimezone(timezone.utc)
        return v.strftime("%Y-%m-%d %H:%M:%S")
    if field in ARRAYS:
        if isinstance(v, str):
            v = json.loads(v)
        return sorted(str(item) for item in v)
    return str(v)


def load_csv(path):
    with Path(path).open(newline="", encoding="utf-8") as h:
        return list(csv.DictReader(h))


def check_table(expected, actual, key, fields, max_examples=12):
    result = {"expected_rows": len(expected), "actual_rows": len(actual)}
    duplicates = []
    index = {}
    for row in actual:
        if row[key] in index:
            duplicates.append(row[key])
        index[row[key]] = row
    truth = {r[key]: r for r in expected}
    missing = sorted(set(truth) - set(index))
    extra = sorted(set(index) - set(truth))
    mismatched = []
    counts = {}
    for row_id in sorted(set(truth) & set(index)):
        differences = {}
        for field in fields:
            try:
                got = normalize(index[row_id].get(field), field)
                wanted = normalize(truth[row_id].get(field), field)
            except Exception as e:
                differences[field] = {"parse_error": str(e)}
                continue
            if got != wanted:
                differences[field] = {"expected": wanted, "actual": got}
                counts[field] = counts.get(field, 0) + 1
        if differences:
            mismatched.append({key: row_id, "differences": differences})
    result.update({"missing_count": len(missing), "extra_count": len(extra),
                   "duplicate_count": len(duplicates), "mismatched_count": len(mismatched),
                   "mismatched_fields": counts, "missing_examples": missing[:max_examples],
                   "extra_examples": extra[:max_examples],
                   "duplicate_examples": duplicates[:max_examples],
                   "mismatch_examples": mismatched[:max_examples],
                   "pass": not missing and not extra and not duplicates and not mismatched})
    return result


def spark_session():
    from pyspark.sql import SparkSession
    return (SparkSession.builder.appName("GroundTruthVerifier")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def verify(run_id, expected_dir, spark):
    expected_dir = Path(expected_dir)
    exp_decisions = load_csv(expected_dir / "ground_truth_transaction_decisions.csv")
    exp_alerts = load_csv(expected_dir / "ground_truth_account_risk_alerts.csv")
    got_decisions = [r.asDict(recursive=True) for r in spark.table(f"lake.fraud.transaction_decisions_{run_id}").collect()]
    got_alerts = [r.asDict(recursive=True) for r in spark.table(f"lake.fraud.account_risk_alerts_{run_id}").collect()]
    ds = check_table(exp_decisions, got_decisions, "transaction_id", DECISION_FIELDS)
    als = check_table(exp_alerts, got_alerts, "alert_id", ALERT_FIELDS)
    return {"run_id": run_id, "pass": ds["pass"] and als["pass"],
            "transaction_decisions": ds, "account_risk_alerts": als,
            "ignored_runtime_columns": ["evaluated_at", "triggered_at"]}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--expected-dir", default="/reference")
    p.add_argument("--json-report", default="/tmp/fraud_verification.json")
    a = p.parse_args()
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,40}", a.run_id):
        p.error("Invalid run ID")
    try:
        spark = spark_session()
        report = verify(a.run_id, a.expected_dir, spark)
        spark.stop()
        status = 0 if report["pass"] else 2
    except Exception as exc:
        report = {"run_id": a.run_id, "pass": False, "error": f"{type(exc).__name__}: {exc}"}
        status = 1
    Path(a.json_report).write_text(json.dumps(report, indent=2, default=str) + "\n", encoding="utf-8")
    print("=" * 63)
    print("FRAUD GROUND-TRUTH VERIFIER:", "PASS" if report["pass"] else "FAIL")
    print("Run:", a.run_id)
    if "error" in report:
        print("Load error:", report["error"])
    else:
        for name in ("transaction_decisions", "account_risk_alerts"):
            t = report[name]
            print(f"{name}: expected={t['expected_rows']} actual={t['actual_rows']} "
                  f"missing={t['missing_count']} extra={t['extra_count']} "
                  f"duplicates={t['duplicate_count']} mismatched={t['mismatched_count']}")
            if t["mismatched_fields"]:
                print("  Different fields:", t["mismatched_fields"])
    print("Full JSON report:", a.json_report)
    print("=" * 63)
    return status


if __name__ == "__main__":
    sys.exit(main())
