"""No Spark or network needed; use pytest -q."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
from reference_engine import derive, load_transactions
from verify import ALERT_FIELDS, DECISION_FIELDS, check_table, load_csv


def tx(n, second, account="A", dest=None, amount="1000.00", currency="INR"):
    return {"transaction_id": f"TXN{n:03d}", "event_id": f"E{n:03d}",
            "source_account": account, "destination_account": dest if dest is not None else f"X{n}",
            "event_timestamp": f"2026-10-27T10:00:{second:02d}Z",
            "amount": amount, "currency": currency}


def test_duplicates_are_not_counted_twice():
    events = [tx(1, 0), tx(1, 0), tx(2, 1), tx(3, 2), tx(4, 3)]
    decisions, alerts = derive(events)
    assert len(decisions) == 4
    assert len(alerts) == 0


def test_r2_threshold_and_all_window_transactions_flagged():
    events = [tx(i, i) for i in range(1, 6)]
    decisions, alerts = derive(events)
    assert all(d["r2_triggered"] for d in decisions)
    assert all(d["decision"] == "REVIEW" for d in decisions)
    assert len([a for a in alerts if a["rule_id"] == "R2"]) >= 1


def test_r3_is_strictly_greater_than_600k_and_requires_inr():
    exact, a = derive([tx(1, 0, amount="300000.00"), tx(2, 1, amount="300000.00")])
    assert not any(x["rule_id"] == "R3" for x in a)
    higher, b = derive([tx(1, 0, amount="300000.00"), tx(2, 1, amount="300000.01")])
    assert all(d["r3_triggered"] for d in higher)
    mixed, c = derive([tx(1, 0, amount="400000.00"), tx(2, 1, amount="400000.00", currency="USD")])
    assert not any(x["rule_id"] == "R3" for x in c)


def test_r4_alert_support_vs_account_wide_decisions():
    events = [tx(1, 0, dest="PAYEE"), tx(2, 1, dest="PAYEE"),
              tx(3, 2, dest="PAYEE"), tx(4, 3, dest="OTHER")]
    decisions, alerts = derive(events)
    assert any(a["rule_id"] == "R4" for a in alerts)
    r4 = [a for a in alerts if a["rule_id"] == "R4"][0]
    assert len(r4["supporting_transaction_ids"]) == 3
    other = next(d for d in decisions if d["transaction_id"] == "TXN004")
    assert other["r4_triggered"] and r4["alert_id"] in other["related_alert_ids"]


def test_r4_chooses_largest_pattern_per_window():
    evs = [tx(i, i, dest="A" if i < 5 else "B") for i in range(1, 8)]
    _, alerts = derive(evs)
    r4 = [x for x in alerts if x["rule_id"] == "R4"]
    assert r4 and all(x["destination_account"] == "A" for x in r4)
    assert len({x["alert_id"] for x in r4}) == len(r4)


def test_r1_r5_blocks_when_two_rules_true():
    rows = [tx(i, i, amount="60000.00") for i in range(1, 6)]
    d, a = derive(rows)
    assert all(x["r1_triggered"] and x["r2_triggered"] for x in d)
    assert all(x["decision"] == "BLOCK" and x["r5_risk_score"] == 2 for x in d)


def test_verifier_reports_field_mismatch():
    row = {"transaction_id": "t", "decision": "APPROVE", "amount": "100.00"}
    actual = [{**row, "decision": "BLOCK"}]
    report = check_table([row], actual, "transaction_id", ("transaction_id", "decision", "amount"))
    assert not report["pass"]
    assert report["mismatched_fields"] == {"decision": 1}


def test_reference_matches_instructor_ground_truth_when_downloaded():
    input_file = ROOT / "data/input/transactions.csv"
    if not input_file.exists():
        import pytest
        pytest.skip("Run python scripts/fetch_data.py to enable official-data test")
    got_d, got_a = derive(load_transactions(input_file))
    exp_d = load_csv(ROOT / "data/ground_truth/ground_truth_transaction_decisions.csv")
    exp_a = load_csv(ROOT / "data/ground_truth/ground_truth_account_risk_alerts.csv")
    assert len(got_d) == 1990
    assert len(got_a) == 129
    d_result = check_table(exp_d, got_d, "transaction_id", DECISION_FIELDS)
    a_result = check_table(exp_a, got_a, "alert_id", ALERT_FIELDS)
    assert d_result["pass"], d_result["mismatch_examples"][:3]
    assert a_result["pass"], a_result["mismatch_examples"][:3]
