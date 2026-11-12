"""Regression tests for the producer, verifier and deployment contract.

These run without Docker or Spark; they do not replace a distributed integration run.
"""
import sys
from datetime import datetime, timezone
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "app"))
sys.path.insert(0, str(ROOT / "scripts"))

from producer import plan_events
from verify import normalize, check_table


def event(i, second, id=None):
    return {"event_id": f"E{i}", "transaction_id": id or f"T{i}",
            "event_timestamp": f"2026-10-27T10:00:{second:02d}Z"}


def test_producer_baseline_keeps_exact_order():
    rows = [event(1, 0), event(2, 3), event(3, 11)]
    assert plan_events(rows, "baseline") == rows


def test_producer_within_moves_only_close_events():
    rows = [event(1, 0), event(2, 20), event(3, 30), event(4, 50)]
    got = plan_events(rows, "within")
    assert [r["event_id"] for r in got] == ["E2", "E1", "E4", "E3"]
    assert sorted(x["event_id"] for x in got) == sorted(x["event_id"] for x in rows)


def test_producer_within_leaves_distant_events_ordered():
    rows = [event(1, 0), event(2, 59)]
    assert plan_events(rows, "within") == rows


def test_producer_within_rejects_bad_mode():
    with pytest.raises(ValueError):
        plan_events([], "typo")


def test_producer_over_delays_selected_original_events():
    rows = [event(i, i % 60) for i in range(1800)]
    got = plan_events(rows, "over")
    assert len(got) == len(rows)
    assert {r["event_id"] for r in got} == {r["event_id"] for r in rows}
    deferred_ids = {r["event_id"] for i, r in enumerate(rows)
                    if 500 <= i < 1700 and i % 16 == 0}
    assert {r["event_id"] for r in got[-len(deferred_ids):]} == deferred_ids


@pytest.mark.parametrize("value,wanted", [(True,True),(False,False),("TRUE",True),
                                              ("false",False),("1",True),("0",False)])
def test_boolean_normalization_valid_values(value, wanted):
    assert normalize(value, "r1_triggered") is wanted


@pytest.mark.parametrize("value", ["not-a-bool", "yes", "no", "2", "false-ish"])
def test_boolean_normalization_rejects_invalid_values(value):
    with pytest.raises(ValueError):
        normalize(value, "r1_triggered")


def test_verifier_flags_malformed_boolean_as_error():
    expected = [{"transaction_id": "a", "r1_triggered": "false"}]
    actual = [{"transaction_id": "a", "r1_triggered": "not-a-bool"}]
    result = check_table(expected, actual, "transaction_id", ("r1_triggered",))
    assert not result["pass"]
    assert result["mismatch_examples"][0]["differences"]["r1_triggered"]["parse_error"]


def test_timestamp_converts_offset_to_utc():
    expected = "2026-10-27 08:00:02"
    assert normalize("2026-10-27T13:30:02+05:30", "event_timestamp") == expected
    assert normalize(datetime(2026,10,27,8,0,2, tzinfo=timezone.utc), "event_timestamp") == expected


def test_compose_contract_nodes_and_hdfs_checkpoint():
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    assert set(compose["services"]) == {"vm1", "vm2", "vm3", "vm4"}
    pipeline = (ROOT / "app/fraud_pipeline.py").read_text()
    assert 'f"{a.hdfs}/checkpoints/{a.run_id}"' in pipeline
    assert '.format("kafka")' in pipeline
    assert 'dropDuplicatesWithinWatermark(["transaction_id"])' in pipeline


def test_fraud_schema_fields_present():
    from verify import DECISION_FIELDS, ALERT_FIELDS
    pipeline = (ROOT / "app/fraud_pipeline.py").read_text()
    for field in DECISION_FIELDS:
        assert f'"{field}"' in pipeline
    for field in ALERT_FIELDS:
        assert f'"{field}"' in pipeline
