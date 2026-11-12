"""Continuous Kafka dataset producer; preserves file order except deliberate disorder tests."""
from __future__ import annotations
import argparse
import csv
import json
import random
import time
from datetime import datetime
from pathlib import Path


def event_time(row):
    return datetime.fromisoformat(row["event_timestamp"].replace("Z", "+00:00"))


def plan_events(rows, mode):
    rows = list(rows)
    if mode == "baseline":
        return rows
    if mode == "within":
        # Adjacent swaps ONLY where actual event-time disorder is below 60 seconds.
        reordered = rows[:]
        for i in range(0, len(reordered) - 1, 2):
            diff = (event_time(reordered[i+1]) - event_time(reordered[i])).total_seconds()
            if 0 < diff <= 45:
                reordered[i], reordered[i+1] = reordered[i+1], reordered[i]
        return reordered
    if mode == "over":
        # Deferred historical events sent at the very end, after many newer batches.
        # Deliberately select the high-activity portion of the supplied dataset.
        deferred = [r for i, r in enumerate(rows) if 500 <= i < 1700 and i % 16 == 0]
        deferred_ids = {r["event_id"] for r in deferred}
        return [r for r in rows if r["event_id"] not in deferred_ids] + deferred
    raise ValueError(f"Unsupported mode {mode}")


def main():
    from kafka import KafkaProducer

    p = argparse.ArgumentParser()
    p.add_argument("--run-id", required=True)
    p.add_argument("--mode", choices=["baseline", "within", "over"], default="baseline")
    p.add_argument("--dataset", type=Path, default=Path("/input/transactions.csv"))
    p.add_argument("--kafka", default="vm1:9092")
    p.add_argument("--delay", type=float, default=0.02, help="Seconds between sends")
    p.add_argument("--barrier-seconds", type=float, default=65.0,
                   help="For over mode, wait after new events before emitting delayed old events")
    a = p.parse_args()
    if not a.dataset.exists():
        p.error(f"Missing dataset: {a.dataset}; fetch it with scripts/fetch_data.py")
    with a.dataset.open(newline="", encoding="utf-8") as handle:
        events = list(csv.DictReader(handle))
    ordered = plan_events(events, a.mode)
    # Give Spark enough completed micro-batches to advance its watermark before
    # the late tail arrives. Otherwise both could land in the same micro-batch.
    over_barrier = len(ordered) - sum(500 <= i < 1700 and i % 16 == 0
                                      for i in range(len(events))) if a.mode == "over" else -1
    topic = f"transactions-{a.run_id}"
    producer = KafkaProducer(bootstrap_servers=a.kafka,
                             acks="all", retries=8, linger_ms=5,
                             value_serializer=lambda x: json.dumps(x, separators=(",", ":")).encode())
    pending = []
    def confirm_pending():
        # flush alone is not an unambiguous per-message success signal; inspect acks.
        producer.flush(timeout=60)
        for future in pending:
            future.get(timeout=30)
        pending.clear()

    for i, row in enumerate(ordered, 1):
        pending.append(producer.send(topic, value=row, key=row["transaction_id"].encode()))
        if a.delay:
            time.sleep(a.delay)
        if a.mode == "over" and i == over_barrier:
            confirm_pending()
            print(json.dumps({"watermark_barrier": True, "sent_new_events": i,
                              "pause_seconds": a.barrier_seconds}), flush=True)
            time.sleep(a.barrier_seconds)
        if i % 200 == 0:
            confirm_pending()
            print(json.dumps({"topic": topic, "mode": a.mode, "sent": i, "total": len(ordered)}), flush=True)
    confirm_pending()
    print(json.dumps({"finished": True, "topic": topic, "mode": a.mode,
                      "sent": len(ordered), "unique_transactions": len(set(r["transaction_id"] for r in ordered))}), flush=True)
    producer.close()


if __name__ == "__main__":
    main()
