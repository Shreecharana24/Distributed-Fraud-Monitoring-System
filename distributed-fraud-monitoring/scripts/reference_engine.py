"""Independent in-memory oracle for tests; NOT a substitute for Spark/Kafka.

Matches the instructor's alert/window semantics. On the real system the only
source of truth for the experiment remains the published CSV ground truth.
"""
from __future__ import annotations
import csv
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

DATE_FMT = "%Y-%m-%d %H:%M:%S"


def time_of(row):
    val = row["event_timestamp"].replace("Z", "+00:00").replace(" ", "T")
    t = datetime.fromisoformat(val)
    return t if t.tzinfo else t.replace(tzinfo=timezone.utc)


def derive(rows):
    unique = {}
    for row in rows:
        unique.setdefault(row["transaction_id"], row)
    items = list(unique.values())
    groups = defaultdict(list)
    for tx in items:
        t = time_of(tx)
        zero = t.replace(second=(t.second // 30) * 30, microsecond=0)
        for i in range(4):
            start = zero - timedelta(seconds=30*i)
            if start <= t < start + timedelta(minutes=2):
                groups[(tx["source_account"], start)].append(tx)
    alerts = []
    for (account, start), in_window in sorted(groups.items()):
        start_s = start.strftime(DATE_FMT)
        end_s = (start + timedelta(minutes=2)).strftime(DATE_FMT)
        alert_suffix = start.strftime("%Y%m%d%H%M%S")
        sorted_all = sorted(in_window, key=lambda x: (time_of(x), x["transaction_id"]))

        def alert(rule_id, support, count_threshold, amount=None, destination=""):
            support = sorted(support, key=lambda x: (time_of(x), x["transaction_id"]))
            count = len(support)
            if rule_id == "R2":
                explanation = f"Account made {count} transactions in a 120s window."
            elif rule_id == "R3":
                explanation = f"Account made {count} INR transactions totalling INR {amount:.2f} in a 120s window."
            else:
                explanation = f"Account sent {count} transactions to one destination in a 120s window."
            alerts.append({
                "alert_id": f"{rule_id}-{account}-{alert_suffix}",
                "rule_id": rule_id,
                "source_account": account,
                "destination_account": destination,
                "trigger_transaction_id": support[-1]["transaction_id"],
                "finding_scope": "PATTERN" if rule_id == "R4" else "WINDOW",
                "window_start": start_s,
                "window_end": end_s,
                "observed_count": count,
                "observed_amount_inr": format(amount, ".2f") if amount is not None else "",
                "count_threshold": count_threshold,
                "amount_threshold_inr": "600000.00" if rule_id == "R3" else "",
                "supporting_transaction_ids": [x["transaction_id"] for x in support],
                "explanation": explanation,
                "triggered_at": "",
            })

        if len(sorted_all) >= 5:
            alert("R2", sorted_all, 5)
        inr = [x for x in sorted_all if x["currency"].upper() == "INR"]
        amount = sum((Decimal(tx["amount"]) for tx in inr), Decimal(0))
        if len(inr) >= 2 and amount > Decimal(600000):
            alert("R3", inr, 2, amount)
        by_dest = defaultdict(list)
        for tx in sorted_all:
            by_dest[tx["destination_account"]].append(tx)
        if by_dest:
            destination, support = sorted(by_dest.items(), key=lambda kv: (-len(kv[1]), kv[0]))[0]
            if len(support) >= 3:
                alert("R4", support, 3, destination=destination)
    # Important: all account transactions in a triggered window receive its alert;
    # supporting_transaction_ids describe the exact evidence for that alert.
    by_account = defaultdict(list)
    for tx in items:
        by_account[tx["source_account"]].append(tx)
    links = defaultdict(set)
    for alert in alerts:
        start = datetime.strptime(alert["window_start"], DATE_FMT).replace(tzinfo=timezone.utc)
        end = start + timedelta(minutes=2)
        for tx in by_account[alert["source_account"]]:
            if start <= time_of(tx) < end:
                links[tx["transaction_id"]].add(alert["alert_id"])
    decisions = []
    for tx in items:
        alert_ids = sorted(links[tx["transaction_id"]])
        rules = {x.split("-", 1)[0] for x in alert_ids}
        r1 = tx["currency"].upper() == "INR" and Decimal(tx["amount"]) >= Decimal(50000)
        flags = [r1, *[f"R{i}" in rules for i in (2, 3, 4)]]
        score = sum(flags)
        decisions.append({
            "transaction_id": tx["transaction_id"], "source_account": tx["source_account"],
            "destination_account": tx["destination_account"],
            "event_timestamp": time_of(tx).strftime(DATE_FMT), "evaluated_at": "",
            "amount": tx["amount"], "currency": tx["currency"],
            **{f"r{i}_triggered": flags[i-1] for i in range(1, 5)},
            "r5_risk_score": score, "r5_block_triggered": score >= 2,
            "decision": "BLOCK" if score >= 2 else "REVIEW" if score == 1 else "APPROVE",
            "related_alert_ids": alert_ids,
        })
    return decisions, alerts


def load_transactions(path):
    with Path(path).open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))
