# Distributed Fraud Monitoring System — Experimental Report

Team members: _________________________________
Date and lab network: __________________________
Repository commit / archive version: ____________

## 1. Deployment and reproducibility

Deployment: [ ] Four real VMs / machines  [ ] Single-host four-node Docker testbed

VM1 IP & host: ____________   Kafka topic name: ______________
VM2 IP & host: ____________   Spark master URL: _____________
VM3 IP & host: ____________   HDFS NameNode URL: _____________
VM4 IP & host: ____________   Streamlit dashboard URL: ______

Record software versions, logical/physical CPU counts, RAM, and total runtime.

Insert architecture screenshot / UI screenshot reference here: ____________

## 2. Baseline verification (`run1`)

Actual transaction rows: _______ / expected **1990**
Actual alerts: _______ / expected **129**
APPROVE / REVIEW / BLOCK: _______ / _______ / _______ (expected 1659 / 231 / 100)
Verifier result: PASS / FAIL / ERROR (attach complete JSON)
Driver/checkpoint evidence file names: _______________________________

Do not claim PASS solely because a dashboard appears; use VM3 verifier output.

## 3. Stress experiments

| Run | Injection/action and point of failure | Verifier PASS/FAIL | Missing/extra/mismatched decisions | Missing/extra/mismatched alerts | Explanation |
| --- | --- | --- | --- | --- | --- |
| run2 | Kill executor on VM3; confirm recovery on Spark UI | ___ | ___ | ___ | ___ |
| run3 | Stop VM2 master+driver; restart with identical HDFS checkpoint | ___ | ___ | ___ | ___ |
| run4 | Swaps of events <60 sec apart | ___ | ___ | ___ | ___ |
| run5 | Defer old events by >60 sec | ___ | ___ | ___ | ___ |

## 4. Evidence inventory

For each run, attach (1) producer final count, (2) streaming driver start/finish logs, (3) VM3 verifier text + JSON, (4) Spark Master/Worker UI screenshot during relevant failure, (5) HDFS checkpoint directory screenshot, (6) one dashboard view with transaction and alert investigation.

Screenshots from your actual execution:

- Baseline: __________________________
- Executor kill & recovery: __________________________
- Spark master/driver stop & resumed query: __________________________
- Disorder <1 minute: __________________________
- Disorder >1 minute: __________________________
- Investigation dashboard: __________________________

## 5. Conclusions based on evidence (fill after running)

**Executor failure:** What tasks were re-run? What happened to output and count? __________________

**Master + driver failure:** Did the checkpoint restore progress? Any missing/duplicate rows? __________________

**Under-one-minute disorder:** Which record swaps occurred, and did verifier match? __________________

**Over-one-minute disorder:** What was the watermark when old events arrived? Did they drop? Which alerts/decisions changed? __________________

**Limits:** Single DataNode means storage is not fault tolerant. The snapshot-recomputation approach favors exact student-dataset evaluation over unrestricted scale. Runtime timestamps and actual experiment outcomes vary.

## 6. Technical answers likely to be asked in viva

- **Why event time?** Arrival time is unreliable under network delay, so the 120-second rule windows must be based on the payment's actual timestamp.
- **Why a watermark?** It bounds the tolerated disorder (1 minute) and dedup state. Spark does not guarantee *all* older events are always dropped; watermark progress is batch-based.
- **Why a 30-second slide?** Each event belongs to up to four 120-second windows. Different overlapping windows can trigger distinct alerts.
- **Why a ledger?** A late subsequent event can trigger a window containing a transaction already decided. Recomputing snapshots updates its final R2–R4 flags.
- **Why unique checkpoint per run?** Kafka offsets and Spark dedup state are different across scenarios. Reusing them accidentally invalidates evidence.
- **Why the same checkpoint for driver restart?** That is the experiment proving recovery of stream progress/state after a failure.
- **Why Iceberg?** Columnar tables with SQL MERGE and atomic snapshot replacement enable repeatable, idempotent output after failure and replay.
- **Why one Kafka partition?** Dataset order must be preserved for the clean baseline; independent partitions can advance watermark ahead of older messages and change clean results.
