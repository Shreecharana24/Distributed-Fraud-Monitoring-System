# Distributed Fraud Monitoring System

Course-project implementation of **Kafka → Apache Spark Structured Streaming (PySpark) → HDFS / Apache Iceberg → Streamlit**, with a deterministic ground-truth verifier and four reproducible stress scenarios.

**Read first:** The `docker-compose.yml` deployment provides four **logical nodes on one computer** for development. The assignment requests **four actual machines**. For strict multi-machine grading, use the additional [four-machine deployment guide](infra/multi_vm/README.md). Code and deployment scripts are complete, but an actual four-machine run, screenshots, and live integration results must be collected on your infrastructure; they are not pre-fabricated in this ZIP.

**Bug audit:** Read [reports/AUDIT_REPORT.md](reports/AUDIT_REPORT.md) before claiming a completed submission. The audited revision improves fault-injection validity, Kafka acknowledgement checks, verifier strictness, dashboard array handling and HDFS readiness; this sandbox still cannot run a real Kafka/Spark/HDFS integration test. Local checks: **27 passed, 1 skipped** (official-data test pending download).

## Quick start (one-host functional testbed) — one task per command

**Presentation rule:** every command below does exactly **one task**. Nothing is chained with `&&`, `;` or pipes, and the automation script `scripts/run_scenario.py` (which bundles many steps into one command) is **not** used. Run the commands one at a time, in order, and check each result before the next. For real four-machine mode, use the equivalent step-by-step guide in [infra/multi_vm/README.md](infra/multi_vm/README.md).

Requirements: Docker Desktop (Linux containers enabled) with Compose v2, at least 8 GB allocated to Docker (12 GB preferable), Python 3.10+, free disk space, and internet access for the first build. If `python` is unavailable on Windows, use `py -3`. Run all commands from the repository root. Do not run two experiments at the same time.

**1. Download the instructor's input and ground-truth data**
```bash
python scripts/fetch_data.py
```

**2. Build the images**
```bash
docker compose build
```

**3. Start the four nodes**
```bash
docker compose up -d
```

**4. Check that all four containers are healthy** (repeat until every service shows `healthy`)
```bash
docker compose ps
```

**5. Create the Kafka topic for `run1`**
```bash
docker compose exec vm1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server vm1:9092 --create --topic transactions-run1 --partitions 1 --replication-factor 1
```

**6. Confirm the topic exists**
```bash
docker compose exec vm1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server vm1:9092 --describe --topic transactions-run1
```

**7. Confirm no HDFS checkpoint exists yet for a new run**
```bash
docker compose exec vm3 hdfs dfs -ls /checkpoints
```

**8. Start the Spark streaming driver in the background**
```bash
docker compose exec -d vm2 bash -lc '/app/submit.sh run1 --stop-after-idle 60 >/tmp/run1.driver.log 2>&1'
```

**9. Check the driver started** (repeat until the output contains `Started run=run1`)
```bash
docker compose exec vm2 tail -n 20 /tmp/run1.driver.log
```

**10. Run the producer**
```bash
docker compose exec vm1 python3 /opt/producer.py --run-id run1 --mode baseline --delay 0.02
```

**11. Watch micro-batches commit**
```bash
docker compose exec vm2 tail -n 20 /tmp/run1.driver.log
```

**12. Confirm the driver has stopped** (prints nothing and exits with status 1 when it is gone; it stops itself after 60 s idle)
```bash
docker compose exec vm2 pgrep -f fraud_pipeline.py
```

**13. Create the reference folder in VM3**
```bash
docker compose exec vm3 mkdir -p /reference
```

**14. Copy the verifier into VM3**
```bash
docker compose cp scripts/verify.py vm3:/tmp/verify.py
```

**15. Copy the ground-truth CSVs into VM3**
```bash
docker compose cp data/ground_truth/. vm3:/reference/
```

**16. Run the ground-truth verifier on VM3**
```bash
docker compose exec vm3 /opt/spark/bin/spark-submit --master 'local[1]' --driver-memory 768m --conf spark.sql.session.timeZone=UTC --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.lake.type=hadoop --conf spark.sql.catalog.lake.warehouse=hdfs://vm3:9000/warehouse --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.12.0 /tmp/verify.py --run-id run1 --expected-dir /reference --json-report /tmp/run1.verification.json
```

**17. Create the evidence folder**
```bash
mkdir -p reports/run1
```

**18. Save the verification report**
```bash
docker compose cp vm3:/tmp/run1.verification.json reports/run1/verification.json
```

**19. Save the driver log**
```bash
docker compose cp vm2:/tmp/run1.driver.log reports/run1/spark_driver.log
```

**20. Show the HDFS checkpoint directory** (evidence)
```bash
docker compose exec vm3 hdfs dfs -ls -R /checkpoints/run1
```

**21. Show the Iceberg warehouse** (evidence)
```bash
docker compose exec vm3 hdfs dfs -ls -R /warehouse/fraud
```

Open the dashboard at **http://localhost:8501**, set **Experiment run = `run1`**. Other interfaces: Spark master http://localhost:8080, HDFS NameNode http://localhost:9870, Spark worker on VM3 http://localhost:8083 and VM4 http://localhost:8084. The verifier output (step 16) and `reports/run1/verification.json` give the **actual** baseline verdict; a passed unit test does **not** mean the distributed run passed.

## Run the remaining experiments (one task per command)

Repeat steps 5 to 21 for each experiment with a **fresh run ID** (`run2`, `run3`, `run4`, `run5`), replacing `run1` everywhere (topic `transactions-<run>`, driver log, `--run-id`, JSON file, evidence folder). Never reuse an old run ID, except the deliberate checkpoint reuse in `run3`. Only the changes below differ.

### run2 — executor failure
Use a slower producer in step 10, in terminal 1:
```bash
docker compose exec vm1 python3 /opt/producer.py --run-id run2 --mode baseline --delay 0.12
```
In terminal 2, repeat until a `Committed micro-batch` line appears:
```bash
docker compose exec vm2 grep "Committed micro-batch" /tmp/run2.driver.log
```
List the executor JVMs on VM3:
```bash
docker compose exec vm3 bash -lc "jps -l | grep CoarseGrainedExecutorBackend"
```
Kill that executor JVM (not the worker):
```bash
docker compose exec vm3 kill -9 <PID>
```
Confirm a replacement executor (new PID) appears:
```bash
docker compose exec vm3 bash -lc "jps -l | grep CoarseGrainedExecutorBackend"
```

### run3 — master and driver failure (same checkpoint reused on purpose)
Terminal 1 (step 10, slower producer):
```bash
docker compose exec vm1 python3 /opt/producer.py --run-id run3 --mode baseline --delay 0.12
```
Terminal 2, after a batch has committed:
```bash
docker compose exec vm2 grep "Committed micro-batch" /tmp/run3.driver.log
```
Record the checkpoint before the restart:
```bash
docker compose exec vm3 hdfs dfs -ls -R /checkpoints/run3
```
Stop VM2 (master and driver):
```bash
docker compose stop vm2
```
Start VM2 again:
```bash
docker compose start vm2
```
Re-submit the driver with the **same run ID, topic and checkpoint**:
```bash
docker compose exec -d vm2 bash -lc '/app/submit.sh run3 --stop-after-idle 60 >/tmp/run3.driver.log 2>&1'
```
Check it resumed:
```bash
docker compose exec vm2 tail -n 20 /tmp/run3.driver.log
```

### run4 — disorder under one minute
Step 10 becomes:
```bash
docker compose exec vm1 python3 /opt/producer.py --run-id run4 --mode within --delay 0.04
```

### run5 — disorder over one minute (late events)
Step 8 becomes (longer idle time so the driver survives the deliberate 65-second pause):
```bash
docker compose exec -d vm2 bash -lc '/app/submit.sh run5 --stop-after-idle 150 >/tmp/run5.driver.log 2>&1'
```
Step 10 becomes:
```bash
docker compose exec vm1 python3 /opt/producer.py --run-id run5 --mode over --delay 0.04
```

### Compare all runs
```bash
python scripts/compare_reports.py reports/run1/verification.json reports/run2/verification.json reports/run3/verification.json reports/run4/verification.json reports/run5/verification.json
```

`executor` kills a real Spark executor JVM on VM3 (not the worker) after the first successful batch. `master` stops and restarts VM2 (master and client-mode driver) after a committed batch, then reuses that run's **same** HDFS checkpoint. `within` swaps adjacent source events no more than 45 seconds apart; `over` defers selected old events until after the recent stream and waits 65 seconds so an earlier micro-batch can advance the watermark. Both modes preserve the original CSV rows and **do not sort the producer input**.

**Expected in principle:** a clean baseline matches the ground truth; executor and master restarts recover through Spark tasks and HDFS checkpoints; under-one-minute disorder is generally accepted; events older than the moving watermark **may** be dropped. The actual pass/fail result must come from the verifier; do not assume it in a submission.

*Optional automation (not for the presentation):* `python scripts/run_scenario.py <baseline|executor|master|within|over> --run-id <id>` performs all of the steps above in a single command, which the evaluators do not want demonstrated.

## Four-node layout

| Node | Work | Running process |
| --- | --- | --- |
| VM1 | Kafka broker and input producer | Kafka KRaft on port 9092; `app/producer.py` |
| VM2 | Spark master, driver, Kafka consumer, fraud application | Spark master on 7077; `app/fraud_pipeline.py` |
| VM3 | Single-node HDFS + Spark worker; ground-truth verifier | NameNode + DataNode on 9000; worker; temporary `scripts/verify.py` |
| VM4 | Spark worker + dashboard | Worker + Streamlit on 8501 |

Application ingestion/decision code runs on VM2 only; executors receive work over Spark; VM3 and VM4 do not carry the streaming application source. Dashboard belongs on VM4 and verifier is copied and run on VM3 as the assignment requires. HDFS uses one DataNode on VM3 (replication factor 1), as stipulated; no false claim of distributed HDFS storage.

### Pipeline diagram

```mermaid
flowchart LR
  A[VM1 Kafka producer] --> B[VM1 Kafka topic]
  B --> C[VM2 Spark Structured Streaming]
  C -->|watermark + ID dedup| D[Iceberg source ledger on VM3 HDFS]
  D -->|2-min / 30-sec event-time windows| E[Iceberg account_risk_alerts]
  D -->|R1–R5 and alert membership| F[Iceberg transaction_decisions]
  E --> G[VM4 Streamlit dashboard]
  F --> G
  E --> H[VM3 ground-truth verifier]
  F --> H
```

## Fraud rules and ground-truth behavior

| Rule | Exact requirement | Implementation |
| --- | --- | --- |
| R1 | INR transaction amount **≥ ₹50,000** | Per-transaction boolean |
| R2 | At least **5** transactions from one source account | 120-second window / 30-second slide |
| R3 | At least **2 INR** transactions from an account, **sum > ₹6,00,000** | INR-only window sum |
| R4 | At least **3** transfers to one destination from same source | Group by account/destination/window; choose highest-count qualifying destination as evidence for that window |
| R5 | ≥2 active rules = `BLOCK`; 1 = `REVIEW`; 0 = `APPROVE` | Sum R1–R4 booleans |

The instructor's ground truth has an important nuance: **an account/window alert is assigned to all transactions from that source account within that window**, even when an R4 alert's supporting transactions went to one specific destination. `supporting_transaction_ids` describes the evidence subset; `related_alert_ids` reflects the source account's active windows. An R4 window emits one highest-count destination pattern to avoid duplicate `alert_id` values. This interpretation was cross-checked against the published data and its related alert IDs.

The producer is deliberately not sorting input. The Spark stream parses the true `event_timestamp`, applies a **one-minute watermark**, then `dropDuplicatesWithinWatermark(["transaction_id"])`. A second layer of transaction-ID deduplication occurs in the Iceberg ledger's `MERGE`, so replay of old Kafka offsets does not duplicate decisions. Each completed micro-batch recomputes the two required Iceberg output tables from that ledger and publishes snapshots with Iceberg's `CREATE OR REPLACE TABLE AS SELECT`. This supports **retroactive updating** of transaction decisions when future transactions complete an overlapping window.

This is suitable for the fixed **2,000-event** educational dataset; it is not intended as a production-scale unbounded streaming implementation because the historical ledger is re-aggregated each batch. The Iceberg ledger is an extra internal table; the two marked result tables have all columns required by the assignment.

### Per-run storage layout

- Kafka topic: `transactions-run1`
- HDFS checkpoint: `hdfs://vm3:9000/checkpoints/run1`
- Iceberg catalog `lake` (Hadoop catalog), namespace `fraud` under `hdfs://vm3:9000/warehouse`
- Output tables: `lake.fraud.transaction_decisions_run1`, `lake.fraud.account_risk_alerts_run1`
- Extra durable input ledger: `lake.fraud.transactions_raw_run1`

**Only change `run1` consistently.** Use a new topic, checkpoint, and table suffix for each new experiment. The master-restart experiment is the only case that restarts with the **same** checkpoint within that experiment.

## Verification details

`scripts/verify.py` runs on VM3 and checks *every expected row and field* of both published ground-truth CSVs. It detects:

- Missing, extra, and duplicate transaction IDs / alert IDs.
- Incorrect decisions, R1–R5 flags and risk scores.
- Incorrect account/window/rule groupings, thresholds, totals, trigger transaction, explanations and supporting IDs.
- Incorrect related alert IDs and transaction-to-alert membership.

It normalizes booleans, decimals, time representations and JSON lists; it ignores only `evaluated_at` and `triggered_at`, because the reference CSV leaves these runtime timestamps blank. Exit status **0=PASS**, **2=logical mismatch**, **1=load/runtime error**. Raw comparisons and mismatch examples are saved in JSON.

**Published clean reference counts:** input 2,000 rows, 1,990 distinct transaction IDs and **129 alerts** (90 R2, 14 R3, 25 R4). Expected decisions: **1,659 APPROVE, 231 REVIEW, 100 BLOCK**. These are the expected reference data counts, **not observed Spark execution results**.

## Unit tests, reference logic, and original data

The course input and expected outputs are fetched unchanged from the instructor's [public dataset repository](https://github.com/Siya-Moghe/project-datasets/tree/main/fraud_monitoring_system). The ZIP includes the automatic downloader, pinned to source commit `f2d373cfb251fcf64ecf6b599f521429d8a58c9f`, instead of silently substituting synthetic rows for the official CSVs. It checks that the row counts are the expected 2,000/1,990/129.

```bash
python -m pip install -r requirements-dev.txt
pytest -q
```

`tests/test_reference.py` tests duplicate rejection, R1–R5 thresholds, strict `>600000`, overlapping membership, R4 pattern selection and mismatch detection. It also contains an opt-in **full official-data test**, enabled after `python scripts/fetch_data.py`, comparing an independent Python reference implementation against the two supplied CSVs. That independent script is solely a test oracle; the distributed solution runs in PySpark, not Python alone. `tests/test_runtime_helpers.py` adds producer-reordering, strict verifier parsing, timestamp-offset, and Compose-contract regression tests.

## Evidence and deliverables

For each of the five runs, collect screenshots of the Spark UI (jobs, executor availability, and restart recovery), HDFS checkpoint directory, Kafka producer output, verifier PASS/FAIL, and dashboard investigation page. The runner saves logs, checkpoint listings, and `verification.json` under `reports/runN/` automatically. Complete the narrative using the template in `reports/EXPERIMENT_REPORT_TEMPLATE.md`. No benchmark results or screenshots are fabricated in this repository.

### Troubleshooting

- **No tables in dashboard:** A streaming query must write its first nonempty micro-batch before output tables exist; inspect VM2 driver logs.
- **`Could not load Iceberg tables`:** check `docker compose ps`, HDFS via http://localhost:9870, Iceberg Maven dependency resolution and the run ID filter.
- **Driver does not start:** inspect `docker compose exec -T vm2 tail -n 200 /tmp/run1.driver.log`. Resolve Maven/Apache downloads from a network with repository access.
- **Verification fails on a baseline:** inspect differences, do not rename files to hide them. Check producer order, single Kafka partition, micro-batch watermark, and timestamp timezone. Verify `spark.sql.session.timeZone=UTC`.
- **Stream dies mid-batch:** restart the *same* run with the *same* HDFS checkpoint and Kafka topic. The ledger and output table commits are idempotent to repeated micro-batch processing.
- **HDFS NameNode fails after reset:** inspect VM3 logs; never delete HDFS persistent volumes or checkpoints while keeping an existing run's Kafka state.
- **Runtime slows as data grows:** expected for this snapshot-based educational implementation; adjust producer delay/offset trigger or use the multi-VM deployment for more resources.

## Components and version compatibility

The build pins Apache Spark **3.5.9** (Scala 2.12), Kafka **3.9.1**, Hadoop **3.4.1** and the Iceberg Spark 3.5 runtime **1.12.0**. It uses PySpark 3.5's `dropDuplicatesWithinWatermark` and Iceberg SparkCatalog SQL extensions. Apache release archives and Maven Central must be reachable on the user's environment for the first build/driver launch. The repo contains the launch scripts and deployment configuration, not binary distributions of those projects.

### Source links

- [Course specification](https://big-data-2026-supersite.super.site/projects-1/distributed-fraud-monitoring-system)
- [Published fraud datasets and ground truth](https://github.com/Siya-Moghe/project-datasets/tree/main/fraud_monitoring_system)
- [Spark Structured Streaming guide](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html)
- [Iceberg Spark DDL](https://iceberg.apache.org/docs/latest/spark-ddl/)
- [Iceberg Hadoop catalog configuration](https://iceberg.apache.org/docs/latest/spark-configuration/)
