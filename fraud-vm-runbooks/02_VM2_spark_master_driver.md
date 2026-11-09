# VM2 Runbook: Spark Master + Driver + Kafka consumer (run captain)

**Your job:** run the Spark master, hold **all application code** (the streaming job, table creation script), submit the job as the Spark driver, and act as run captain: you announce each run and decide when to move on. There is no separate "Kafka consumer" script: the consumer is Spark's Kafka source inside your driver.

**Who depends on you:** VM3 and VM4 need the master up (S3) to start their workers. Everyone needs R0 to start each run. VM1 waits for R3 before producing. VM3 waits for R7 before verifying.

**Who you depend on:** VM3 for HDFS (S1), VM1 for Kafka (S2) and the topic (R1), VM3/VM4 for workers (S4), VM1 for R6.

## 0. Shared conventions (identical in all four runbooks)

**Hostnames** — add to `/etc/hosts` on every VM, and delete the line that maps your own hostname to `127.0.1.1` (Ubuntu adds it by default and it makes Kafka/HDFS bind to the wrong address):

| Name | Role | Runs |
|---|---|---|
| vm1 | Kafka + producer | Kafka broker, `producer.py` |
| vm2 | Brain / run captain | Spark master, Spark driver, all application code, the Kafka consumer (= Spark's Kafka source) |
| vm3 | Storage + checks | HDFS (NameNode + DataNode), Iceberg data, Spark worker, **verifier** |
| vm4 | Compute + UI | Spark worker, dashboard |

**Endpoints**

- Kafka: `vm1:9092`
- HDFS: `hdfs://vm3:9000` (NameNode UI `vm3:9870`)
- Spark master: `spark://vm2:7077` (master UI `vm2:8080`, driver UI `vm2:4040`)
- Iceberg catalog name `fraud` (Hadoop catalog), warehouse `hdfs://vm3:9000/warehouse`
- Dashboard: `vm4:8501`

**Naming for run N** (new topic, checkpoint and tables for every run; reuse only when restarting on purpose, as in Run 2):

- Topic `transactions-runN`
- Checkpoint `hdfs://vm3:9000/checkpoints/runN`
- Tables `fraud.db.transaction_decisions_runN` and `fraud.db.account_risk_alerts_runN`

**Run plan**

| Run | Scenario | Producer mode | Injection |
|---|---|---|---|
| 0 | Baseline, clean | `normal` | none |
| 1 | Kill and restart an executor | `normal` | VM4 kills an executor mid-run |
| 2 | Kill Spark master + driver, restart from same checkpoint | `normal` | VM2 kills driver and master mid-run, restarts with same checkpoint/tables |
| 3 | Out of order by less than 1 minute | `small` | none (producer creates disorder) |
| 4 | Out of order by more than 1 minute | `large` | none (producer creates disorder) |

**Hard rule:** Runs 1 to 4 do not start until Run 0's verifier verdict (R8) is PASS. If Run 0 fails, fix the cause and redo it under a new name (`run0b`, `run0c`, ...) with a fresh topic, checkpoint and tables.

**Same versions everywhere.** Pick one set and use it on every VM. For example: Java 17, Spark 3.5.x (Scala 2.12), the matching `iceberg-spark-runtime-3.5_2.12` jar, the matching `spark-sql-kafka-0-10_2.12` package, Kafka 3.7.x, Hadoop 3.3.x, and the same Python minor version (for example 3.10) on vm2, vm3 and vm4. Check the compatibility tables of each project before installing. Set the timezone to UTC in every Spark session (`spark.sql.session.timeZone=UTC`).

## 1. How to read this runbook

- Steps are in the order you do them.
- **WAIT FOR `<gate>`** means stop and do nothing on that task until the gate owner posts DONE in the team chat.
- **SIGNAL `<gate>`** means post `<gate> DONE - <VM> - <one-line detail>` in the team chat (for example `S4 DONE - VM3 - worker registered, 2 cores 2g`).
- A gate can be re-opened (`S4 BROKEN - VM4 - worker lost`). Pause the dependent steps until it is fixed.
- Setup (S0 to S6) happens once. The run loop (R0 to R9) repeats for Runs 0 to 4.
- The VM2 owner is the **run captain**: announces each run, decides when to move on.

## 2. Gates

**Setup gates (once)**

| Gate | Meaning | Posted by |
|---|---|---|
| S0 | OS prep done on that VM (Java, hosts file, clock sync, firewall, files in place) | each VM, for itself |
| S1 | HDFS is up: NameNode and DataNode healthy, directories created | VM3 |
| S2 | Kafka broker is up and reachable from vm2, vm3, vm4 | VM1 |
| S3 | Spark master is up | VM2 |
| S4 | Both Spark workers are registered with the master (2 workers ALIVE in the master UI) | VM3 and VM4 post their own part, VM2 confirms |
| S5 | Smoke test passed (Kafka to Spark to Iceberg on HDFS) and `vtest` tables created | VM2 |
| S6 | Verifier proven on the `vtest` tables and dashboard proven on the `vtest` tables. Setup signed off | VM3 and VM4 |

**Run gates (for each run N)**

| Gate | Meaning | Posted by |
|---|---|---|
| R0 | Run announced: run number, scenario, producer mode | VM2 (captain) |
| R1 | Kafka topic `transactions-runN` created and empty | VM1 |
| R2 | Iceberg tables for run N created | VM2 |
| R3 | Streaming job running and idle, waiting for data | VM2 |
| R4 | Producer started | VM1 |
| R5 | Injection point reached (about 40 to 50 percent of events sent). Runs 1 and 2 only | VM1 |
| R5b | Recovery complete (new executor working, or job restarted and resumed). Runs 1 and 2 only | VM2 |
| R6 | Producer finished, including the flush marker | VM1 |
| R7 | Stream drained and stopped | VM2 |
| R8 | Verifier verdict (PASS or FAIL plus the top differences) | VM3 |
| R9 | Evidence collected by every VM, run closed | all four |

**Dependency map (who waits for whom)**

```
Setup:  S0(all) -> S1(VM3) ; S0 -> S2(VM1) ; S1+S2 -> S3(VM2) -> S4(VM3+VM4) -> S5(VM2, needs VM1 to send test rows) -> S6(VM3+VM4)
Run N:  R0(VM2) -> R1(VM1) -> R2(VM2) -> R3(VM2) -> R4(VM1) -> [R5(VM1) -> injection -> R5b(VM2)] -> R6(VM1) -> R7(VM2) -> R8(VM3) -> R9(all)
```


## Part A. One-time setup

### A1. Prepare the VM (then SIGNAL S0)

1. Install Java 17, Spark 3.5.x (same build as vm3/vm4), Python 3.x (same minor version as vm3/vm4), and `pip install pyspark` matching the Spark version if you want local testing.
2. Fix `/etc/hosts`, enable clock sync, open the ports in the table below (or allow all traffic from the other three VMs).
3. Create `~/fraud-app/` (code), `~/logs/`.
4. In `conf/spark-defaults.conf` set:
   ```
   spark.driver.host                vm2
   spark.driver.port                40000
   spark.blockManager.port          40001
   spark.sql.session.timeZone       UTC
   spark.sql.shuffle.partitions     4
   spark.executor.cores             2
   spark.cores.max                  4
   spark.executor.memory            1g
   ```
   Fixed driver ports matter: executors on vm3 and vm4 connect *back* to your driver, and a random port will be blocked by a firewall.
5. In `conf/spark-env.sh`: `SPARK_MASTER_HOST=vm2`, `SPARK_LOCAL_IP=<vm2 IP>`.
6. SIGNAL S0.

| Port | Use |
|---|---|
| 7077 | Spark master |
| 8080 | Master UI |
| 4040 | Driver UI |
| 40000, 40001 | Driver RPC, block manager |

### A2. Check HDFS and Kafka from here

1. **WAIT FOR S1.** Prove the HDFS path from vm2 with a tiny PySpark test: write and read a text file at `hdfs://vm3:9000/tmp/vm2-test`. Tell VM3 if it fails (usually DataNode ports or NameNode bound to 127.0.0.1).
2. **WAIT FOR S2.** Run `nc -vz vm1 9092`. Post the result in chat so VM1 can SIGNAL S2.

### A3. Start the Spark master (then SIGNAL S3)

```
$SPARK_HOME/sbin/start-master.sh
```
Open `http://vm2:8080`, confirm the URL shows `spark://vm2:7077`. SIGNAL S3.

### A4. Confirm workers (S4)

**WAIT FOR** VM3 and VM4 to post their worker lines. Refresh the master UI: you must see **2 workers ALIVE** (vm3 and vm4, 2 cores each). Post `S4 DONE - VM2 confirmed 2 workers`.

### A5. Write the application (do this while others set up)

Files in `~/fraud-app/` (workers have none of these; Spark ships what they need):

- `create_tables.py --run N`: creates both Iceberg tables with `CREATE TABLE IF NOT EXISTS` using the appendix schemas. Never use DROP.
- `fraud_stream.py --run N`: the streaming job.
- `run_job.sh N`: wraps the `spark-submit` below so the command is identical every time (Run 2 depends on that).

Spark packages and Iceberg: use `--packages` once with internet so Ivy caches them under `~/.ivy2`, then keep the cache.

```
spark-submit \
  --master spark://vm2:7077 --deploy-mode client \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:<spark-version>,org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:<iceberg-version> \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.fraud=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.fraud.type=hadoop \
  --conf spark.sql.catalog.fraud.warehouse=hdfs://vm3:9000/warehouse \
  fraud_stream.py --run N
```

**Design notes for `fraud_stream.py`** (these are your decisions; the points below are the traps):

1. **Read the ground truth CSVs first** (VM3 has them). Settle edge conventions before coding: is a window's end exclusive, how R3's "over 6,00,000" compares (strictly greater), what R4's `finding_scope` PATTERN versus WINDOW means, which transaction counts as `trigger_transaction_id`.
2. **Parse:** `from_json` with an explicit schema; cast `event_timestamp` to a timestamp in UTC. Spark source: `subscribe=transactions-runN`, `startingOffsets=earliest`.
3. **Watermark:** `withWatermark("event_ts", "1 minute")`, applied **before** the deduplication and windows.
4. **Drop the flush marker after the watermark step** (`transaction_id` starting with `FLUSH-`). The watermark still sees its timestamp and advances; no table receives the row.
5. **Duplicates:** the same `transaction_id` must never be counted or decided twice. Use `dropDuplicatesWithinWatermark` or `dropDuplicates` on `transaction_id`; for 2,000 rows state size is irrelevant, so justify your choice.
6. **R1:** per row, INR and amount >= 50,000.
7. **R2, R3, R4:** 2-minute window sliding every 30 seconds (`window(event_ts, "2 minutes", "30 seconds")`) grouped by source account (R4: source + destination); R3 only on INR rows. Append output mode: a window is emitted only after its end plus the watermark, so alerts appear with delay. Build `alert_id` **deterministically** (hash of rule_id, source, destination, window_start, window_end) so a replayed batch produces the same IDs.
8. **Decisions (the hard part):** a transaction's R2 to R4 flags depend on every window that contains it, so its final decision can only be written once the last of those windows has closed. Plan for decisions to appear a few minutes of event time after the payment (`evaluated_at` records when). Candidate approaches: a stream-stream join between deduplicated transactions and alerts with time-range conditions and watermarks, or a second query over the same deduplicated stream. Prototype this early on a 200-row slice and compare with ground truth.
9. **Idempotent sinks.** Write with `foreachBatch` and `MERGE INTO` keyed on `transaction_id` (decisions) and `alert_id` (alerts), or use the Iceberg streaming sink. If a batch is replayed after a crash (Run 2), it must not create duplicates.
10. **Checkpoint:** `hdfs://vm3:9000/checkpoints/runN`, never a local path. Trigger every 10 seconds (your choice).
11. Print enough in the driver log for evidence: batch ids, input rows, watermark.

### A6. Smoke test (then SIGNAL S5)

1. **WAIT FOR S1, S2 and S4.**
2. Run a minimal job (Kafka topic `smoke` to an Iceberg table `fraud.db.smoke` using a checkpoint under `hdfs://vm3:9000/checkpoints/smoke`). Post "smoke stream running" so VM1 sends 10 rows.
3. Query `fraud.db.smoke`: 10 rows present. Stop the job.
4. Create the two real-schema tables for verifier and dashboard testing: `python create_tables.py --run vtest`. Post "vtest tables ready" so VM3 can load the ground truth into them.
5. SIGNAL S5. **WAIT FOR S6.**

## Part B. Run loop (Run 0, 1, 2, 3, 4)

1. **Pre-flight, then SIGNAL R0.** Check: master UI shows 2 workers ALIVE, HDFS NameNode UI is up, `nc -vz vm1 9092` works. Announce `R0 DONE - run N - <scenario> - mode <normal|small|large>` (run plan in section 0). Remember the hard rule: no Runs 1 to 4 until Run 0 is PASS.
2. **WAIT FOR R1** (topic exists).
3. `python create_tables.py --run N`. SIGNAL R2 (tell VM3 and VM4 the table names).
4. `./run_job.sh N`. In the driver UI (`vm2:4040`) check the Structured Streaming tab shows the query ACTIVE and the log shows batch 0 with 0 input rows. SIGNAL R3. Screenshot the Executors tab (two executors, one per worker).
5. **WAIT FOR R4.** Watch input rate, batch durations and the watermark advance. Screenshot at start and mid-run.
6. **Run 1:** **WAIT FOR R5.** VM4 kills an executor (see VM4 runbook). Watch the Executors tab: the executor is marked dead and the master launches a replacement; failed tasks are retried; the query stays ACTIVE. Screenshot before, during, after. When the replacement executor has completed at least one batch, SIGNAL R5b.
7. **Run 2:** **WAIT FOR R5.** Do the kill-and-restart exactly like this:
   1. Screenshot the driver UI and note the last completed batch id. Ask VM3 to `hdfs dfs -ls` the `offsets` and `commits` folders of the checkpoint and post the listing.
   2. Kill the driver first (`kill` the `spark-submit` process), then stop the master (`$SPARK_HOME/sbin/stop-master.sh`).
   3. Wait about 30 to 60 seconds. The producer keeps sending, so Kafka accumulates a backlog.
   4. `$SPARK_HOME/sbin/start-master.sh`. **WAIT** until VM3 and VM4 post that their workers re-registered (they retry on their own; if not within a minute they restart them). Confirm 2 workers ALIVE.
   5. Resubmit the **identical** command: `./run_job.sh 2`. Same topic, same checkpoint, same tables. Do not drop or recreate anything.
   6. Confirm in the log that batch ids continue after the last committed one and the Kafka source resumes from the checkpointed offset. Screenshot. SIGNAL R5b.
8. **WAIT FOR R6** (producer done). Drain check: the Kafka source's end offset equals 2,001, the watermark has passed the flush marker, and the last 2 to 3 batches report 0 input rows. Then stop the job (Ctrl+C on `spark-submit`). SIGNAL R7. Note the stop time.
9. **WAIT FOR R8.** Read the verdict. If Run 0 is FAIL, stop and debug before any experiment.
10. Collect evidence, SIGNAL R9 when all four VMs have posted theirs.

## Evidence checklist (per run)

- Master UI with 2 workers (before the run; Run 2 also right after master restart)
- Driver UI: Structured Streaming tab (running, mid-run, drained), Executors tab, Jobs/Stages with any failed tasks
- `spark-submit` command used (must match across the Run 2 restart)
- Driver log excerpt: batch ids, watermark, and for Run 2 the resume message
- Run 1: executor lost and replacement events. Run 2: batch id before kill and after restart

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| "Initial job has not accepted any resources" | workers not registered, or requested memory/cores larger than a worker offers |
| Executors start then die, "connection refused" to vm2:40000 | firewall blocking the fixed driver ports, or `spark.driver.host` wrong |
| Python worker errors / version mismatch | different Python minor version on vm3 or vm4, or Python missing there |
| ClassNotFound for Iceberg/Kafka | `--packages` not given in the submit, or Ivy cache missing |
| "no datanode available" on write | HDFS DataNode ports blocked, or vm3 name resolves to 127.0.1.1 |
| Job refuses to start after you edit the code | checkpoint from an older query plan: use a new run name (only Run 2 reuses a checkpoint, with unchanged code) |
