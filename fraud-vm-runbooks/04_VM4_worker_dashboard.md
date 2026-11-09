# VM4 Runbook: Spark Worker + Dashboard

**Your job:** run the second Spark worker and build the dashboard (Streamlit suggested). In Run 1 you also carry out the executor kill.

**Who depends on you:** VM2 needs your worker for S4. Run 1 needs you to kill the executor at R5. S6 needs your dashboard proven.

**Who you depend on:** VM2 for the master (S3), VM3 for HDFS (S1) and the `vtest` tables (S5/S6), VM2 for table names (R2), VM1 for R4/R5.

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

1. Install Java 17, Spark 3.5.x (same build as vm2/vm3) and Python 3.x (same minor version as vm2/vm3). Workers hold **no application code**, but they do need Spark and the matching Python.
2. Create a venv for the dashboard: `streamlit`, `pandas`, `plotly` (or `altair`), `pyspark` (same version as the cluster).
3. Fix `/etc/hosts` (remove the `127.0.1.1` line for vm4), enable clock sync, open port 8501 (dashboard) and allow all traffic from the other VMs.
4. Memory: the worker takes 2g and the dashboard's Spark session about 1g, so size the VM accordingly.
5. SIGNAL S0.

### A2. Start your Spark worker (then SIGNAL S4, your part)

1. **WAIT FOR S3.**
2. `conf/spark-env.sh`: `SPARK_WORKER_CORES=2`, `SPARK_WORKER_MEMORY=2g`, `SPARK_LOCAL_IP=<vm4 IP>`.
3. `$SPARK_HOME/sbin/start-worker.sh spark://vm2:7077`; check the log for "Successfully registered with master".
4. SIGNAL `S4 DONE - VM4 - worker registered`.

### A3. Check you can read HDFS (do before building the data layer)

**WAIT FOR S1.** From your venv, start a local PySpark session and read any small file under `hdfs://vm3:9000/tmp/`. If it fails, tell VM3 (usually DataNode ports or hostname resolution).

### A4. Build the dashboard (while waiting for S5)

**Data layer.** One cached local Spark session (`local[2]`, driver memory 1g) configured with the same `fraud` Hadoop catalog as VM2 (`spark.sql.catalog.fraud.type=hadoop`, warehouse `hdfs://vm3:9000/warehouse`, Iceberg runtime jar, UTC timezone). It reads the two tables for the chosen run, converts to pandas and caches results for about 10 seconds. It reads Iceberg directly, so the dashboard keeps working even when the Spark master is down (useful in Run 2). A sidebar **run selector** (`vtest`, `run0`, `run1` ...) chooses the table pair.

**Required features** (from the assignment):

| Requirement | Notes |
|---|---|
| Filters: time range, account, rule | Rule filter covers R1 to R4: R1 from `r1_triggered` on decisions, R2 to R4 from `rule_id` on alerts |
| KPIs: transactions, alerts, flagged accounts | Write down your definitions on the page (for example: flagged account = has at least one alert, or a REVIEW/BLOCK transaction) |
| Chart: alerts by rule | Bar chart |
| Chart: transaction and alert volume per minute | Line chart with two series; state which timestamp each uses (event_timestamp for transactions, window_end or triggered_at for alerts) |
| Table: flagged accounts | Account, transactions, alerts, rules hit, worst decision, total amount |
| Table: alert details | All main alert columns |
| Investigation view for a selected alert | Shows the explanation, the supporting transactions (join to decisions) and the account's last 20 transactions by event_timestamp |
| Clear error message if data cannot load | `st.error` that names the table and run and shows the exception; also graceful "no data yet" for empty tables |

Also show "last refreshed" and "data up to event time X", and an auto-refresh toggle for use during a run.

### A5. Prove the dashboard (then SIGNAL S6, your part)

1. **WAIT FOR S5** and for VM3's note that the ground truth is loaded into the `vtest` tables.
2. Point the dashboard at `vtest`. Check every feature in the table against the data. Trigger the error state on purpose (select a run that does not exist) and screenshot the message.
3. SIGNAL `S6 DONE - VM4 - dashboard proven on vtest`. Tell VM3 you are finished with the `vtest` tables, so they are free to be modified again.

## Part B. Run loop (Run 0, 1, 2, 3, 4)

1. **WAIT FOR R0.** Note run number and scenario.
2. **WAIT FOR R2.** Select run N in the dashboard. Tables are empty: it must show a calm "no data yet", not crash.
3. **WAIT FOR R4.** Watch the dashboard during the run. Alerts and decisions appear with a delay (windows close after window end plus watermark). Screenshot early, mid-run, and after drain.
4. **Run 1 (executor kill), at R5:**
   1. On vm4: `jps -l` or `ps aux | grep CoarseGrainedExecutorBackend`. Identify the executor of the **current** application (its command line mentions the master `vm2` and the application id shown in `vm2:8080`). Do not touch the Worker process or the Streamlit/dashboard JVM.
   2. If no executor is running here (check the Executors tab at `vm2:4040`), ask VM2 and kill the one on vm3's worker instead, and tell VM3.
   3. Note the time, then `kill -9 <pid>`. Post `EXECUTOR KILLED at HH:MM:SS on vm4, pid <pid>`.
   4. Watch the worker log (`logs/` under `$SPARK_HOME`) for the executor exit and relaunch. Screenshot it. VM2 posts R5b when the replacement is working.
5. **Run 2 (master + driver kill):** your worker stays up. After VM2 restarts the master, check your worker log for "Successfully registered with master" again. If it has not re-registered within a minute, restart it (`stop-worker.sh` then `start-worker.sh spark://vm2:7077`). Post `S4 DONE - VM4 - re-registered`. Screenshot the dashboard **during** the outage: it should show stale but valid data and not crash.
6. **WAIT FOR R8.** After the verdict, take final dashboard screenshots: full page with filters applied, KPIs, both charts, both tables, and the investigation view for one selected alert.
7. Save evidence in `~/evidence/runN/`, post yours, **WAIT FOR R9**.

## Evidence checklist (per run)

- Dashboard screenshots: during, after; the investigation view; the error state (once, from setup)
- Run 1: process list before the kill, kill command and timestamp, worker log around the exit and relaunch
- Run 2: dashboard during the outage, worker re-registration log lines

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| Worker not registering | wrong master URL or vm2 firewall; check worker log |
| Dashboard cannot reach HDFS | DataNode ports blocked, or vm3 resolves to 127.0.1.1 |
| Dashboard errors while a job is writing | Iceberg metadata changed mid-read: retry the read once, and show the error message if it persists |
| Dashboard slow | forgot caching, or Spark session recreated on every rerun: cache the session with `st.cache_resource` |
| Python/PySpark mismatch on the worker | different Python minor version than vm2 |
| Port 8501 unreachable | firewall or Streamlit bound to localhost: start with `--server.address 0.0.0.0` |
