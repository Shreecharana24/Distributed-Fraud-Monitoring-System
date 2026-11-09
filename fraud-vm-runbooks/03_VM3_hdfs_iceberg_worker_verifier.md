# VM3 Runbook: HDFS + Iceberg storage + Spark worker + Verifier

**Your job:** run single-node HDFS (NameNode and DataNode) where Iceberg tables and all checkpoints live, run a Spark worker, and own the **verifier** that judges every run against the ground truth. You also keep the final results table.

**Who depends on you:** everyone needs HDFS (S1) first. VM2 needs your worker for S4. VM4's dashboard reads tables from your HDFS. Nobody can close a run without your verdict (R8).

**Who you depend on:** VM2 for the master (S3, before you can start the worker), VM2 for table creation (S5, R2), VM2 for R7 before you verify.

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

1. Install Java 17, Hadoop 3.3.x, Spark 3.5.x (same build as vm2/vm4), Python 3.x (same minor version as vm2/vm4), plus `pip install pyspark pandas` for the verifier.
2. Fix `/etc/hosts` (remove the `127.0.1.1` line for vm3), enable clock sync.
3. Firewall: allow all traffic from the other three VMs, or at least 9000, 9870, 9864, 9866, 9867, 8081 plus the ephemeral ports executors use.
4. Copy the ground truth files to `/data/ground_truth/` and **open them**: note exact column names and how they store lists (for example `supporting_transaction_ids`). Share the conventions with VM2 (window end exclusive or not, how ties are labelled) because the streaming job must match them.
5. SIGNAL S0.

### A2. Set up HDFS on a single node (then SIGNAL S1)

`core-site.xml`: `fs.defaultFS = hdfs://vm3:9000`

`hdfs-site.xml`:

```
dfs.replication            = 1          (one DataNode only)
dfs.namenode.name.dir      = file:///data/hdfs/name
dfs.datanode.data.dir      = file:///data/hdfs/data
dfs.namenode.rpc-bind-host = 0.0.0.0    (so other VMs can connect)
dfs.permissions.enabled    = false      (lab setup; avoids user-name clashes with VM2/VM4)
```

```
hdfs namenode -format                  # ONCE ONLY
hdfs --daemon start namenode
hdfs --daemon start datanode
hdfs dfsadmin -report                  # expect 1 live datanode
hdfs dfs -mkdir -p /warehouse /checkpoints /tmp
```

Open `http://vm3:9870` and confirm the DataNode is live and the NameNode has left safe mode. SIGNAL S1. Ask VM2 to run the small write/read test (their step A2) and wait for their OK.

### A3. Start your Spark worker (then SIGNAL S4, your part)

1. **WAIT FOR S3.**
2. `conf/spark-env.sh`: `SPARK_WORKER_CORES=2`, `SPARK_WORKER_MEMORY=2g`, `SPARK_LOCAL_IP=<vm3 IP>`.
3. `$SPARK_HOME/sbin/start-worker.sh spark://vm2:7077`
4. Check the worker log for "Successfully registered with master". SIGNAL `S4 DONE - VM3 - worker registered`. This worker holds no application code; Spark ships what it needs.

### A4. Build the verifier (do it while waiting; it is your main deliverable)

`verify.py --run N [--late-events late_events_run4.csv]` on vm3. It reads the two Iceberg tables through its **own** local PySpark session (`local[2]`, the same `fraud` Hadoop catalog configuration) and not through the cluster, so it still works when the Spark master is dead. It compares against the ground truth and must say automatically and clearly whether the output is right.

Checks to include:

| # | Check |
|---|---|
| C1 | Row count of `transaction_decisions` equals ground truth (unique transaction_ids) |
| C2 | No `transaction_id` appears twice in decisions (duplicates never decided twice) |
| C3 | No missing and no extra transaction_ids versus ground truth |
| C4 | For matching transactions: `decision`, `r1`..`r4_triggered`, `r5_risk_score`, `r5_block_triggered` equal ground truth |
| C5 | Alerts: no duplicate `alert_id`, no duplicate (rule, source, destination, window_start, window_end) |
| C6 | Alert set equals ground truth by key: report missing and extra alerts |
| C7 | Alert fields on matching alerts: `observed_count`, `observed_amount_inr`, thresholds, supporting transaction set |
| C8 | Referential integrity: every `related_alert_id` exists in alerts; every supporting transaction exists in decisions |
| C9 | The flush marker (`FLUSH-*` / `__FLUSH__`) is absent from both tables |
| C10 | Summary of decision differences as a matrix (ground truth decision versus system decision) |

Output: a readable console report, a last line `RESULT: PASS` or `RESULT: FAIL`, exit code 0 or 1, and `~/verifier_reports/runN.txt` plus `runN.json` with counts per check and the first 20 offending examples per check. With `--late-events`, also state how many missing or different rows are explained by events the producer made more than 1 minute late.

**Prove the verifier before trusting it:**

1. **WAIT FOR S5** (vtest tables exist). Load the ground truth into `fraud.db.transaction_decisions_vtest` and `fraud.db.account_risk_alerts_vtest`. Run `verify.py --run vtest`: it must say PASS.
2. Damage the tables on purpose (delete a few rows, flip a decision, duplicate a row, change an observed_count). Each must make it FAIL and name the problem.
3. Restore the clean data, then SIGNAL `S6 DONE - VM3 - verifier proven`. VM4 uses the same `vtest` tables for the dashboard, so keep them clean once VM4 asks.

## Part B. Run loop (Run 0, 1, 2, 3, 4)

1. **WAIT FOR R0.** Note run number and scenario.
2. **WAIT FOR R2.** Confirm both tables exist and are empty. Confirm `hdfs dfs -ls /checkpoints/runN` does **not** exist yet (fresh run; Run 2's restart reuses it on purpose). Check free space in the NameNode UI.
3. **WAIT FOR R3, then watch.** Screenshot the NameNode UI. As batches run, list the checkpoint: `hdfs dfs -ls -R /checkpoints/runN`. `offsets/<batch>` files contain the watermark for that batch (`batchWatermarkMs`) and `commits/<batch>` marks completed batches; both are useful evidence of what the stream did.
4. **Run 1:** you only observe. Keep your worker log; note whether an executor on vm3 is affected (it should not be).
5. **Run 2:** at VM2's request, list `offsets` and `commits` before the kill and again after the restart and post both. After the master restarts, confirm your worker re-registers ("Successfully registered with master" in the log). If not within a minute: restart your worker. Post `S4 DONE - VM3 - re-registered`.
6. **WAIT FOR R7** (stream stopped, so tables are stable). Run:
   ```
   python verify.py --run N                                  # Runs 0-3
   python verify.py --run 4 --late-events late_events_run4.csv   # Run 4
   ```
   Post the verdict and the headline numbers (missing, extra, mismatched, duplicates). SIGNAL R8. Run 0 FAIL means everyone stops and debugs.
7. Add a row to the results table (below), save evidence into `~/evidence/runN/`, **WAIT FOR R9**.

## Results table (you maintain it; this becomes the report's experiment section)

| Run | What we did | Time of injection | Verifier result | What changed versus ground truth | Conclusion (worked, did not, or what happened) | Evidence files |
|---|---|---|---|---|---|---|
| 0 | baseline | none | | | | |
| 1 | executor kill | | | | | |
| 2 | master + driver kill, same checkpoint | | | | | |
| 3 | disorder under 1 min | | | | | |
| 4 | disorder over 1 min | | | | | |

Write conclusions from what the verifier and the Spark UI actually show. Hypotheses to test, not to assume: Runs 1 and 3 should match ground truth; Run 2 should match only if sinks are idempotent; Run 4 should deviate, and the late-events file should explain the deviation.

## Evidence checklist (per run)

- NameNode UI; `hdfs dfs -ls -R /checkpoints/runN` (and the Run 2 before/after listings)
- Verifier console output and `runN.txt`/`runN.json`
- Table row counts, if you add a quick check

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| "Connection refused" to vm3:9000 from other VMs | NameNode bound to 127.0.0.1: check `/etc/hosts` and `dfs.namenode.rpc-bind-host` |
| NameNode stays in safe mode | DataNode not registered yet; check DataNode log and hostname resolution |
| Writes fail with "could not be replicated to 1 datanode" | DataNode port 9866 blocked or full disk |
| Verifier cannot read tables | catalog name or warehouse path differs from VM2's configuration; copy VM2's `fraud.*` settings exactly |
| Worker does not register | wrong master URL or vm2 firewall; check worker log |
