# VM1 Runbook: Kafka broker + Producer

**Your job:** run the Kafka broker and own the producer that replays `transactions.csv`. The producer is the clock of every run: nothing flows until you start it, and in Runs 3 and 4 you create the disorder.

**Who depends on you:** everyone needs Kafka up (S2) before the smoke test. VM2 cannot start the streaming job until you create the topic (R1). VM2 waits for R6 before it drains and stops the stream.

**Who you depend on:** VM2 (tells you when the stream is running: R3), VM2 again for run numbers (R0).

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

1. Install Java 17 (or whatever your Kafka release requires), Python 3 and `pip install kafka-python` (or `confluent-kafka`).
2. Fix `/etc/hosts` as described in section 0. Turn on clock sync (`chrony` or `systemd-timesyncd`) so timestamps in logs and screenshots agree across VMs.
3. Open inbound TCP 9092 from vm2, vm3 and vm4 (simplest: allow all traffic from the other three VMs' IPs).
4. Put `transactions.csv` in `/data/`. Open it and check: header columns, 2,000 data rows, and **whether rows are already in event_timestamp order** (a five-line pandas check). Post the answer in chat. The ground truth assumes events delivered in order, so if the file is not time-ordered the team must decide how Run 0 sends it. Do not sort it silently.
5. SIGNAL S0.

### A2. Start Kafka in KRaft mode, single broker (then SIGNAL S2)

`config/kraft/server.properties`:

```
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@vm1:9093
listeners=PLAINTEXT://0.0.0.0:9092,CONTROLLER://vm1:9093
advertised.listeners=PLAINTEXT://vm1:9092
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
log.dirs=/var/lib/kafka-logs
num.partitions=1
auto.create.topics.enable=false
```

```
KAFKA_CLUSTER_ID=$(bin/kafka-storage.sh random-uuid)
bin/kafka-storage.sh format -t $KAFKA_CLUSTER_ID -c config/kraft/server.properties   # once only
bin/kafka-server-start.sh -daemon config/kraft/server.properties
bin/kafka-topics.sh --bootstrap-server vm1:9092 --list
```

- `advertised.listeners` must say `vm1:9092`, not `localhost`. The broker hands this address back to Spark on vm2, and a wrong value shows up as timeouts there.
- Ask VM2 (or VM3/VM4) to run `nc -vz vm1 9092` as proof, then SIGNAL S2.
- Leave the broker running for the whole project. Never restart it between runs.

### A3. Build `producer.py` (do this while waiting for S3/S4)

Arguments:

| Argument | Meaning |
|---|---|
| `--run N` | run number, used for the topic name `transactions-runN` and log file names |
| `--mode normal\|small\|large` | no disorder, disorder under 1 minute, disorder over 1 minute |
| `--rate R` | events per second (start with 8: 2,000 events take about 4 minutes) |
| `--seed S` | random seed so a disorder run is reproducible |
| `--limit K` | send only the first K rows (smoke test) |
| `--topic T` | override the topic (smoke test) |

Behaviour:

1. Reads `/data/transactions.csv` row by row in **file order**. It never sorts. Each row becomes one JSON message with all original columns, `event_timestamp` passed through as a string, `acks=all`.
2. Sends at a steady `--rate`, continuously, until done. Pacing is wall-clock only. All fraud logic is based on `event_timestamp`, so a slow replay does not change the correct answer.
3. Writes `producer_runN.log` with one line per event: send time, transaction_id, event_timestamp, delay applied. Prints progress every 100 events.
4. At the end it sends one **flush marker**: `transaction_id=FLUSH-runN`, `source_account=__FLUSH__`, `event_timestamp` = (largest event_timestamp in the file) + 10 minutes, other fields filled with harmless values. Why: with a watermark in append mode, the last windows only close when event time moves past them. Without a later event, the final alerts would never be written. VM2 filters this marker out before it reaches any table, and the verifier checks that it is absent. Mention this trick in your project report.
5. Prints a summary: events sent, flush sent, elapsed time.

**Disorder modes (Runs 3 and 4).** The trick is to reorder in *event time*, so the result does not depend on wall-clock speed:

- Give every row a delay `d` (seconds of event time) and send rows ordered by `event_timestamp + d`, still at the steady rate.
- Lateness of a row is then at most `d` (the newest event time seen when the row is sent is never above `event_timestamp + d`).
- `small` (Run 3): every row gets `d` uniform in [0, 45]. All lateness stays under 1 minute, so everything should still count.
- `large` (Run 4): about 10 percent of rows get `d` uniform in [90, 150], the rest get 0. Those rows arrive more than 1 minute behind the watermark. Write the list of affected transaction_ids to `late_events_runN.csv` (id, event_timestamp, delay) and give it to VM3 so the verifier can explain differences.
- The flush marker is always sent last.
- For `normal`, no delay and no reordering, exactly file order.

### A4. Smoke test (part of S5)

1. `bin/kafka-topics.sh --create --topic smoke --partitions 1 --replication-factor 1 --bootstrap-server vm1:9092`
2. **WAIT FOR** VM2 to post "smoke stream running" (VM2 needs S3 and S4 first).
3. `python producer.py --run smoke --topic smoke --limit 10 --rate 2` and tell VM2 "10 rows sent".
4. **WAIT FOR S5, then S6.** Nothing else for you until R0.

## Part B. Run loop (repeat for Run 0, 1, 2, 3, 4)

1. **WAIT FOR R0.** Note the run number N and the mode (see run plan).
2. Create the topic:
   ```
   bin/kafka-topics.sh --bootstrap-server vm1:9092 --create --topic transactions-runN --partitions 1 --replication-factor 1
   bin/kafka-topics.sh --bootstrap-server vm1:9092 --describe --topic transactions-runN
   ```
   One partition keeps the baseline strictly in order. Keep the same partition count in all runs so results are comparable. SIGNAL R1.
3. **WAIT FOR R3** (VM2 has the stream running and idle). Do not start earlier, so the evidence shows the job running before data arrives.
4. Start the producer in a terminal that stays visible (screenshot it):
   ```
   python producer.py --run N --mode <normal|small|large> --rate 8 --seed 42
   ```
   SIGNAL R4.
5. **Runs 1 and 2 only:** when about half the events are sent (around event 900 to 1000), SIGNAL R5 and keep producing. In Run 2 the producer **keeps running while VM2 kills and restarts Spark**, so a backlog builds in Kafka and the restart has something to catch up on. Do not pause it.
6. When the producer finishes (flush sent), check totals with:
   ```
   bin/kafka-run-class.sh kafka.tools.GetOffsetShell --bootstrap-server vm1:9092 --topic transactions-runN
   ```
   Expect 2,001 (2,000 rows including duplicates, plus the flush marker). SIGNAL R6 with that number.
7. Collect evidence (below), then **WAIT FOR R9**. Never delete the topic; it is evidence.

## Evidence checklist (screenshots and files, per run)

- Producer terminal: start, mid-run progress, final summary
- `--describe` of the topic and the final GetOffsetShell output
- `producer_runN.log`, and `late_events_run4.csv` for Run 4
- Run 1 and 2: time of R5 (when you announced it)

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| Spark on vm2 times out connecting to Kafka | `advertised.listeners` not `vm1:9092`, or `/etc/hosts` maps vm1 to 127.0.1.1 |
| `Topic already exists` | wrong run number; do not reuse a topic unless restarting on purpose |
| Producer much slower than expected | lower `linger`/batch settings, or CPU contention; the rate only affects duration, not correctness |
| Offsets total 2,000 instead of 2,001 | flush marker not sent |
