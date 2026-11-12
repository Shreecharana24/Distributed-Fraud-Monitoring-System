# Strict four-machine mode (Linux VMs) — one task per command

Use this mode if your evaluator requires **four actual networked machines**. The root-level `docker-compose.yml` runs four isolated nodes on **one physical host** and is only a functional development stand-in.

**Presentation rule used in this guide:** every command below performs exactly **one task**. Nothing is chained with `&&`, `;`, pipes or wrapper scripts, and no automation script (`run_scenario.py`) is used. Run the commands one at a time, in order, on the machine named in the heading, and wait for each to finish (and check its output) before running the next.

Use four Ubuntu/Linux VMs with Docker installed. Give each VM a private LAN IP reachable from the other three, on the same trusted private LAN, with the VM firewall allowing the ports listed under *Network notes*. Do not expose these lab services to the public internet: they have no authentication or TLS.

In the examples the IPs are `192.168.1.11` (VM1), `.12` (VM2), `.13` (VM3), `.14` (VM4). Replace them with your own.

| Host | Active services | Mounted code |
|---|---|---|
| VM1 | Kafka KRaft broker; on-demand producer | `app/producer.py` + input CSV |
| VM2 | Spark standalone master and Spark client-mode driver | `app/` only |
| VM3 | Single-node Hadoop NameNode + DataNode; Spark worker; verifier (copied in temporarily) | no streaming application files |
| VM4 | Spark worker + Streamlit | `dashboard/` only |

---

## Part A — One-time setup

Put the repository folder on every VM and run all commands from its root.

### A1. Build the image (run on EACH of VM1, VM2, VM3, VM4)
```bash
docker build -f infra/Dockerfile -t fraud-lab:1.0 .
```

### A2. Download the input data (VM1 only)
```bash
python3 scripts/fetch_data.py
```

### A3. Start the VM3 container first (VM3 only)
```bash
SKIP_BUILD=1 ./infra/multi_vm/run_role.sh vm3 192.168.1.11 192.168.1.12 192.168.1.13 192.168.1.14
```

### A4. Start the VM2 container (VM2 only)
```bash
SKIP_BUILD=1 ./infra/multi_vm/run_role.sh vm2 192.168.1.11 192.168.1.12 192.168.1.13 192.168.1.14
```

### A5. Start the VM1 container (VM1 only)
```bash
SKIP_BUILD=1 ./infra/multi_vm/run_role.sh vm1 192.168.1.11 192.168.1.12 192.168.1.13 192.168.1.14
```

### A6. Start the VM4 container (VM4 only)
```bash
SKIP_BUILD=1 ./infra/multi_vm/run_role.sh vm4 192.168.1.11 192.168.1.12 192.168.1.13 192.168.1.14
```

### A7. Check connectivity (one command each, from any peer VM)
```bash
ping -c 3 192.168.1.13
```
```bash
nc -vz 192.168.1.13 9000
```
```bash
nc -vz 192.168.1.12 7077
```
```bash
nc -vz 192.168.1.11 9092
```

### A8. Confirm HDFS has a live DataNode (VM3 only)
```bash
docker exec fraud-vm3 hdfs dfsadmin -report
```
The output must contain `Live datanodes (1)` before continuing.

### A9. Confirm both Spark workers registered (any machine)
Open `http://192.168.1.12:8080` and check that two workers (VM3 and VM4) are `ALIVE`.

---

## Part B — Baseline run (`run1`)

Use a **new run ID** (`run1`, `run2`, ...) for every experiment. Run IDs must start with a letter and contain only letters, digits and `_`.

### B1. Create the Kafka topic (VM1)
```bash
docker exec fraud-vm1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server vm1:9092 --create --topic transactions-run1 --partitions 1 --replication-factor 1
```

### B2. Confirm the topic exists (VM1)
```bash
docker exec fraud-vm1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server vm1:9092 --describe --topic transactions-run1
```

### B3. Confirm the HDFS checkpoint for this run does NOT exist yet (VM3)
```bash
docker exec fraud-vm3 hdfs dfs -ls /checkpoints
```

### B4. Start the Spark streaming driver in the background (VM2, after VM3's HDFS is healthy)
```bash
docker exec -d fraud-vm2 bash -lc '/app/submit.sh run1 --stop-after-idle 60 >/tmp/run1.driver.log 2>&1'
```

### B5. Check that the driver started (VM2)
Repeat this command until the output contains `Started run=run1`.
```bash
docker exec fraud-vm2 tail -n 20 /tmp/run1.driver.log
```

### B6. Run the producer (VM1)
```bash
docker exec fraud-vm1 python3 /opt/producer.py --run-id run1 --mode baseline --delay 0.02
```

### B7. Watch micro-batches being committed (VM2)
```bash
docker exec fraud-vm2 tail -n 20 /tmp/run1.driver.log
```

### B8. Confirm the driver has stopped (VM2)
The driver stops itself after 60 seconds with no new data. This command prints nothing (and exits with status 1) once the driver is gone.
```bash
docker exec fraud-vm2 pgrep -f fraud_pipeline.py
```

---

## Part C — Verify with the ground truth (VM3)

### C1. Download the ground-truth files (VM3 host)
```bash
python3 scripts/fetch_data.py
```

### C2. Create the reference folder inside the container (VM3)
```bash
docker exec fraud-vm3 mkdir -p /reference
```

### C3. Copy the verifier into the container (VM3)
```bash
docker cp scripts/verify.py fraud-vm3:/tmp/verify.py
```

### C4. Copy the ground-truth CSVs into the container (VM3)
```bash
docker cp data/ground_truth/. fraud-vm3:/reference/
```

### C5. Run the verifier (VM3)
```bash
docker exec fraud-vm3 /opt/spark/bin/spark-submit --master 'local[1]' --driver-memory 768m --conf spark.sql.session.timeZone=UTC --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog --conf spark.sql.catalog.lake.type=hadoop --conf spark.sql.catalog.lake.warehouse=hdfs://vm3:9000/warehouse --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.12.0 /tmp/verify.py --run-id run1 --expected-dir /reference --json-report /tmp/run1.verification.json
```
Exit status 0 = PASS, 2 = logical mismatch, 1 = load/runtime error. Do not claim PASS from the dashboard alone; use this output.

### C6. Create the evidence folder (VM3 host)
```bash
mkdir -p reports/run1
```

### C7. Save the verification JSON (VM3 host)
```bash
docker cp fraud-vm3:/tmp/run1.verification.json reports/run1/verification.json
```

---

## Part D — Collect evidence for each run (replace `run1`)

Run each command separately and screenshot/save the output.

### D1. Driver log (VM2 host)
```bash
docker cp fraud-vm2:/tmp/run1.driver.log reports/run1/spark_driver.log
```

### D2. HDFS checkpoint listing (VM3)
```bash
docker exec fraud-vm3 hdfs dfs -ls -R /checkpoints/run1
```

### D3. Iceberg warehouse listing (VM3)
```bash
docker exec fraud-vm3 hdfs dfs -ls -R /warehouse/fraud
```

### D4. Dashboard (any browser)
Open `http://192.168.1.14:8501` and set **Experiment run = `run1`**.

### D5. Web UIs (any browser)
Spark master `http://192.168.1.12:8080` · HDFS `http://192.168.1.13:9870`.

---

## Part E — Failure experiments (fresh IDs)

For every experiment repeat **B1 → C7** with the new run ID (change `run1` consistently, including the topic `transactions-<run>`, the driver log name, `--run-id`, and the verifier JSON name), except for the changes below. **Never reuse an old run ID** except for the deliberate checkpoint reuse in `run3`.

For `run2` and `run3`, use **two terminals**: one for the producer, one for injecting the fault. Use the slower producer `--delay 0.12` so the stream is still active when the fault is injected.

### run2 — executor failure

Replace B6 with (terminal 1, VM1):
```bash
docker exec fraud-vm1 python3 /opt/producer.py --run-id run2 --mode baseline --delay 0.12
```

Wait until at least one batch has committed (terminal 2, VM2); repeat until a line appears:
```bash
docker exec fraud-vm2 grep "Committed micro-batch" /tmp/run2.driver.log
```

List the executor JVMs on VM3 (terminal 2, VM3):
```bash
docker exec fraud-vm3 bash -lc "jps -l | grep CoarseGrainedExecutorBackend"
```

Kill that executor JVM — **not** the worker (terminal 2, VM3):
```bash
docker exec fraud-vm3 kill -9 <PID>
```

Confirm a replacement executor appears (VM3), then screenshot the Spark UI:
```bash
docker exec fraud-vm3 bash -lc "jps -l | grep CoarseGrainedExecutorBackend"
```

### run3 — master and driver failure (same checkpoint reused on purpose)

Replace B6 with (terminal 1, VM1):
```bash
docker exec fraud-vm1 python3 /opt/producer.py --run-id run3 --mode baseline --delay 0.12
```

After a micro-batch has committed (terminal 2, VM2):
```bash
docker exec fraud-vm2 grep "Committed micro-batch" /tmp/run3.driver.log
```

Save the checkpoint contents before the restart (VM3):
```bash
docker exec fraud-vm3 hdfs dfs -ls -R /checkpoints/run3
```

Stop the master/driver container (VM2 host):
```bash
docker stop fraud-vm2
```

Start it again (VM2 host):
```bash
docker start fraud-vm2
```

Re-submit the driver with the **same run ID, topic and checkpoint** (VM2):
```bash
docker exec -d fraud-vm2 bash -lc '/app/submit.sh run3 --stop-after-idle 60 >/tmp/run3.driver.log 2>&1'
```

Check it resumed from the checkpoint (VM2):
```bash
docker exec fraud-vm2 tail -n 20 /tmp/run3.driver.log
```

### run4 — disorder under one minute

Use these two changes: start the driver as in B4 with `run4`, and replace B6 with:
```bash
docker exec fraud-vm1 python3 /opt/producer.py --run-id run4 --mode within --delay 0.04
```

### run5 — disorder over one minute (late events)

Start the driver with a longer idle time so it does not exit during the deliberate 65-second pause (replaces B4, VM2):
```bash
docker exec -d fraud-vm2 bash -lc '/app/submit.sh run5 --stop-after-idle 150 >/tmp/run5.driver.log 2>&1'
```

Replace B6 with (VM1):
```bash
docker exec fraud-vm1 python3 /opt/producer.py --run-id run5 --mode over --delay 0.04
```

---

## Part F — Compare all runs (any host that has the five JSON reports)
```bash
python3 scripts/compare_reports.py reports/run1/verification.json reports/run2/verification.json reports/run3/verification.json reports/run4/verification.json reports/run5/verification.json
```

Then fill in `reports/EXPERIMENT_REPORT_TEMPLATE.md` with the real results and screenshots.

---

## Network notes

HDFS RPC port 9000, DataNode transfer 9866, NameNode UI 9870; Spark master 7077 and dashboard 8501; Spark driver 37111 and block-manager 37112; Kafka 9092; Spark Web UIs 8080/8081. Dynamic executor ports may also be used, so allow traffic between the four trusted VMs or restrict it to a dedicated private subnet.

**Mac/Windows caution:** host-network behavior on Docker Desktop differs from native Linux. For a strict 4-VM demonstration use Ubuntu guest VMs.
