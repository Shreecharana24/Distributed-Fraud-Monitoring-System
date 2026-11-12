# Source audit and regression report

Audit date: 10 November 2026

## Scope and environment

Reviewed every included Python file, Bash script, Dockerfile, Compose YAML, Hadoop XML and deployment README against the course's published project requirements. Verified Apache Spark 3.5.9 and the Apache Iceberg Spark 3.5/Scala 2.12 1.12.0 runtime artifacts exist. Ran local Python tests, Python compilation, shell syntax checks, YAML parsing and Hadoop XML parsing.

**Important: this is a source-code audit, NOT a successful distributed integration test.** This execution environment has no Docker daemon, no PySpark installation, and cannot download the course CSVs directly. The official-data regression test is deliberately skipped until the data is fetched. No Kafka, HDFS, Iceberg or Spark live run was performed, and no screenshot or benchmark was fabricated.

## Findings addressed in the audited revision

| ID | Severity | Original concern | Change |
|---|---|---|---|
| AUD-01 | High | Executor fault test could report verification results even if no executor was actually killed. | Require a real executor JVM kill **and** observed replacement PID on VM3; otherwise the scenario is invalid and exits nonzero. |
| AUD-02 | High | Streaming driver could exit nonzero, yet the runner still proceeded to verification; output could misleadingly pass from stale/partial tables. | Immediately fail the scenario when the driver return code is nonzero. |
| AUD-03 | Medium | Searching the last 150 driver-log lines could miss the startup marker after verbose Spark/Maven output, causing false startup timeouts. | Search the entire remote driver log and fail early if the driver process already exited. |
| AUD-04 | Medium | Kafka asynchronous producer errors could be missed if only `.flush()` completed; `flush` alone does not guarantee success. | Verify each sent record's acknowledged future using `.get(timeout=30)` after flush. |
| AUD-05 | Medium | The ground-truth verifier interpreted unknown boolean strings as `False`, potentially falsely accepting corrupted output. | Parse `true/false/1/0` strictly and report invalid values as mismatches. |
| AUD-06 | Medium | Spark-derived array fields in pandas may be lists or NumPy arrays. `array or []` can raise an ambiguous truth-value error when an alert is investigated. | Normalize the dashboard's supporting IDs without using array truthiness. |
| AUD-07 | Medium | The runner could interpret unavailable HDFS as a fresh checkpoint, then start a doomed scenario. | Verify HDFS responds before using its `-test -e` result to decide whether a run is fresh. |
| AUD-08 | Medium | The HDFS service's health test only checked NameNode access; a missing DataNode could leave Iceberg writes unusable. | Wait for one live DataNode before creating HDFS folders, and check it from Compose. |
| AUD-09 | Medium | On a scenario exception, the attached producer process could continue running. | Terminate and wait for an unfinished producer during cleanup. |
| AUD-10 | Low | The default downloader followed a mutable `main` branch, so future upstream changes could change test input silently. | Pin the instructor dataset to Git commit `f2d373cfb251fcf64ecf6b599f521429d8a58c9f`. |
| AUD-11 | Low | Streamlit VM4 had no explicit readiness healthcheck. | Add a Streamlit health endpoint check. |
| AUD-12 | Low | Docker build context would grow with old experiment logs and downloaded CSVs. | Add a `.dockerignore`; CSVs remain host-mounted where required. |
| AUD-13 | Low | Test coverage under-represented reorder cases, invalid booleans, timestamp offsets and infrastructure contracts. | Add regression tests for those pure code paths. |
| AUD-14 | Low | Master/driver restart evidence did not capture the checkpoint contents before restart. | Save a `checkpoint_before_restart.txt` listing as additional evidence. |

## Remaining risks and mandatory real-environment checks

1. **P0 – Cannot certify end-to-end runtime:** Build and run Kafka KRaft, Spark master and both workers, one-node HDFS, Iceberg and dashboard. Capture *real* Docker/driver/executor logs. Ensure data reaches both result tables and check `verification.json`. A static code review cannot prove compatibility with every machine's network and installed Docker version.
2. **P0 – Baseline ground-truth test pending:** Run `python scripts/fetch_data.py`, `python -m pytest -q`, then a baseline `python scripts/run_scenario.py baseline --run-id run1`. Compare the two Iceberg tables, not just the Python reference oracle, with the 1,990 expected decisions and 129 expected alerts.
3. **P1 – Fault experiments need live verification:** Executor loss and replacement, and master/client driver shutdown/restart, depend on actual Spark scheduling. The updated runner rejects a skipped kill, but successful recovery must be observed in Spark UI and the verifier.
4. **P1 – Multi-table visibility:** `transaction_decisions` and `account_risk_alerts` are individually atomically replaced but **not atomically committed together**. A dashboard refresh during a micro-batch can briefly observe different versions of the two tables. For the 2,000-event assignment, verify after the run finishes; production deployments would need a versioned publishing protocol.
5. **P1 – Duration/resource target unmeasured:** The static re-aggregation model recomputes all 2-minute windows from the ledger after every nonempty Kafka batch. Its speed and the 20-minute experiment target cannot be proven here. Use the Spark UI and runner timings to check real performance.
6. **P1 – Four-machine requirement:** Four Docker services on a single machine are not equivalent to the course's four actual machines. For submission claiming a distributed setup, deploy the separate `infra/multi_vm/` runbook and retain genuine evidence.
7. **P2 – Lab-only security and durability:** Single-node HDFS replication factor 1, plaintext Kafka and unauthenticated development UIs match the simple educational testbed, not a secure production deployment. Keep the service ports on a private LAN only.

## Verified local checks

```text
python -m compileall -q app scripts dashboard tests     PASS
bash -n app/submit.sh infra/multi_vm/run_role.sh infra/scripts/*.sh    PASS
Python YAML load of docker-compose.yml                  PASS
XML parsing of infra/config/*.xml                        PASS
python -m pytest -q                                     27 passed, 1 skipped
```

The skipped test is the official 2,000-row input/ground-truth oracle test, which becomes runnable after the downloader succeeds on an internet-connected development host. Neither the 27 unit tests nor the official Python oracle replaces testing the Spark/Iceberg output.

## Exact suggested verification sequence on the local four-service testbed

```bash
python scripts/fetch_data.py
python -m pip install -r requirements-dev.txt
python -m pytest -q
docker compose up -d --build
docker compose ps
python scripts/run_scenario.py baseline --run-id run1
python scripts/run_scenario.py executor --run-id run2
python scripts/run_scenario.py master --run-id run3
python scripts/run_scenario.py within --run-id run4
python scripts/run_scenario.py over --run-id run5
python scripts/compare_reports.py reports/run{1,2,3,4,5}/verification.json
```

On Windows PowerShell, use explicit file paths rather than Bash brace expansion in the last command. Capture Spark UI/HDFS/dashboard screenshots and finish the experiment report template. For the actual multi-machine setup, follow `infra/multi_vm/README.md` (the `run_scenario.py` runner targets local Docker Compose, not remote Docker hosts).

**Audit conclusion:** concrete reliability and verification issues were fixed and the local tests pass, but the cluster's real behavior is **unverified**. Treat the project as a strengthened implementation candidate, not a certified bug-free submission, until the five real scenarios and four-machine deployment are run.
