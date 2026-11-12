"""Host-side reproducible baseline + fault/disorder experiments.

Use unique run IDs (run1, run2...) to keep Kafka topics, Iceberg tables and
HDFS checkpoints separate. Requires Docker Compose v2 and fetched course data.
"""
from __future__ import annotations
import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import shlex
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]


def compose(*args, capture=False, check=True, timeout=None):
    cmd = ["docker", "compose", "-f", str(ROOT / "docker-compose.yml"), *args]
    return subprocess.run(cmd, cwd=ROOT, capture_output=capture, text=True,
                          check=check, timeout=timeout)


def exec_vm(vm, *cmd, check=True, capture=False):
    return compose("exec", "-T", vm, *cmd, check=check, capture=capture)


def write_report(path, data):
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def launch_driver(run_id, idle):
    # Status file is written by the process, so the host can distinguish success/failure.
    script = (f"rm -f /tmp/{run_id}.status /tmp/{run_id}.driver.log; "
              f"( /app/submit.sh {run_id} --stop-after-idle {idle} "
              f">/tmp/{run_id}.driver.log 2>&1; echo $? >/tmp/{run_id}.status "
              f") </dev/null >/dev/null 2>&1 & echo $! >/tmp/{run_id}.pid")
    exec_vm("vm2", "bash", "-lc", script)


def driver_log(run_id):
    return exec_vm("vm2", "bash", "-lc",
                   f"tail -n 150 /tmp/{run_id}.driver.log 2>/dev/null || true",
                   capture=True).stdout


def await_string(run_id, needle, timeout=240):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        # Search full log, not merely the tail (Spark dependency resolution can
        # easily scroll the startup marker out of the last 150 lines).
        found = exec_vm("vm2", "bash", "-lc",
                        f"grep -Fq -- {shlex.quote(needle)} /tmp/{run_id}.driver.log 2>/dev/null",
                        check=False)
        if found.returncode == 0:
            return True
        status = exec_vm("vm2", "bash", "-lc",
                         f"test -s /tmp/{run_id}.status && cat /tmp/{run_id}.status || echo RUNNING",
                         capture=True, check=False).stdout.strip()
        if status != "RUNNING":
            raise RuntimeError(f"Driver exited before {needle!r} (status={status}):\n{driver_log(run_id)[-4500:]}")
        time.sleep(3)
    return False


def await_driver_exit(run_id, timeout=900):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        p = exec_vm("vm2", "bash", "-lc",
                    f"test -f /tmp/{run_id}.status && cat /tmp/{run_id}.status || echo WAITING",
                    capture=True, check=False)
        if p.stdout.strip() != "WAITING":
            return int(p.stdout.strip())
        time.sleep(4)
    raise TimeoutError(f"Driver did not stop within {timeout}s; see /tmp/{run_id}.driver.log on VM2")


def executor_pids():
    # Distinguish executor JVM from the Spark worker daemon.
    result = exec_vm("vm3", "bash", "-lc",
                     "jps -l | awk '$2 ~ /CoarseGrainedExecutorBackend/ { print $1 }'",
                     capture=True, check=False)
    return {v.strip() for v in result.stdout.splitlines() if v.strip().isdigit()}


def kill_executor(notes):
    candidates = executor_pids()
    if not candidates:
        return None
    pid = sorted(candidates, key=int)[0]
    exec_vm("vm3", "kill", "-9", pid)
    notes.append(f"Killed VM3 CoarseGrainedExecutorBackend PID={pid} with SIGKILL")
    return pid


def await_executor_replacement(old_pid, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        candidates = executor_pids() - {old_pid}
        if candidates:
            return sorted(candidates, key=int)[0]
        time.sleep(3)
    return None


def prepare_vm3():
    exec_vm("vm3", "mkdir", "-p", "/reference")
    compose("cp", "scripts/verify.py", "vm3:/tmp/verify.py")
    compose("cp", "data/ground_truth/.", "vm3:/reference/")


def verify_vm3(run_id, folder):
    prepare_vm3()
    args = ["exec", "-T", "vm3", "/opt/spark/bin/spark-submit", "--master", "local[1]",
            "--driver-memory", "768m",
            "--conf", "spark.sql.session.timeZone=UTC",
            "--conf", "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            "--conf", "spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog",
            "--conf", "spark.sql.catalog.lake.type=hadoop",
            "--conf", "spark.sql.catalog.lake.warehouse=hdfs://vm3:9000/warehouse",
            "--packages", "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.12.0",
            "/tmp/verify.py", "--run-id", run_id, "--json-report", f"/tmp/{run_id}.verification.json"]
    with (folder / "verification_console.log").open("w") as handle:
        p = subprocess.run(["docker", "compose", "-f", str(ROOT / "docker-compose.yml"), *args],
                           cwd=ROOT, stdout=handle, stderr=subprocess.STDOUT)
    compose("cp", f"vm3:/tmp/{run_id}.verification.json", str(folder / "verification.json"), check=False)
    return p.returncode


def evidence(run_id, folder):
    with (folder / "docker_ps.txt").open("w") as handle:
        result = compose("ps", capture=True, check=False)
        handle.write(result.stdout + result.stderr)
    (folder / "spark_driver.log").write_text(driver_log(run_id), encoding="utf-8")
    for name, cmd in {
        "hdfs_checkpoint.txt": ["hdfs", "dfs", "-ls", "-R", f"/checkpoints/{run_id}"],
        "hdfs_warehouse.txt": ["hdfs", "dfs", "-ls", "-R", "/warehouse/fraud"],
        "spark_worker_vm3.txt": ["bash", "-lc", "jps -l"],
    }.items():
        r = exec_vm("vm3", *cmd, capture=True, check=False)
        (folder / name).write_text(r.stdout + r.stderr, encoding="utf-8")
    for vm in ("vm1", "vm2", "vm3", "vm4"):
        r = compose("logs", "--tail", "150", vm, capture=True, check=False)
        (folder / f"{vm}_service.log").write_text(r.stdout + r.stderr, encoding="utf-8")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("scenario", choices=["baseline", "executor", "master", "within", "over"])
    p.add_argument("--run-id", required=True)
    p.add_argument("--delay", type=float, default=None,
                   help="Seconds between source events (defaults: baseline .02, faults .12, disorder .04)")
    p.add_argument("--idle", type=int, default=55)
    a = p.parse_args()
    if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,40}", a.run_id):
        p.error("run-id must be a safe SQL identifier, e.g. run1")
    for rel in ("data/input/transactions.csv",
                "data/ground_truth/ground_truth_transaction_decisions.csv",
                "data/ground_truth/ground_truth_account_risk_alerts.csv"):
        if not (ROOT / rel).exists():
            p.error(f"Missing {rel}. Run: python scripts/fetch_data.py")
    folder = ROOT / "reports" / a.run_id
    if folder.exists():
        p.error(f"{folder} already exists. Use a fresh run ID to avoid mixing evidence.")
    # Refuse accidental reuse of a Kafka/HDFS run. The ONE exception is the
    # intentional restart inside the 'master' experiment.
    available = exec_vm("vm3", "hdfs", "dfs", "-ls", "/", check=False)
    if available.returncode != 0:
        p.error("VM3 HDFS is unreachable; check docker compose ps and VM3 logs")
    r = exec_vm("vm3", "hdfs", "dfs", "-test", "-e", f"/checkpoints/{a.run_id}", check=False)
    if r.returncode == 0:
        p.error(f"HDFS checkpoint already exists for {a.run_id}; choose a new run ID")
    folder.mkdir(parents=True)
    notes = []
    summary = {"run_id": a.run_id, "scenario": a.scenario,
               "started_at": datetime.now(timezone.utc).isoformat(),
               "notes": notes, "verifier_exit_code": None, "driver_exit_code": None}
    delay = a.delay if a.delay is not None else (0.12 if a.scenario in ("executor", "master") else 0.04 if a.scenario in ("within", "over") else 0.02)
    # Must exceed the producer's explicit old-event barrier for late-event test.
    idle = max(a.idle, 150) if a.scenario == "over" else a.idle
    producer = None
    try:
        print(f"Creating fresh topic transactions-{a.run_id} (one ordered partition)", flush=True)
        exec_vm("vm1", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "vm1:9092",
                "--create", "--if-not-exists", "--topic", f"transactions-{a.run_id}",
                "--partitions", "1", "--replication-factor", "1")
        launch_driver(a.run_id, idle)
        print("Waiting for Spark streaming query to start", flush=True)
        if not await_string(a.run_id, "Started run=", timeout=300):
            raise RuntimeError("Spark streaming query did not start; read vm2 driver log")
        mode = {"within": "within", "over": "over"}.get(a.scenario, "baseline")
        with (folder / "producer.log").open("w") as log:
            cmd = ["docker", "compose", "-f", str(ROOT / "docker-compose.yml"),
                   "exec", "-T", "vm1", "python3", "/opt/producer.py",
                   "--run-id", a.run_id, "--mode", mode, "--delay", str(delay)]
            producer = subprocess.Popen(cmd, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
            if a.scenario in ("executor", "master"):
                print("Waiting for an initial committed micro-batch before injecting failure", flush=True)
                if not await_string(a.run_id, "Committed micro-batch", timeout=210):
                    raise RuntimeError("Fault experiment invalid: no committed batch before injection")
                if a.scenario == "executor":
                    killed_pid = None
                    for _ in range(20):
                        killed_pid = kill_executor(notes)
                        if killed_pid:
                            break
                        time.sleep(3)
                    if not killed_pid:
                        raise RuntimeError("Executor fault experiment invalid: no VM3 executor was killed")
                    replacement = await_executor_replacement(killed_pid)
                    if not replacement:
                        raise RuntimeError("Executor was killed, but no replacement executor was observed on VM3")
                    notes.append(f"Observed replacement VM3 executor PID={replacement}")
                else:
                    print("Stopping Spark master and client-mode driver (VM2)", flush=True)
                    before = exec_vm("vm3", "hdfs", "dfs", "-ls", "-R",
                                     f"/checkpoints/{a.run_id}", capture=True, check=False)
                    (folder / "checkpoint_before_restart.txt").write_text(
                        before.stdout + before.stderr, encoding="utf-8")
                    notes.append("VM2 stopped after first commit; retained same HDFS checkpoint and Kafka topic")
                    compose("stop", "vm2")
                    time.sleep(8)
                    compose("start", "vm2")
                    launch_driver(a.run_id, idle)
                    if not await_string(a.run_id, "Started run=", timeout=300):
                        raise RuntimeError("Restarted driver did not start")
            rc = producer.wait(timeout=780)
            if rc:
                raise RuntimeError(f"Producer failed exit={rc}; see producer.log")
        print("Producer finished; waiting for stream to drain and checkpoint", flush=True)
        summary["driver_exit_code"] = await_driver_exit(a.run_id, timeout=780)
        if summary["driver_exit_code"] != 0:
            raise RuntimeError(f"Streaming driver failed with code {summary['driver_exit_code']}; see spark_driver.log")
        print("Running VM3 ground-truth verifier", flush=True)
        summary["verifier_exit_code"] = verify_vm3(a.run_id, folder)
        if (folder / "verification.json").exists():
            report = json.loads((folder / "verification.json").read_text())
            summary["ground_truth_pass"] = report.get("pass", False)
    except Exception as exc:
        summary["error"] = f"{type(exc).__name__}: {exc}"
        print(summary["error"], file=sys.stderr)
    finally:
        if producer is not None and producer.poll() is None:
            producer.terminate()
            try:
                producer.wait(timeout=10)
            except subprocess.TimeoutExpired:
                producer.kill()
                producer.wait(timeout=10)
            notes.append("Stopped an unfinished producer process following an error")
        try:
            evidence(a.run_id, folder)
        except Exception as exc:
            notes.append(f"Evidence collection error: {exc}")
        summary["finished_at"] = datetime.now(timezone.utc).isoformat()
        write_report(folder / "scenario_summary.json", summary)
        print("Evidence directory:", folder)
    if "error" in summary:
        return 1
    if summary.get("verifier_exit_code") != 0:
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
