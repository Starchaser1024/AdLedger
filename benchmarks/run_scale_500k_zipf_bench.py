#!/usr/bin/env python3
"""Send 500,000 billing requests after warmup and measure Kafka drain time.

This benchmark clears the local MySQL and Redis test data before starting.
"""
import json
import os
import re
import signal
import subprocess
import time
import urllib.request
from pathlib import Path

MYSQL_CMD = [
    "docker", "exec", "adledger-mysql", "sh", "-c",
    'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot "$@"', "mysql",
]
JAVA_BIN = os.environ.get("JAVA_BIN", "java")
PROJECT_DIR = Path(__file__).resolve().parents[1]
JAR_PATH = PROJECT_DIR / "target" / "ad-billing-ledger-1.0.0.jar"
OUT_DIR = PROJECT_DIR / "target" / "benchmarks"
LOG_DIR = PROJECT_DIR / "target" / "benchmarks" / "logs"


def reset_mysql_and_redis_for_clean_1000_adv_run() -> None:
    sql = (
        "SET FOREIGN_KEY_CHECKS=0; "
        "TRUNCATE TABLE advertiser; "
        "TRUNCATE TABLE sub_account; "
        "TRUNCATE TABLE sub_account_bucket; "
        "TRUNCATE TABLE grant_lot; "
        "TRUNCATE TABLE ledger_entry; "
        "TRUNCATE TABLE ledger_entry_0; TRUNCATE TABLE ledger_entry_1; "
        "TRUNCATE TABLE ledger_entry_2; TRUNCATE TABLE ledger_entry_3; "
        "TRUNCATE TABLE ad_campaign; "
        "TRUNCATE TABLE billing_event; "
        "TRUNCATE TABLE billing_event_0; TRUNCATE TABLE billing_event_1; "
        "TRUNCATE TABLE billing_event_2; TRUNCATE TABLE billing_event_3; "
        "TRUNCATE TABLE outbox_event; "
        "TRUNCATE TABLE daily_statement; "
        "TRUNCATE TABLE recon_diff; "
        "INSERT IGNORE INTO sub_account (advertiser_id, account_type, available_micros, frozen_micros, last_seq_no, version) "
        "VALUES (0, 'PLATFORM_REVENUE', 0, 0, 0, 0), (0, 'PLATFORM_COMPENSATION', 0, 0, 0, 0); "
        "SET FOREIGN_KEY_CHECKS=1;"
    )
    subprocess.run([*MYSQL_CMD, "ad_ledger", "-e", sql], check=True)
    subprocess.run(["docker", "exec", "adledger-redis", "redis-cli", "FLUSHALL"], check=True)
    subprocess.run(
        [
            "docker",
            "exec",
            "adledger-kafka",
            "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server",
            "127.0.0.1:19092",
            "--group",
            "ad-ledger-v3-microbatch-group",
            "--topic",
            "ad-billing-events",
            "--reset-offsets",
            "--to-latest",
            "--execute",
        ],
        check=False,
    )


def wait_for_health(url: str, timeout_sec: float = 45.0) -> None:
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=1.5) as resp:
                if resp.status == 200:
                    return
        except Exception:
            pass
        time.sleep(0.3)
    raise RuntimeError(f"Server did not become healthy at {url} within {timeout_sec}s")


def parse_zgc_log(gc_log_path: Path) -> dict:
    pauses = []
    alloc_stalls = 0
    young_cycles = 0
    major_cycles = 0
    if not gc_log_path.exists():
        return {
            "stwPauseCount": 0,
            "maxPauseMs": 0.0,
            "p99PauseMs": 0.0,
            "meanPauseMs": 0.0,
            "totalPauseMs": 0.0,
            "allocationStalls": 0,
            "youngGcCycles": 0,
            "majorGcCycles": 0,
        }
    pause_re = re.compile(r"Pause [^\n]*? ([0-9]+\.[0-9]+)ms\s*$")
    for line in gc_log_path.read_text(encoding="utf-8", errors="ignore").splitlines():
        if "Allocation Stall" in line:
            alloc_stalls += 1
        if "[info]" in line and "Young Generation" in line and "->" in line:
            young_cycles += 1
        if "[info]" in line and "Major Collection" in line:
            major_cycles += 1
        if "[info]" in line and "Pause " in line:
            m = pause_re.search(line)
            if m:
                pauses.append(float(m.group(1)))
    if not pauses:
        return {
            "stwPauseCount": 0,
            "maxPauseMs": 0.0,
            "p99PauseMs": 0.0,
            "meanPauseMs": 0.0,
            "totalPauseMs": 0.0,
            "allocationStalls": alloc_stalls,
            "youngGcCycles": young_cycles,
            "majorGcCycles": major_cycles,
        }
    pauses_sorted = sorted(pauses)
    p99_idx = min(len(pauses_sorted) - 1, max(0, int(0.99 * len(pauses_sorted)) - 1))
    return {
        "stwPauseCount": len(pauses),
        "maxPauseMs": round(max(pauses), 3),
        "p99PauseMs": round(pauses_sorted[p99_idx], 3),
        "meanPauseMs": round(sum(pauses) / len(pauses), 3),
        "totalPauseMs": round(sum(pauses), 3),
        "allocationStalls": alloc_stalls,
        "youngGcCycles": young_cycles,
        "majorGcCycles": major_cycles,
    }


def query_mysql_settled_counts() -> dict:
    sql = (
        "SELECT "
        "(SELECT COUNT(*) FROM advertiser), "
        "(SELECT COUNT(*) FROM sub_account), "
        "(SELECT COUNT(*) FROM ad_campaign), "
        "(SELECT COUNT(*) FROM billing_event WHERE status='SETTLED'), "
        "(SELECT COUNT(*) FROM ledger_entry), "
        "(SELECT COUNT(*) FROM daily_statement);"
    )
    out = subprocess.check_output(
        [*MYSQL_CMD, "-N", "-B", "ad_ledger", "-e", sql],
        text=True,
    ).strip()
    cols = [int(x) for x in out.split("\t")]
    return {
        "mysqlAdvertiserRows": cols[0],
        "mysqlSubAccountRows": cols[1],
        "mysqlCampaignRows": cols[2],
        "mysqlSettledBillingEventRows": cols[3],
        "mysqlLedgerEntryRows": cols[4],
        "mysqlDailyStatementRows": cols[5],
    }


def main() -> None:
    if not JAR_PATH.is_file() or not os.environ.get("MYSQL_ROOT_PASSWORD"):
        raise SystemExit("Build the JAR and set MYSQL_ROOT_PASSWORD before resetting test data.")
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    print(">>> Resetting MySQL & Redis for clean 1,000-Advertiser x 500,000-Request steady-state benchmark...")
    reset_mysql_and_redis_for_clean_1000_adv_run()

    gc_log = LOG_DIR / "gc_500k_zipf_genzgc_vt.log"
    server_log = LOG_DIR / "server_500k_zipf_genzgc_vt.log"
    if gc_log.exists():
        gc_log.unlink()

    cmd = [
        JAVA_BIN,
        "-Xms768m",
        "-Xmx768m",
        "-XX:+UseZGC",
        "-XX:+ZGenerational",
        f"-Xlog:gc*:file={gc_log}:time,uptime,level,tags",
        "-jar",
        str(JAR_PATH),
        "--spring.threads.virtual.enabled=true",
    ]
    print(f">>> Starting Standalone AdLedger JVM: {' '.join(cmd)}")
    with open(server_log, "w", encoding="utf-8") as slog:
        server = subprocess.Popen(cmd, cwd=str(PROJECT_DIR), stdout=slog, stderr=subprocess.STDOUT)

    try:
        wait_for_health("http://127.0.0.1:18080/actuator/health")
        print(f"    Server PID {server.pid} healthy. Launching 1,000-Advertiser 500,000-Request Zipf Driver...")

        driver_cmd = [
            JAVA_BIN,
            str(PROJECT_DIR / "benchmarks" / "Scale500kZipfSteadyStateBench.java"),
            "http://127.0.0.1:18080",
            "64",
            "10000",
            "500000",
        ]
        proc = subprocess.Popen(
            driver_cmd, cwd=str(PROJECT_DIR), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
        )
        lines = []
        assert proc.stdout is not None
        for line in proc.stdout:
            print(line, end="", flush=True)
            lines.append(line.rstrip("\n"))
        proc.wait(timeout=900)
        if proc.returncode != 0:
            raise RuntimeError(f"Scale500kZipfSteadyStateBench failed with exit code {proc.returncode}")

        result_data = None
        for ln in lines:
            if ln.startswith("RESULT_JSON="):
                result_data = json.loads(ln[len("RESULT_JSON=") :])
                break
        if not result_data:
            raise RuntimeError("Missing RESULT_JSON in benchmark output")

        db_counts = query_mysql_settled_counts()
        gc_stats = parse_zgc_log(gc_log)
        result_data["heapConstraint"] = "-Xms768m -Xmx768m -XX:+UseZGC -XX:+ZGenerational (Virtual Threads)"
        result_data["mysqlRowCounts"] = db_counts
        result_data["zgc"] = gc_stats

        json_str = json.dumps(result_data, indent=2, ensure_ascii=False)
        (OUT_DIR / "scale_500k_zipf_steady_state.json").write_text(json_str, encoding="utf-8")
        print("\n=== Saved Verified 500k Zipf Benchmark Summary ===")
        print(json_str)
    finally:
        server.send_signal(signal.SIGTERM)
        try:
            server.wait(timeout=15)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()


if __name__ == "__main__":
    main()
