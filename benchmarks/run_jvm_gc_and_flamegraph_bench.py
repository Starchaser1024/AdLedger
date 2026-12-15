#!/usr/bin/env python3
"""
Standalone JVM GC Matrix (G1GC vs JDK 21 Generational ZGC vs ZGC + Virtual Threads)
and Live async-profiler 3.0 CPU / Alloc / Lock FlameGraph Harness for AdLedger.
"""
import json
import os
import re
import signal
import subprocess
import time
import urllib.request
from pathlib import Path

JAVA_BIN = os.environ.get("JAVA_BIN", "java")
ASPROF_BIN = os.environ.get("ASPROF_BIN", "asprof")
PROJECT_DIR = Path(__file__).resolve().parents[1]
JAR_PATH = PROJECT_DIR / "target" / "ad-billing-ledger-1.0.0.jar"
OUT_DIR = PROJECT_DIR / "target" / "benchmarks"
FLAME_DIR = OUT_DIR / "flamegraphs"
LOG_DIR = PROJECT_DIR / "target" / "benchmarks" / "logs"

ARMS = [
    {
        "name": "G1GC_PlatformThreads",
        "jvm_flags": ["-Xms384m", "-Xmx384m", "-XX:+UseG1GC", "-XX:MaxGCPauseMillis=50"],
        "app_args": ["--spring.threads.virtual.enabled=false"],
        "profile": False,
    },
    {
        "name": "GenZGC_PlatformThreads",
        "jvm_flags": ["-Xms384m", "-Xmx384m", "-XX:+UseZGC", "-XX:+ZGenerational"],
        "app_args": ["--spring.threads.virtual.enabled=false"],
        "profile": False,
    },
    {
        "name": "GenZGC_VirtualThreads",
        "jvm_flags": ["-Xms384m", "-Xmx384m", "-XX:+UseZGC", "-XX:+ZGenerational"],
        "app_args": ["--spring.threads.virtual.enabled=true"],
        "profile": True,
    },
]


def wait_for_health(url: str, timeout_sec: float = 35.0) -> None:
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


def parse_gc_pauses_ms(gc_log_path: Path) -> dict:
    """Extract all STW pause durations (in ms) from HotSpot -Xlog:gc* unified GC logs (both G1GC and ZGC)."""
    pauses = []
    if not gc_log_path.exists():
        return {"stwPauseCount": 0, "maxPauseMs": 0.0, "totalPauseMs": 0.0, "meanPauseMs": 0.0}
    pattern = re.compile(r"Pause [^\n]*? ([0-9]+\.[0-9]+)ms\s*$")
    for line in gc_log_path.read_text(encoding="utf-8", errors="ignore").splitlines():
        if "[info]" in line and "Pause " in line:
            m = pattern.search(line)
            if m:
                pauses.append(float(m.group(1)))
    if not pauses:
        return {"stwPauseCount": 0, "maxPauseMs": 0.0, "totalPauseMs": 0.0, "meanPauseMs": 0.0}
    return {
        "stwPauseCount": len(pauses),
        "maxPauseMs": round(max(pauses), 3),
        "totalPauseMs": round(sum(pauses), 3),
        "meanPauseMs": round(sum(pauses) / len(pauses), 3),
    }


def run_arm(arm: dict) -> dict:
    name = arm["name"]
    gc_log = LOG_DIR / f"gc_{name}.log"
    server_log = LOG_DIR / f"server_{name}.log"
    if gc_log.exists():
        gc_log.unlink()

    cmd = (
        [JAVA_BIN]
        + arm["jvm_flags"]
        + [f"-Xlog:gc*:file={gc_log}:time,uptime,level,tags", "-jar", str(JAR_PATH)]
        + arm["app_args"]
    )
    print(f"\n>>> Starting JVM Arm [{name}]: {' '.join(cmd)}")
    with open(server_log, "w", encoding="utf-8") as slog:
        server = subprocess.Popen(cmd, cwd=str(PROJECT_DIR), stdout=slog, stderr=subprocess.STDOUT)

    try:
        wait_for_health("http://127.0.0.1:18080/actuator/health")
        print(f"    Server PID {server.pid} healthy. Launching 64-thread load driver (4k warmup + 24k measured)...")

        driver_cmd = [
            JAVA_BIN,
            str(PROJECT_DIR / "benchmarks" / "JvmLoadDriver.java"),
            "http://127.0.0.1:18080",
            "64",
            "4000",
            "24000",
            name,
        ]
        driver_proc = subprocess.Popen(
            driver_cmd, cwd=str(PROJECT_DIR), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
        )

        if arm["profile"]:
            # Let warmup finish (~1.2s) and attach async-profiler during peak steady-state load!
            time.sleep(1.3)
            cpu_html = FLAME_DIR / "adledger_v3_cpu_flamegraph.html"
            print(f"    Attaching async-profiler (itimer CPU) to PID {server.pid}...")
            subprocess.run(
                [
                    ASPROF_BIN,
                    "-e",
                    "itimer",
                    "-d",
                    "4",
                    "-f",
                    str(cpu_html),
                    str(server.pid),
                ],
                check=False,
            )

        out, _ = driver_proc.communicate(timeout=180)
        print(out.strip())
        if driver_proc.returncode != 0:
            raise RuntimeError(f"Load driver failed for {name}: {out}")

        result_data = None
        for line in out.splitlines():
            if line.startswith("RESULT_JSON="):
                result_data = json.loads(line[len("RESULT_JSON=") :])
                break
        if not result_data:
            raise RuntimeError(f"Missing RESULT_JSON in output: {out}")

        # Capture dedicated Heap Allocation + Lock Contention HTML FlameGraphs + collapsed stack breakdown
        if arm["profile"]:
            alloc_html = FLAME_DIR / "adledger_v3_alloc_flamegraph.html"
            lock_html = FLAME_DIR / "adledger_v3_lock_flamegraph.html"
            cpu_collapsed = FLAME_DIR / "adledger_v3_cpu.collapsed"
            extra_driver = subprocess.Popen(
                [
                    JAVA_BIN,
                    str(PROJECT_DIR / "benchmarks" / "JvmLoadDriver.java"),
                    "http://127.0.0.1:18080",
                    "64",
                    "1000",
                    "32000",
                    name + "_PROFILE",
                ],
                cwd=str(PROJECT_DIR),
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            time.sleep(0.4)
            subprocess.run(
                [ASPROF_BIN, "-e", "alloc", "-d", "2", "-f", str(alloc_html), str(server.pid)],
                check=False,
            )
            subprocess.run(
                [ASPROF_BIN, "-e", "lock", "-d", "2", "-f", str(lock_html), str(server.pid)],
                check=False,
            )
            subprocess.run(
                [ASPROF_BIN, "-e", "itimer", "-d", "2", "-o", "collapsed", "-f", str(cpu_collapsed), str(server.pid)],
                check=False,
            )
            extra_driver.wait(timeout=120)

        gc_stats = parse_gc_pauses_ms(gc_log)
        result_data["gc"] = gc_stats
        return result_data
    finally:
        server.send_signal(signal.SIGTERM)
        try:
            server.wait(timeout=15)
        except subprocess.TimeoutExpired:
            server.kill()
            server.wait()
        time.sleep(1.0)


def main() -> None:
    FLAME_DIR.mkdir(parents=True, exist_ok=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)

    results = []
    for arm in ARMS:
        results.append(run_arm(arm))

    summary = {
        "heapConstraint": "-Xms384m -Xmx384m",
        "concurrency": 64,
        "warmupRequestsPerArm": 4000,
        "measuredRequestsPerArm": 24000,
        "arms": results,
        "flamegraphs": sorted(p.relative_to(OUT_DIR).as_posix() for p in FLAME_DIR.glob("*")),
    }

    json_str = json.dumps(summary, indent=2, ensure_ascii=False)
    (OUT_DIR / "jvm_gc_and_vt_benchmark.json").write_text(json_str, encoding="utf-8")

    lines = [
        "==========================================================================================================================",
        " AdLedger JVM GC & Virtual Threads Tuning Matrix (-Xms384m -Xmx384m, 64 Threads, 24,000 Measured Requests/Arm)",
        "==========================================================================================================================",
        f"{'JVM Configuration':<26} | {'QPS':>8} | {'P50(ms)':>8} | {'P95(ms)':>8} | {'P99(ms)':>8} | {'P999(ms)':>9} | {'GC Pauses':>9} | {'Max STW':>9} | {'Recon':>6}",
        "--------------------------------------------------------------------------------------------------------------------------",
    ]
    for r in results:
        gc = r["gc"]
        lines.append(
            f"{r['arm']:<26} | {r['qps']:>8.1f} | {r['p50Ms']:>8.2f} | {r['p95Ms']:>8.2f} | {r['p99Ms']:>8.2f} | "
            f"{r['p999Ms']:>9.2f} | {gc['stwPauseCount']:>9d} | {gc['maxPauseMs']:>7.3f}ms | {r['reconDiffs']:>4d} d"
        )
    lines.append("==========================================================================================================================")
    table_txt = "\n".join(lines)
    (OUT_DIR / "jvm_gc_summary.txt").write_text(table_txt, encoding="utf-8")
    print("\n" + table_txt + "\n")


if __name__ == "__main__":
    main()
