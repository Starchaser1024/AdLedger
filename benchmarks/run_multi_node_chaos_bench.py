#!/usr/bin/env python3
"""Exercise lease expiry and RTB recovery by pausing and killing a second JVM.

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
DRIVER_JAVA = PROJECT_DIR / "benchmarks" / "MultiNodeChaosDriver.java"
OUT_JSON = PROJECT_DIR / "target" / "benchmarks" / "v4_multi_node_chaos_report.json"
LOG_DIR = PROJECT_DIR / "target" / "benchmarks" / "logs"

ONE_CNY = 1_000_000


def clean_cluster_state() -> None:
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


def http_json(method: str, url: str, payload: dict | None = None, timeout: float = 5.0) -> dict | list:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def wait_healthy(base_url: str, timeout_sec: float = 45.0) -> None:
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        try:
            res = http_json("GET", f"{base_url}/actuator/health", timeout=1.5)
            if isinstance(res, dict) and res.get("status") == "UP":
                return
        except Exception:
            pass
        time.sleep(0.3)
    raise RuntimeError(f"Node {base_url} failed to start within {timeout_sec}s")


def start_node(port: int, node_name: str, log_path: Path) -> subprocess.Popen:
    log_f = open(log_path, "w", encoding="utf-8")
    cmd = [
        JAVA_BIN,
        "-Xms384m",
        "-Xmx384m",
        "-XX:+UseZGC",
        "-XX:+ZGenerational",
        "-jar",
        str(JAR_PATH),
        f"--server.port={port}",
        "--spring.threads.virtual.enabled=true",
        f"--adledger.cluster.node-id={node_name}",
        "--adledger.billing.lease-ttl-ms=2200",
        "--adledger.billing.rtb-reaper-grace-ms=200",
    ]
    return subprocess.Popen(cmd, stdout=log_f, stderr=subprocess.STDOUT, cwd=str(PROJECT_DIR))


def main() -> None:
    if not JAR_PATH.is_file() or not os.environ.get("MYSQL_ROOT_PASSWORD"):
        raise SystemExit("Build the JAR and set MYSQL_ROOT_PASSWORD before resetting test data.")
    if not hasattr(signal, "SIGSTOP"):
        raise SystemExit("The two-node benchmark requires POSIX signals.")
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)

    clean_cluster_state()

    node_a = start_node(18081, "node-A", LOG_DIR / "chaos_node_A.log")
    node_b = start_node(18082, "node-B", LOG_DIR / "chaos_node_B.log")

    try:
        wait_healthy("http://127.0.0.1:18081")
        wait_healthy("http://127.0.0.1:18082")

        info_a = http_json("GET", "http://127.0.0.1:18081/api/v1/cluster/info")
        info_b = http_json("GET", "http://127.0.0.1:18082/api/v1/cluster/info")
        print(f"[Cluster Up] Node-A={info_a} | Node-B={info_b}")
        assert info_a["snowflakeWorkerId"] != info_b["snowflakeWorkerId"], "WorkerIds must be cluster-unique!"

        # Provision 16 tight-budget campaigns (each 60.00 CNY daily budget, 0.20 CNY CPC = max 300 clicks/campaign = 4,800 total clicks)
        # plus 1 dedicated RTB crash-test advertiser & campaign!
        camp_ids = []
        adv_ids = []
        for i in range(16):
            target = "http://127.0.0.1:18081" if (i % 2 == 0) else "http://127.0.0.1:18082"
            adv = http_json("POST", f"{target}/api/v1/advertisers", {"name": f"ChaosAdv-{i}", "dailyBudgetMicros": 100 * ONE_CNY})
            adv_id = adv["id"]
            adv_ids.append(adv_id)
            http_json("POST", f"{target}/api/v1/advertisers/{adv_id}/fund",
                      {"accountType": "GRANT", "orderNo": f"CG-{i}", "amountMicros": 25 * ONE_CNY, "remark": "Grant"})
            http_json("POST", f"{target}/api/v1/advertisers/{adv_id}/fund",
                      {"accountType": "CASH", "orderNo": f"CC-{i}", "amountMicros": 55 * ONE_CNY, "remark": "Cash"})
            camp = http_json("POST", f"{target}/api/v1/campaigns", {
                "advertiserId": adv_id,
                "name": f"ChaosCamp-{i}",
                "bidType": "CPC",
                "bidPriceMicros": 200_000,         # 0.20 CNY
                "dailyBudgetMicros": 60 * ONE_CNY, # 60.00 CNY (300 clicks cap -> 16 * 300 = 4,800 max clicks across cluster!)
                "activate": True,
            })
            camp_ids.append(camp["id"])

        rtb_adv = http_json("POST", "http://127.0.0.1:18082/api/v1/advertisers",
                            {"name": "ChaosRtbAdv", "dailyBudgetMicros": 100 * ONE_CNY})
        http_json("POST", f"http://127.0.0.1:18082/api/v1/advertisers/{rtb_adv['id']}/fund",
                  {"accountType": "CASH", "orderNo": "RTB-C0", "amountMicros": 50 * ONE_CNY, "remark": "RTB Cash"})
        rtb_camp = http_json("POST", "http://127.0.0.1:18082/api/v1/campaigns", {
            "advertiserId": rtb_adv["id"],
            "name": "ChaosRtbCamp",
            "bidType": "CPC",
            "bidPriceMicros": 2 * ONE_CNY,
            "dailyBudgetMicros": 50 * ONE_CNY,
            "activate": True,
        })

        # Phase 1: Launch 12,000 concurrent requests (2.5x oversubscribed against 4,800 valid quota slots!) across Node-A & Node-B
        # Inject real `SIGSTOP` on Node-B for 4.2s (> 2.2s lease TTL) mid-flight, then `SIGCONT`!
        camp_csv = ",".join(str(c) for c in camp_ids)
        driver_cmd = [
            JAVA_BIN,
            str(DRIVER_JAVA),
            "http://127.0.0.1:18081,http://127.0.0.1:18082",
            camp_csv,
            "32",
            "12000",
            "200000",
        ]
        print("[Chaos Phase 1] Starting 12,000 concurrent requests across Node-A & Node-B...")
        driver_proc = subprocess.Popen(driver_cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

        # Wait until Node-B actually acquires live in-memory quota leases before freezing Node-B with SIGSTOP!
        lease_wait_deadline = time.time() + 10.0
        while time.time() < lease_wait_deadline:
            try:
                mb = http_json("GET", "http://127.0.0.1:18082/api/v1/metrics/summary", timeout=0.5)
                if isinstance(mb, dict) and mb.get("leaseAcquires", 0) >= 4:
                    break
            except Exception:
                pass
            time.sleep(0.05)

        print(f"[Chaos Inject 1] Sending real SIGSTOP to Node-B (pid={node_b.pid}) while holding active leases (4.2s Full-JVM STW Freeze)!")
        os.kill(node_b.pid, signal.SIGSTOP)
        sigstop_ts = time.time()
        time.sleep(4.2)
        print(f"[Chaos Inject 2] Sending SIGCONT to Node-B (pid={node_b.pid}) after {time.time() - sigstop_ts:.2f}s freeze!")
        os.kill(node_b.pid, signal.SIGCONT)

        driver_out, _ = driver_proc.communicate(timeout=120)
        print(driver_out.strip())
        m1 = re.search(r"CHAOS_RESULT_JSON=(\{.*\})", driver_out)
        assert m1, f"Missing CHAOS_RESULT_JSON in driver output: {driver_out}"
        phase1_stats = json.loads(m1.group(1))

        # Phase 2: Node-B acquires BOTH a fresh 5.00 CNY billing lease (spending 0.20 CNY -> 4.80 CNY left in Node-B RAM)
        # AND 5 RTB auctions (5 x 2.00 CNY = 10.00 CNY frozen in Node-B's HashedWheelTimer, TTL=1200ms),
        # then immediately suffers hard `kill -9` (SIGKILL)!
        kill_lease_adv = http_json("POST", "http://127.0.0.1:18082/api/v1/advertisers",
                                   {"name": "ChaosKillLeaseAdv", "dailyBudgetMicros": 100 * ONE_CNY})
        http_json("POST", f"http://127.0.0.1:18082/api/v1/advertisers/{kill_lease_adv['id']}/fund",
                  {"accountType": "CASH", "orderNo": "KL-C0", "amountMicros": 50 * ONE_CNY, "remark": "Kill Lease Cash"})
        kill_lease_camp = http_json("POST", "http://127.0.0.1:18082/api/v1/campaigns", {
            "advertiserId": kill_lease_adv["id"],
            "name": "ChaosKillLeaseCamp",
            "bidType": "CPC",
            "bidPriceMicros": 200_000,
            "dailyBudgetMicros": 50 * ONE_CNY,
            "activate": True,
        })
        kl_click = http_json("POST", "http://127.0.0.1:18082/api/v1/billing/events", {
            "eventId": "CHAOS-KILL9-LEASE-CLICK-0",
            "campaignId": kill_lease_camp["id"],
            "eventType": "CLICK",
            "costMicros": 200_000,
            "mode": "V3_LEASE_MICROBATCH",
        })
        assert kl_click["accepted"] is True

        print("[Chaos Phase 2] Creating 5 RTB reservations + 4.80 CNY unconsumed lease on Node-B, then injecting real `kill -9` (SIGKILL)!")
        for r_idx in range(5):
            r_res = http_json("POST", "http://127.0.0.1:18082/api/v1/billing/rtb/reserve", {
                "reservationId": f"CHAOS-RTB-{r_idx}",
                "campaignId": rtb_camp["id"],
                "maxBidMicros": 2 * ONE_CNY,
                "ttlMs": 1200,
            })
            assert r_res["reserved"] is True

        bal_during_freeze = http_json("GET", f"http://127.0.0.1:18081/api/v1/advertisers/{rtb_adv['id']}/accounts")["redisOnlineBalanceMicros"]
        assert bal_during_freeze == 40 * ONE_CNY, f"Expected 40 CNY during RTB freeze, got {bal_during_freeze}"

        print(f"[Chaos Inject 3] Sending real SIGKILL (kill -9) to Node-B (pid={node_b.pid})!")
        os.kill(node_b.pid, signal.SIGKILL)
        node_b.wait(timeout=10)

        # Wait for Kafka Consumer Group partition rebalance -> Node-A takes all 8 partitions + L2 RTB Reaper + Dead-Node Lease Reaper run!
        deadline = time.time() + 25.0
        rtb_recovered_bal = 0
        kl_recovered_bal = 0
        while time.time() < deadline:
            rtb_recovered_bal = http_json("GET", f"http://127.0.0.1:18081/api/v1/advertisers/{rtb_adv['id']}/accounts")["redisOnlineBalanceMicros"]
            kl_recovered_bal = http_json("GET", f"http://127.0.0.1:18081/api/v1/advertisers/{kill_lease_adv['id']}/accounts")["redisOnlineBalanceMicros"]
            if rtb_recovered_bal == 50 * ONE_CNY and kl_recovered_bal >= 49_800_000:
                break
            time.sleep(0.5)

        assert rtb_recovered_bal == 50 * ONE_CNY, f"Surviving Node-A L2 RTB Reaper failed to recover 10 CNY: got {rtb_recovered_bal}"
        assert kl_recovered_bal >= 49_800_000, f"Surviving Node-A Lease Reaper failed to recover 4.80 CNY killed lease: got {kl_recovered_bal}"
        print(f"[Chaos Verified] Surviving Node-A reclaimed 100% of 5 orphaned RTB reservations ({rtb_recovered_bal}) AND crashed Node-B's 4.80 CNY unconsumed quota lease ({kl_recovered_bal})!")

        # Wait for all accepted Kafka events across all 8 partitions to finish settling into MySQL on surviving Node-A
        drain_deadline = time.time() + 30.0
        settled_rows = 0
        while time.time() < drain_deadline:
            q = subprocess.check_output(
                [*MYSQL_CMD, "-N", "ad_ledger", "-e",
                 "SELECT COUNT(*), COALESCE(SUM(advertiser_charged_micros),0), COALESCE(SUM(platform_comp_micros),0) FROM billing_event WHERE status='SETTLED';"],
                text=True,
            ).strip().split()
            settled_rows = int(q[0])
            if settled_rows >= phase1_stats["accepted"]:
                break
            time.sleep(0.5)

        # Wait 3.5s so any final lease expirations & duplicate failover compensations finish, then run STRICT 5-Way Reconciliation (autoRepair=FALSE)!
        time.sleep(3.5)
        metrics_a = http_json("GET", "http://127.0.0.1:18081/api/v1/metrics/summary")
        recon = http_json("POST", "http://127.0.0.1:18081/api/v1/reconciliation/run?autoRepair=false")

        q_final = subprocess.check_output(
            [*MYSQL_CMD, "-N", "ad_ledger", "-e",
             "SELECT COUNT(*), COALESCE(SUM(advertiser_charged_micros),0), COALESCE(SUM(platform_comp_micros),0) FROM billing_event WHERE status='SETTLED';"],
            text=True,
        ).strip().split()
        final_settled_cnt = int(q_final[0])
        final_charged_micros = int(q_final[1])
        final_comp_micros = int(q_final[2])

        max_cluster_budget_micros = 16 * 60 * ONE_CNY + 200_000  # 960.20 CNY strict ceiling (16 tight campaigns + 1 kill-9 lease click)
        overdelivery_pct = (100.0 * final_comp_micros / final_charged_micros) if final_charged_micros > 0 else 0.0

        report = {
            "clusterTopology": {
                "nodeA": {k: v for k, v in info_a.items() if k != "pid"},
                "nodeB": {k: v for k, v in info_b.items() if k != "pid"},
                "distinctSnowflakeWorkerIds": info_a["snowflakeWorkerId"] != info_b["snowflakeWorkerId"],
            },
            "faultsInjected": [
                "SIGSTOP (4.2s full JVM freeze > 2.2s lease TTL) + SIGCONT split-brain wakeup on Node-B",
                "SIGKILL (kill -9 hard crash) on Node-B with 5 in-memory RTB HashedWheelTimer reservations & 4 Kafka partitions",
            ],
            "trafficAndFailover": phase1_stats,
            "survivorNodeAMetrics": {
                "deadLeaseReapedMicros": metrics_a.get("deadLeaseReapedMicros", 0),
                "fencedSplitBrainDrops": metrics_a.get("fencedSplitBrainDrops", 0),
                "microBatchCompressionRatio": metrics_a.get("microBatchCompressionRatio", 0.0),
            },
            "rtbCrashRecovery": {
                "orphanedReservationsOnKilledNodeB": 5,
                "frozenMicrosDuringNodeBAlive": bal_during_freeze,
                "reclaimedBalanceAfterNodeBDeathMicros": rtb_recovered_bal,
                "zeroLeakVerified": rtb_recovered_bal == 50 * ONE_CNY,
            },
            "financialInvariants": {
                "maxAllowedClusterBudgetMicros": max_cluster_budget_micros,
                "finalSettledEvents": final_settled_cnt,
                "finalAdvertiserChargedMicros": final_charged_micros,
                "finalPlatformOverdeliveryCompMicros": final_comp_micros,
                "overdeliveryRatePct": overdelivery_pct,
                "fiveWayReconAdvertisersChecked": recon["advertisersChecked"],
                "fiveWayReconDiscrepanciesFound": recon["discrepanciesFound"],
            },
        }

        OUT_JSON.write_text(json.dumps(report, indent=2), encoding="utf-8")
        print("=== MULTI-JVM CLUSTER CHAOS REPORT ===")
        print(json.dumps(report, indent=2))

        assert final_charged_micros <= max_cluster_budget_micros, "Advertiser budget cap violated!"
        assert recon["discrepanciesFound"] == 0, f"Expected 0 5-way recon diffs, got: {recon}"
        assert phase1_stats["hardErrors"] == 0, f"Expected 0 unrecovered client errors with failover, got {phase1_stats['hardErrors']}"
        print("ALL MULTI-JVM CHAOS INVARIANTS VERIFIED WITH ZERO DISCREPANCIES!")

    finally:
        for proc in (node_a, node_b):
            if proc.poll() is None:
                try:
                    os.kill(proc.pid, signal.SIGKILL)
                except OSError:
                    pass


if __name__ == "__main__":
    main()
