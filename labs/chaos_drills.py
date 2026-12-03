"""Chaos Drills during open-loop load: resilience ON vs OFF (3 runs each -> median)."""

import argparse
import asyncio
import json
import os
from pathlib import Path
import random
import statistics
import subprocess
import sys
import time

from hdrh.histogram import HdrHistogram
import httpx
from pymongo import MongoClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from hotpath.embeddings import TOPICS
from labs.load_gen import VARIANTS, build_query_payload

RS_URI = "mongodb://localhost:27017,localhost:27018,localhost:27019/?replicaSet=rs0"


def _docker_env() -> dict[str, str]:
    env = dict(os.environ)
    env["DOCKER_CONFIG"] = "/tmp/docker_cfg"
    return env


def ensure_cluster_healthy(api_url: str, toxiproxy_url: str) -> None:
    """Restore any stopped/disconnected containers or toxics before starting a drill."""
    env = _docker_env()
    for c in ("hotpath-mongo1", "hotpath-mongo2", "hotpath-mongo3", "hotpath-cdc"):
        subprocess.run(["docker", "start", c], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env)
    subprocess.run(
        ["docker", "network", "connect", "hotpath_rs_net", "hotpath-mongo1"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env=env,
    )
    with httpx.Client(base_url=toxiproxy_url, timeout=5.0) as client:
        for proxy in ("mongo1", "mongo2", "mongo3"):
            try:
                for t in client.get(f"/proxies/{proxy}/toxics").json():
                    client.delete(f"/proxies/{proxy}/toxics/{t['name']}")
            except Exception:
                pass

    rs = MongoClient(RS_URI, serverSelectionTimeoutMS=5000)
    deadline = time.monotonic() + 45.0
    while time.monotonic() < deadline:
        try:
            st = rs.admin.command("replSetGetStatus")
            members = st.get("members", [])
            healthy = [m for m in members if m.get("health") == 1 and m.get("stateStr") in ("PRIMARY", "SECONDARY")]
            primaries = [m for m in members if m.get("stateStr") == "PRIMARY"]
            if len(healthy) == 3 and len(primaries) == 1:
                break
        except Exception:
            pass
        time.sleep(0.5)
    # Prefer mongo1 as primary before starting a drill
    try:
        if rs.admin.command("hello").get("primary") != "mongo1:27017":
            rs.admin.command("replSetStepDown", 8, force=True)
            time.sleep(2.5)
    except Exception:
        pass
    rs.close()

    # Wait for API health
    deadline = time.monotonic() + 20.0
    with httpx.Client(base_url=api_url, timeout=2.0) as c:
        while time.monotonic() < deadline:
            try:
                if c.get("/health").status_code == 200:
                    return
            except Exception:
                pass
            time.sleep(0.5)


async def run_chaos_window(
    api_url: str,
    toxiproxy_url: str,
    drill_name: str,
    resilience_on: bool,
    rps: float = 80.0,
    total_s: float = 20.0,
) -> dict:
    ensure_cluster_healthy(api_url, toxiproxy_url)
    flags = VARIANTS[4]["flags"] if resilience_on else VARIANTS[0]["flags"]
    with httpx.Client(base_url=api_url, timeout=5.0) as c:
        c.post("/admin/flags", json=flags).raise_for_status()
        c.post("/admin/flush-cache").raise_for_status()

    # Warm hot cache for 4s before injecting fault when resilience is ON
    rng = random.Random(77)
    limits = httpx.Limits(max_connections=128, max_keepalive_connections=64)
    async with httpx.AsyncClient(base_url=api_url, timeout=3.5, limits=limits) as client:
        for _ in range(40):
            await client.post("/memories/retrieve", json=build_query_payload(rng, hot_pool_size=24))

        # Wait 1s for topology monitor to sync
        await asyncio.sleep(1.0)

        hist_all = HdrHistogram(1, 30_000_000, 3)
        hist_during = HdrHistogram(1, 30_000_000, 3)
        per_sec_errors: dict[int, int] = {}
        per_sec_total: dict[int, int] = {}
        stale_hits = 0
        hedged_wins = 0
        total_errors = 0
        total_reqs = 0

        fault_start_s = 3.0
        fault_end_s = 11.0
        fault_injected = False
        fault_healed = False
        first_err_t: float | None = None
        last_err_t: float | None = None
        cdc_recovery_s = 0.0
        env = _docker_env()

        sem = asyncio.Semaphore(96)
        start = time.perf_counter()
        next_t = start

        async def do_req(sec_idx: int, in_fault: bool, payload: dict) -> None:
            nonlocal stale_hits, hedged_wins, total_errors, first_err_t, last_err_t
            async with sem:
                t0 = time.perf_counter()
                per_sec_total[sec_idx] = per_sec_total.get(sec_idx, 0) + 1
                try:
                    r = await client.post("/memories/retrieve", json=payload)
                    us = max(1, int((time.perf_counter() - t0) * 1_000_000))
                    hist_all.record_value(us)
                    if in_fault:
                        hist_during.record_value(us)
                    if r.status_code == 200:
                        body = r.json()
                        if body.get("stale_fallback"):
                            stale_hits += 1
                        if body.get("hedged_won"):
                            hedged_wins += 1
                    else:
                        total_errors += 1
                        per_sec_errors[sec_idx] = per_sec_errors.get(sec_idx, 0) + 1
                        now_rel = time.perf_counter() - start
                        if first_err_t is None:
                            first_err_t = now_rel
                        last_err_t = now_rel
                except Exception:
                    us = max(1, int((time.perf_counter() - t0) * 1_000_000))
                    hist_all.record_value(us)
                    if in_fault:
                        hist_during.record_value(us)
                    total_errors += 1
                    per_sec_errors[sec_idx] = per_sec_errors.get(sec_idx, 0) + 1
                    now_rel = time.perf_counter() - start
                    if first_err_t is None:
                        first_err_t = now_rel
                    last_err_t = now_rel

        def inject_fault() -> None:
            if drill_name == "kill_primary":
                subprocess.Popen(["docker", "stop", "-t", "0", "hotpath-mongo1"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env)
            elif drill_name == "partition_node":
                subprocess.Popen(["docker", "network", "disconnect", "hotpath_rs_net", "hotpath-mongo1"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env)
            elif drill_name == "slow_node":
                with httpx.Client(base_url=toxiproxy_url, timeout=3.0) as tc:
                    tc.post(
                        "/proxies/mongo1/toxics",
                        json={"name": "chaos_slow", "type": "latency", "attributes": {"latency": 220, "jitter": 30}},
                    )
            elif drill_name == "kill_kafka_consumer":
                subprocess.Popen(["docker", "kill", "hotpath-cdc"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env)

        def heal_fault() -> None:
            nonlocal cdc_recovery_s
            if drill_name == "kill_primary":
                subprocess.Popen(["docker", "start", "hotpath-mongo1"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env)
            elif drill_name == "partition_node":
                subprocess.Popen(["docker", "network", "connect", "hotpath_rs_net", "hotpath-mongo1"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env)
            elif drill_name == "slow_node":
                with httpx.Client(base_url=toxiproxy_url, timeout=3.0) as tc:
                    try:
                        tc.delete("/proxies/mongo1/toxics/chaos_slow")
                    except Exception:
                        pass
            elif drill_name == "kill_kafka_consumer":
                t_rec0 = time.monotonic()
                subprocess.run(["docker", "start", "hotpath-cdc"], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env)
                # Measure time until CDC health returns 200
                with httpx.Client(timeout=1.0) as hc:
                    while time.monotonic() - t_rec0 < 20.0:
                        try:
                            if hc.get("http://localhost:8001/health").status_code == 200:
                                cdc_recovery_s = time.monotonic() - t_rec0
                                break
                        except Exception:
                            pass
                        time.sleep(0.25)

        tasks: list[asyncio.Task] = []
        interval = 1.0 / rps
        while True:
            now = time.perf_counter()
            rel = now - start
            if rel >= total_s:
                break
            if not fault_injected and rel >= fault_start_s:
                fault_injected = True
                inject_fault()
            if not fault_healed and rel >= fault_end_s:
                fault_healed = True
                heal_fault()
            if now < next_t:
                await asyncio.sleep(next_t - now)

            sec_idx = int(rel)
            in_fault = fault_start_s <= rel <= fault_end_s
            total_reqs += 1
            tasks.append(asyncio.create_task(do_req(sec_idx, in_fault, build_query_payload(rng, hot_pool_size=24))))
            next_t += interval

        await asyncio.gather(*tasks, return_exceptions=True)
        if not fault_healed:
            heal_fault()

    ensure_cluster_healthy(api_url, toxiproxy_url)
    peak_err_pct = max(
        ((per_sec_errors.get(s, 0) / max(1, per_sec_total.get(s, 1))) * 100.0 for s in per_sec_total),
        default=0.0,
    )
    recovery_window = (
        cdc_recovery_s
        if drill_name == "kill_kafka_consumer"
        else ((last_err_t - first_err_t) if (first_err_t is not None and last_err_t is not None) else 0.0)
    )

    return {
        "drill": drill_name,
        "resilience": "ON" if resilience_on else "OFF",
        "total_requests": total_reqs,
        "total_errors": total_errors,
        "overall_error_pct": round((total_errors / max(1, total_reqs)) * 100.0, 2),
        "peak_1s_error_spike_pct": round(peak_err_pct, 2),
        "p99_during_event_ms": round(hist_during.get_value_at_percentile(99.0) / 1000.0, 2)
        if hist_during.total_count > 0
        else 0.0,
        "p99_overall_ms": round(hist_all.get_value_at_percentile(99.0) / 1000.0, 2),
        "recovery_time_s": round(max(0.0, recovery_window), 2),
        "stale_fallbacks": stale_hits,
        "hedged_wins": hedged_wins,
    }


async def main(api_url: str, toxiproxy_url: str, out_path: Path, rps: float, runs: int) -> None:
    drills = ["kill_primary", "partition_node", "slow_node", "kill_kafka_consumer"]
    output = {"rps": rps, "runs": runs, "drills": {}}

    for drill in drills:
        output["drills"][drill] = {}
        for resilience_on in (False, True):
            label = "resilience_on" if resilience_on else "resilience_off"
            trials = []
            for r in range(runs):
                print(f"[chaos] {drill} ({label}) run {r + 1}/{runs}...", flush=True)
                res = await run_chaos_window(api_url, toxiproxy_url, drill, resilience_on, rps=rps)
                trials.append(res)
                print("  ->", json.dumps(res), flush=True)

            keys = [
                "total_errors",
                "overall_error_pct",
                "peak_1s_error_spike_pct",
                "p99_during_event_ms",
                "p99_overall_ms",
                "recovery_time_s",
                "stale_fallbacks",
                "hedged_wins",
            ]
            output["drills"][drill][label] = {
                "median": {k: round(statistics.median(t[k] for t in trials), 2) for k in keys},
                "all_runs": trials,
            }

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(output, indent=2))
    print("\n=== CHAOS DRILL MEDIANS ===")
    print(
        json.dumps(
            {d: {m: output["drills"][d][m]["median"] for m in output["drills"][d]} for d in drills},
            indent=2,
        )
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--api-url", default="http://localhost:8000")
    parser.add_argument("--toxiproxy-url", default="http://localhost:8474")
    parser.add_argument("--out", default="results/raw/chaos_drills.json")
    parser.add_argument("--rps", type=float, default=80.0)
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    asyncio.run(main(args.api_url, args.toxiproxy_url, Path(args.out), args.rps, args.runs))
