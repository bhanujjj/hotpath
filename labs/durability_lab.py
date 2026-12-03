"""Durability Lab: w:1 vs w:majority under (a) primary step-down and (b) network partition."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys
import time
import uuid

from pymongo import MongoClient, WriteConcern
from pymongo.errors import PyMongoError

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from labs.mongo_host import (
    TOXIPROXY_PORTS,
    direct_uri,
    discover_primary,
    get_primary_client,
    restore_mongo1_primary,
    wait_for_all_healthy,
    wait_for_primary,
)


def _docker_env() -> dict[str, str]:
    env = dict(os.environ)
    env["DOCKER_CONFIG"] = "/tmp/docker_cfg"
    return env


def run_stepdown_trial(w: str | int) -> dict:
    restore_mongo1_primary()
    primary_before, primary_port = wait_for_primary()
    coll_name = "durability_lab"
    wc = WriteConcern(w=w, wtimeout=2000)

    trial_id = f"stepdown-w{w}-{uuid.uuid4().hex[:8]}"
    acked_ids: list[str] = []
    latencies_ms: list[float] = []
    first_error_ts: float | None = None
    last_error_ts: float | None = None
    recovered_ts: float | None = None
    stepdown_triggered = False
    stepdown_ts = 0.0

    current_client = MongoClient(
        direct_uri(primary_port),
        directConnection=True,
        serverSelectionTimeoutMS=1500,
        socketTimeoutMS=1500,
        retryWrites=False,
    )
    coll = current_client["hotpath"].get_collection(coll_name, write_concern=wc)

    t_start = time.monotonic()
    seq = 0
    while time.monotonic() - t_start < 10.0:
        if not stepdown_triggered and time.monotonic() - t_start >= 1.5:
            stepdown_triggered = True
            stepdown_ts = time.monotonic()
            try:
                current_client.admin.command("replSetStepDown", 8, force=True)
            except PyMongoError:
                pass

        doc_id = f"{trial_id}-{seq:05d}"
        seq += 1
        t0 = time.perf_counter()
        try:
            coll.insert_one({"_id": doc_id, "trial": trial_id, "w": str(w), "ts": datetime.now(timezone.utc)})
            latencies_ms.append((time.perf_counter() - t0) * 1000.0)
            acked_ids.append(doc_id)
            if first_error_ts is not None and recovered_ts is None:
                recovered_ts = time.monotonic()
        except PyMongoError:
            now = time.monotonic()
            if first_error_ts is None:
                first_error_ts = now
            last_error_ts = now
            try:
                _, new_port = discover_primary(timeout_ms=400)
                if new_port != primary_port:
                    current_client.close()
                    primary_port = new_port
                    current_client = MongoClient(
                        direct_uri(primary_port),
                        directConnection=True,
                        serverSelectionTimeoutMS=1500,
                        socketTimeoutMS=1500,
                        retryWrites=False,
                    )
                    coll = current_client["hotpath"].get_collection(coll_name, write_concern=wc)
            except Exception:
                pass
        time.sleep(0.02)

    current_client.close()
    wait_for_all_healthy()
    time.sleep(1.5)

    verify_client = get_primary_client(timeout_ms=3000)
    verify_coll = verify_client["hotpath"].get_collection(coll_name)
    found = set(
        d["_id"] for d in verify_coll.find({"trial": trial_id, "_id": {"$in": acked_ids}}, {"_id": 1})
    )
    verify_client.close()

    lost = [doc_id for doc_id in acked_ids if doc_id not in found]
    unavail_s = (last_error_ts - first_error_ts) if (first_error_ts and last_error_ts) else 0.0
    recovery_s = (recovered_ts - stepdown_ts) if (recovered_ts and stepdown_ts) else 0.0

    return {
        "fault": "primary_stepdown",
        "w": str(w),
        "primary_before": primary_before,
        "attempted": seq,
        "acknowledged": len(acked_ids),
        "acknowledged_but_lost": len(lost),
        "unavailability_window_s": round(max(0.0, unavail_s), 3),
        "time_to_recover_s": round(max(0.0, recovery_s), 3),
        "write_p50_ms": round(statistics.median(latencies_ms), 2) if latencies_ms else 0.0,
        "write_p95_ms": round(sorted(latencies_ms)[int(0.95 * (len(latencies_ms) - 1))], 2) if latencies_ms else 0.0,
    }


def run_partition_trial(w: str | int) -> dict:
    """Partition mongo1 from mongo2/mongo3 on rs_net while client writes to mongo1 via Toxiproxy."""
    restore_mongo1_primary()
    coll_name = "durability_lab"
    trial_id = f"partition-w{w}-{uuid.uuid4().hex[:8]}"

    direct_client = MongoClient(
        direct_uri(TOXIPROXY_PORTS["mongo1:27017"]),
        directConnection=True,
        serverSelectionTimeoutMS=2000,
        socketTimeoutMS=2500,
        retryWrites=False,
    )
    # Wait until majority replication is healthy before starting pre-partition baseline
    pre_coll = direct_client["hotpath"].get_collection(
        coll_name, write_concern=WriteConcern(w="majority", wtimeout=5000)
    )
    for _ in range(10):
        try:
            pre_coll.insert_one({"_id": f"{trial_id}-warmup", "trial": trial_id, "phase": "warmup"})
            break
        except PyMongoError:
            time.sleep(0.5)

    wc = WriteConcern(w=w, wtimeout=1000)
    direct_coll = direct_client["hotpath"].get_collection(coll_name, write_concern=wc)

    acked_on_stale_primary: list[str] = []
    latencies_ms: list[float] = []
    partitioned = False
    reconnected = False
    first_err_ts: float | None = None
    last_err_ts: float | None = None

    seq = 0
    for _ in range(15):
        doc_id = f"{trial_id}-{seq:05d}"
        seq += 1
        t0 = time.perf_counter()
        direct_coll.insert_one({"_id": doc_id, "trial": trial_id, "w": str(w), "phase": "pre"})
        latencies_ms.append((time.perf_counter() - t0) * 1000.0)
        acked_on_stale_primary.append(doc_id)
        time.sleep(0.02)

    partition_ts = time.monotonic()
    subprocess.run(
        ["docker", "network", "disconnect", "hotpath_rs_net", "hotpath-mongo1"],
        check=True,
        env=_docker_env(),
    )
    partitioned = True

    try:
        while time.monotonic() - partition_ts < 4.5:
            doc_id = f"{trial_id}-{seq:05d}"
            seq += 1
            t0 = time.perf_counter()
            try:
                direct_coll.insert_one(
                    {"_id": doc_id, "trial": trial_id, "w": str(w), "phase": "during_partition"}
                )
                latencies_ms.append((time.perf_counter() - t0) * 1000.0)
                acked_on_stale_primary.append(doc_id)
            except PyMongoError:
                now = time.monotonic()
                if first_err_ts is None:
                    first_err_ts = now
                last_err_ts = now
            time.sleep(0.02)

        rs_recovered_ts = time.monotonic()
        for _ in range(30):
            try:
                node_name, port = discover_primary(timeout_ms=500)
                if node_name != "mongo1:27017":
                    maj_client = MongoClient(direct_uri(port), directConnection=True, serverSelectionTimeoutMS=1500)
                    maj_coll = maj_client["hotpath"].get_collection(
                        coll_name, write_concern=WriteConcern(w="majority", wtimeout=2000)
                    )
                    maj_coll.insert_one({"_id": f"{trial_id}-probe", "trial": trial_id, "phase": "post_election"})
                    maj_client.close()
                    rs_recovered_ts = time.monotonic()
                    break
            except Exception:
                pass
            time.sleep(0.25)
    finally:
        if partitioned and not reconnected:
            subprocess.run(
                ["docker", "network", "connect", "--alias", "mongo1", "hotpath_rs_net", "hotpath-mongo1"],
                check=True,
                env=_docker_env(),
            )
            reconnected = True

    direct_client.close()

    rejoin_t0 = time.monotonic()
    wait_for_all_healthy(timeout_s=45.0)
    time.sleep(2.0)
    rejoin_s = time.monotonic() - rejoin_t0

    verify_client = get_primary_client(timeout_ms=3000)
    verify_coll = verify_client["hotpath"].get_collection(coll_name)
    found = set(
        d["_id"]
        for d in verify_coll.find({"trial": trial_id, "_id": {"$in": acked_on_stale_primary}}, {"_id": 1})
    )
    verify_client.close()

    lost = [doc_id for doc_id in acked_on_stale_primary if doc_id not in found]
    unavail_s = (last_err_ts - first_err_ts) if (first_err_ts and last_err_ts) else 0.0
    total_recover_s = (rs_recovered_ts - partition_ts) + rejoin_s

    return {
        "fault": "network_partition",
        "w": str(w),
        "attempted": seq,
        "acknowledged": len(acked_on_stale_primary),
        "acknowledged_but_lost": len(lost),
        "lost_sample_ids": lost[:5],
        "unavailability_window_s": round(max(0.0, unavail_s), 3),
        "time_to_recover_s": round(max(0.0, total_recover_s), 3),
        "write_p50_ms": round(statistics.median(latencies_ms), 2) if latencies_ms else 0.0,
        "write_p95_ms": round(sorted(latencies_ms)[int(0.95 * (len(latencies_ms) - 1))], 2) if latencies_ms else 0.0,
    }


def main(out_path: Path, runs: int = 3) -> None:
    subprocess.run(
        ["docker", "network", "connect", "--alias", "mongo1", "hotpath_rs_net", "hotpath-mongo1"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env=_docker_env(),
    )
    restore_mongo1_primary()
    for _ in range(5):
        c = get_primary_client(timeout_ms=5000)
        try:
            c["hotpath"]["durability_lab"].delete_many({})
            c.close()
            break
        except PyMongoError:
            c.close()
            time.sleep(1.0)

    all_results: dict = {"runs": runs, "scenarios": {}}
    scenarios = [
        ("stepdown_w1", run_stepdown_trial, 1),
        ("stepdown_w_majority", run_stepdown_trial, "majority"),
        ("partition_w1", run_partition_trial, 1),
        ("partition_w_majority", run_partition_trial, "majority"),
    ]

    for name, fn, w in scenarios:
        trials = []
        for idx in range(runs):
            print(f"[durability_lab] Running {name} (run {idx + 1}/{runs})...", flush=True)
            res = fn(w)
            trials.append(res)
            print("  ->", json.dumps(res), flush=True)

        numeric_keys = [
            "attempted",
            "acknowledged",
            "acknowledged_but_lost",
            "unavailability_window_s",
            "time_to_recover_s",
            "write_p50_ms",
            "write_p95_ms",
        ]
        median_summary = {k: round(statistics.median(t[k] for t in trials), 3) for k in numeric_keys}
        all_results["scenarios"][name] = {"median": median_summary, "all_runs": trials}

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(all_results, indent=2))
    print("\n=== DURABILITY LAB MEDIANS ===")
    print(json.dumps({k: v["median"] for k, v in all_results["scenarios"].items()}, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="results/raw/durability_lab.json")
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    main(Path(args.out), args.runs)
