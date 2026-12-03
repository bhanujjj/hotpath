"""Durability Lab: w:1 vs w:majority under (a) primary step-down and (b) network partition."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import statistics
import subprocess
import time
import uuid

from pymongo import MongoClient, WriteConcern
from pymongo.errors import PyMongoError

RS_URI = "mongodb://localhost:27017,localhost:27018,localhost:27019/?replicaSet=rs0"
NODE_DIRECT_PORTS = {
    "mongo1:27017": ("hotpath-mongo1", "mongodb://localhost:27117/?directConnection=true"),
    "mongo2:27017": ("hotpath-mongo2", "mongodb://localhost:27118/?directConnection=true"),
    "mongo3:27017": ("hotpath-mongo3", "mongodb://localhost:27119/?directConnection=true"),
}


def _docker_env() -> dict[str, str]:
    env = dict(os.environ)
    env["DOCKER_CONFIG"] = "/tmp/docker_cfg"
    return env


def wait_for_primary(rs_client: MongoClient, timeout_s: float = 30.0) -> str:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            hello = rs_client.admin.command("hello")
            primary = hello.get("primary")
            if primary:
                return primary
        except Exception:
            pass
        time.sleep(0.25)
    raise TimeoutError("Timed out waiting for replica set primary")


def wait_for_all_healthy(rs_client: MongoClient, timeout_s: float = 40.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            status = rs_client.admin.command("replSetGetStatus")
            members = status.get("members", [])
            healthy = [m for m in members if m.get("health") == 1 and m.get("stateStr") in ("PRIMARY", "SECONDARY")]
            if len(healthy) == 3:
                return
        except Exception:
            pass
        time.sleep(0.4)
    raise TimeoutError("Replica set did not recover all 3 healthy members")


def restore_mongo1_primary(rs_client: MongoClient) -> str:
    """Ensure mongo1 is primary before each partition trial for deterministic isolation."""
    wait_for_all_healthy(rs_client)
    primary = wait_for_primary(rs_client)
    if primary == "mongo1:27017":
        return primary
    # Step down current primary so priority-3 mongo1 wins election
    try:
        rs_client.admin.command("replSetStepDown", 10, force=True)
    except Exception:
        pass
    deadline = time.monotonic() + 25.0
    while time.monotonic() < deadline:
        try:
            p = wait_for_primary(rs_client, timeout_s=5.0)
            if p == "mongo1:27017":
                return p
        except Exception:
            pass
        time.sleep(0.5)
    return wait_for_primary(rs_client)


def run_stepdown_trial(rs_client: MongoClient, w: str | int) -> dict:
    wait_for_all_healthy(rs_client)
    primary = wait_for_primary(rs_client)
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

    write_client = MongoClient(
        RS_URI,
        serverSelectionTimeoutMS=2500,
        socketTimeoutMS=2500,
        retryWrites=False,
    )
    coll = write_client["hotpath"].get_collection(coll_name, write_concern=wc)

    t_start = time.monotonic()
    seq = 0
    while time.monotonic() - t_start < 10.0:
        if not stepdown_triggered and time.monotonic() - t_start >= 1.5:
            stepdown_triggered = True
            stepdown_ts = time.monotonic()
            try:
                rs_client.admin.command("replSetStepDown", 8, force=True)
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
        time.sleep(0.02)

    write_client.close()
    wait_for_all_healthy(rs_client)
    time.sleep(1.5)

    # Verify all acknowledged writes survive on majority-committed RS
    verify_coll = rs_client["hotpath"].get_collection(coll_name)
    found = set(
        d["_id"] for d in verify_coll.find({"trial": trial_id, "_id": {"$in": acked_ids}}, {"_id": 1})
    )
    lost = [doc_id for doc_id in acked_ids if doc_id not in found]
    unavail_s = (last_error_ts - first_error_ts) if (first_error_ts and last_error_ts) else 0.0
    recovery_s = (recovered_ts - stepdown_ts) if (recovered_ts and stepdown_ts) else 0.0

    return {
        "fault": "primary_stepdown",
        "w": str(w),
        "primary_before": primary,
        "attempted": seq,
        "acknowledged": len(acked_ids),
        "acknowledged_but_lost": len(lost),
        "unavailability_window_s": round(max(0.0, unavail_s), 3),
        "time_to_recover_s": round(max(0.0, recovery_s), 3),
        "write_p50_ms": round(statistics.median(latencies_ms), 2) if latencies_ms else 0.0,
        "write_p95_ms": round(sorted(latencies_ms)[int(0.95 * (len(latencies_ms) - 1))], 2) if latencies_ms else 0.0,
    }


def run_partition_trial(rs_client: MongoClient, w: str | int) -> dict:
    """Partition mongo1 from mongo2/mongo3 on rs_net while client writes to mongo1 via Toxiproxy."""
    restore_mongo1_primary(rs_client)
    coll_name = "durability_lab"
    wc = WriteConcern(w=w, wtimeout=1500)
    trial_id = f"partition-w{w}-{uuid.uuid4().hex[:8]}"

    # Direct client to mongo1 via Toxiproxy (stays reachable across partition!)
    direct_client = MongoClient(
        NODE_DIRECT_PORTS["mongo1:27017"][1],
        directConnection=True,
        serverSelectionTimeoutMS=1500,
        socketTimeoutMS=1500,
        retryWrites=False,
    )
    direct_coll = direct_client["hotpath"].get_collection(coll_name, write_concern=wc)

    # Also track RS failover client for recovery measurement after mongo2/3 elect new primary
    rs_writer = MongoClient(
        RS_URI,
        serverSelectionTimeoutMS=2000,
        socketTimeoutMS=1500,
        retryWrites=False,
    )

    acked_on_stale_primary: list[str] = []
    latencies_ms: list[float] = []
    partitioned = False
    partition_ts = 0.0
    reconnected = False
    first_err_ts: float | None = None
    last_err_ts: float | None = None

    # Pre-partition baseline writes
    seq = 0
    for _ in range(15):
        doc_id = f"{trial_id}-{seq:05d}"
        seq += 1
        t0 = time.perf_counter()
        direct_coll.insert_one({"_id": doc_id, "trial": trial_id, "w": str(w), "phase": "pre"})
        latencies_ms.append((time.perf_counter() - t0) * 1000.0)
        acked_on_stale_primary.append(doc_id)
        time.sleep(0.02)

    # Disconnect mongo1 from rs_net (isolates mongo1 from mongo2 & mongo3 while mongo1_net stays up!)
    partition_ts = time.monotonic()
    subprocess.run(
        ["docker", "network", "disconnect", "hotpath_rs_net", "hotpath-mongo1"],
        check=True,
        env=_docker_env(),
    )
    partitioned = True

    try:
        # Write directly to partitioned mongo1 for 4.5s (captures stale-primary window + step-down)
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

        # Wait until majority side (mongo2/mongo3) elects new primary and accepts writes
        rs_recover_start = time.monotonic()
        rs_recovered_ts = rs_recover_start
        rs_coll = rs_writer["hotpath"].get_collection(coll_name, write_concern=WriteConcern(w="majority", wtimeout=2000))
        for _ in range(30):
            try:
                probe_id = f"{trial_id}-probe-{uuid.uuid4().hex[:6]}"
                rs_coll.insert_one({"_id": probe_id, "trial": trial_id, "phase": "post_election"})
                rs_recovered_ts = time.monotonic()
                break
            except PyMongoError:
                time.sleep(0.25)
    finally:
        if partitioned and not reconnected:
            subprocess.run(
                ["docker", "network", "connect", "hotpath_rs_net", "hotpath-mongo1"],
                check=True,
                env=_docker_env(),
            )
            reconnected = True

    direct_client.close()
    rs_writer.close()

    # Wait for mongo1 to rejoin, roll back divergent oplog entries, and rejoin as healthy member
    rejoin_t0 = time.monotonic()
    wait_for_all_healthy(rs_client, timeout_s=45.0)
    time.sleep(2.0)
    rejoin_s = time.monotonic() - rejoin_t0

    verify_coll = rs_client["hotpath"].get_collection(coll_name)
    found = set(
        d["_id"]
        for d in verify_coll.find({"trial": trial_id, "_id": {"$in": acked_on_stale_primary}}, {"_id": 1})
    )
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
    rs_client = MongoClient(RS_URI, serverSelectionTimeoutMS=5000)
    rs_client["hotpath"]["durability_lab"].delete_many({})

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
            res = fn(rs_client, w)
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
    rs_client.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="results/raw/durability_lab.json")
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    main(Path(args.out), args.runs)
