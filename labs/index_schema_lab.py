"""Index & Schema Lab: 1M documents, explain('executionStats') before/after, ESR, TTL, $indexStats, schema comparison."""

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import random
import statistics
import sys
import time

from pymongo import ASCENDING, DESCENDING, IndexModel, MongoClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from hotpath.embeddings import TOPICS
from labs.mongo_host import get_primary_client

RS_URI = "mongodb://localhost:27017,localhost:27018,localhost:27019/?replicaSet=rs0"


def load_1m_documents(db, target_count: int = 1_000_000, force_reload: bool = False) -> dict:
    coll = db["memories_1m"]
    existing = coll.estimated_document_count()
    if existing >= target_count and not force_reload:
        print(f"[index_lab] memories_1m already has {existing:,} docs; skipping bulk load.")
        return {"documents": existing, "load_seconds": 0.0, "reused_existing": True}

    coll.drop()
    now = datetime.now(timezone.utc)
    batch_size = 10_000
    t0 = time.perf_counter()

    tags_pool = ["sla-critical", "auth", "billing", "k8s", "mongo", "onboarding", "latency", "audit"]
    for start in range(0, target_count, batch_size):
        docs = []
        end = min(start + batch_size, target_count)
        for i in range(start, end):
            # Use coprime strides so agent_id, topic, importance, and working-memory flag are independent
            agent_id = f"agent-{i % 500:03d}"
            session_id = f"sess-{(i // 500) % 50:03d}"
            topic = TOPICS[((i // 500) + i * 7) % len(TOPICS)]
            created_at = now - timedelta(minutes=(i % 20_000))
            is_short_term = ((i // 500) % 10 == 0)
            imp = round((((i // 500) * 17 + i) % 100) / 100.0, 2)
            doc = {
                "agent_id": agent_id,
                "session_id": session_id,
                "memory_type": "working" if is_short_term else "episodic",
                "importance": imp,
                "metadata": {
                    "topic": topic,
                    "source": "tool" if (i % 3 == 0) else "chat",
                },
                "tags": [tags_pool[((i // 500) + i) % len(tags_pool)], tags_pool[(i + 3) % len(tags_pool)]],
                "text": f"Memory event {i} on {topic} for {agent_id} in {session_id}",
                "created_at": created_at,
                "expires_at": (now + timedelta(hours=1)) if is_short_term else None,
            }
            docs.append(doc)
        coll.insert_many(docs, ordered=False)
        if (end % 200_000) == 0:
            print(f"[index_lab] Loaded {end:,} / {target_count:,} documents...", flush=True)

    elapsed = round(time.perf_counter() - t0, 2)
    count = coll.count_documents({})
    print(f"[index_lab] Bulk load complete: {count:,} docs in {elapsed}s", flush=True)
    return {"documents": count, "load_seconds": elapsed, "reused_existing": False}


def _extract_stage(plan: dict) -> str:
    winning = plan.get("queryPlanner", {}).get("winningPlan", {})
    node = winning
    stages = []
    while isinstance(node, dict):
        st = node.get("stage")
        if st:
            stages.append(st)
        if "inputStage" in node:
            node = node["inputStage"]
        elif "inputStages" in node and node["inputStages"]:
            node = node["inputStages"][0]
        else:
            break
    return " -> ".join(stages) if stages else "UNKNOWN"


def explain_median(coll, query_fn, runs: int = 3) -> dict:
    trials = []
    for _ in range(runs):
        exp = query_fn(coll).explain()
        stats = exp["executionStats"]
        trials.append(
            {
                "stage": _extract_stage(exp),
                "nReturned": stats.get("nReturned", 0),
                "docsExamined": stats.get("totalDocsExamined", 0),
                "keysExamined": stats.get("totalKeysExamined", 0),
                "execTimeMs": stats.get("executionTimeMillis", 0),
            }
        )
    return {
        "stage": trials[0]["stage"],
        "nReturned": int(statistics.median(t["nReturned"] for t in trials)),
        "docsExamined": int(statistics.median(t["docsExamined"] for t in trials)),
        "keysExamined": int(statistics.median(t["keysExamined"] for t in trials)),
        "execTimeMs": round(statistics.median(t["execTimeMs"] for t in trials), 2),
        "all_runs": trials,
    }


def run_ttl_verification(db) -> dict:
    """Verify TTL index actively expires short-term working memory documents."""
    ttl_coll = db["working_memory_ttl_demo"]
    ttl_coll.drop()
    ttl_coll.create_index([("expires_at", ASCENDING)], expireAfterSeconds=0, name="idx_working_ttl")
    now = datetime.now(timezone.utc)
    docs = [
        {"_id": f"exp-{i}", "agent_id": "agent-ttl", "expires_at": now - timedelta(seconds=5)}
        for i in range(50)
    ] + [
        {"_id": f"keep-{i}", "agent_id": "agent-ttl", "expires_at": now + timedelta(hours=1)}
        for i in range(10)
    ]
    ttl_coll.insert_many(docs)
    initial_count = ttl_coll.count_documents({})

    # MongoDB TTL monitor runs every ~60s; wait up to 70s for real deletion
    t0 = time.monotonic()
    remaining = initial_count
    while time.monotonic() - t0 < 75.0:
        remaining = ttl_coll.count_documents({})
        if remaining == 10:
            break
        time.sleep(2.0)
    elapsed = round(time.monotonic() - t0, 2)
    return {
        "initial_docs": initial_count,
        "expired_inserted": 50,
        "active_inserted": 10,
        "remaining_after_ttl_sweep": remaining,
        "deleted_count": initial_count - remaining,
        "sweep_wait_s": elapsed,
    }


def run_schema_comparison(db, runs: int = 3) -> dict:
    """Compare Embedded Session Memories vs Referenced (Normalized) Sessions + Events."""
    emb_coll = db["schema_sessions_embedded"]
    sess_coll = db["schema_sessions_ref"]
    evt_coll = db["schema_events_ref"]
    emb_coll.drop()
    sess_coll.drop()
    evt_coll.drop()

    num_sessions = 20_000
    events_per_session = 15  # 300,000 events total
    now = datetime.now(timezone.utc)

    emb_batch = []
    sess_batch = []
    evt_batch = []
    for s in range(num_sessions):
        sid = f"sess-{s:05d}"
        aid = f"agent-{s % 200:03d}"
        evts = [
            {
                "seq": e,
                "text": f"Turn {e} in {sid}",
                "topic": TOPICS[(s + e) % len(TOPICS)],
                "created_at": now - timedelta(seconds=(events_per_session - e) * 10),
            }
            for e in range(events_per_session)
        ]
        emb_batch.append({"_id": sid, "agent_id": aid, "status": "active", "recent_events": evts})
        sess_batch.append({"_id": sid, "agent_id": aid, "status": "active"})
        for ev in evts:
            evt_batch.append({"session_id": sid, "agent_id": aid, **ev})

        if len(emb_batch) >= 2000:
            emb_coll.insert_many(emb_batch, ordered=False)
            sess_coll.insert_many(sess_batch, ordered=False)
            evt_coll.insert_many(evt_batch, ordered=False)
            emb_batch.clear()
            sess_batch.clear()
            evt_batch.clear()

    if emb_batch:
        emb_coll.insert_many(emb_batch, ordered=False)
        sess_coll.insert_many(sess_batch, ordered=False)
        evt_coll.insert_many(evt_batch, ordered=False)

    emb_coll.create_index([("agent_id", ASCENDING)], name="idx_emb_agent")
    sess_coll.create_index([("agent_id", ASCENDING)], name="idx_ref_agent")
    evt_coll.create_index([("session_id", ASCENDING), ("seq", DESCENDING)], name="idx_ref_evt_sess")

    sample_sids = [f"sess-{i * 97 % num_sessions:05d}" for i in range(200)]

    def bench_reads() -> tuple[list[float], list[float]]:
        emb_ms, ref_ms = [], []
        for sid in sample_sids:
            t0 = time.perf_counter()
            doc = emb_coll.find_one({"_id": sid})
            _ = doc["recent_events"][-10:]
            emb_ms.append((time.perf_counter() - t0) * 1000.0)

            t1 = time.perf_counter()
            sdoc = sess_coll.find_one({"_id": sid})
            edocs = list(evt_coll.find({"session_id": sid}).sort("seq", -1).limit(10))
            _ = (sdoc, edocs)
            ref_ms.append((time.perf_counter() - t1) * 1000.0)
        return emb_ms, ref_ms

    def bench_writes() -> tuple[list[float], list[float]]:
        emb_w_ms, ref_w_ms = [], []
        for idx, sid in enumerate(sample_sids):
            ev = {"seq": 1000 + idx, "text": "Append turn", "topic": "mongodb", "created_at": datetime.now(timezone.utc)}
            t0 = time.perf_counter()
            emb_coll.update_one(
                {"_id": sid},
                {"$push": {"recent_events": {"$each": [ev], "$slice": -20}}},
            )
            emb_w_ms.append((time.perf_counter() - t0) * 1000.0)

            t1 = time.perf_counter()
            evt_coll.insert_one({"session_id": sid, "agent_id": "agent-000", **ev})
            ref_w_ms.append((time.perf_counter() - t1) * 1000.0)
        return emb_w_ms, ref_w_ms

    read_runs, write_runs = [], []
    for _ in range(runs):
        er, rr = bench_reads()
        ew, rw = bench_writes()
        read_runs.append(
            {
                "embedded_p50_ms": round(statistics.median(er), 3),
                "embedded_p95_ms": round(sorted(er)[int(0.95 * (len(er) - 1))], 3),
                "referenced_p50_ms": round(statistics.median(rr), 3),
                "referenced_p95_ms": round(sorted(rr)[int(0.95 * (len(rr) - 1))], 3),
            }
        )
        write_runs.append(
            {
                "embedded_p50_ms": round(statistics.median(ew), 3),
                "embedded_p95_ms": round(sorted(ew)[int(0.95 * (len(ew) - 1))], 3),
                "referenced_p50_ms": round(statistics.median(rw), 3),
                "referenced_p95_ms": round(sorted(rw)[int(0.95 * (len(rw) - 1))], 3),
            }
        )

    return {
        "sessions": num_sessions,
        "events_total": num_sessions * events_per_session,
        "read_median": {k: round(statistics.median(r[k] for r in read_runs), 3) for k in read_runs[0]},
        "write_median": {k: round(statistics.median(w[k] for w in write_runs), 3) for k in write_runs[0]},
    }


def main(out_path: Path, docs: int = 1_000_000, runs: int = 3, force_reload: bool = False) -> None:
    client = get_primary_client(timeout_ms=180_000)
    db = client["hotpath"]

    load_info = load_1m_documents(db, target_count=docs, force_reload=force_reload)
    coll = db["memories_1m"]

    # Drop all secondary indexes except _id before "before" measurements
    coll.drop_indexes()

    now = datetime.now(timezone.utc)
    patterns = {
        "q1_esr_agent_recent_high_imp": {
            "description": "Equality (agent_id) + Sort (created_at desc) + Range (importance >= 0.7)",
            "query_fn": lambda c: c.find({"agent_id": "agent-042", "importance": {"$gte": 0.7}})
            .sort("created_at", DESCENDING)
            .limit(20),
            "index": ([("agent_id", ASCENDING), ("created_at", DESCENDING), ("importance", ASCENDING)], "idx_esr_agent_created_imp"),
        },
        "q2_agent_topic_recent": {
            "description": "Filter (agent_id + metadata.topic) + Sort (created_at desc)",
            "query_fn": lambda c: c.find({"agent_id": "agent-042", "metadata.topic": "mongodb"})
            .sort("created_at", DESCENDING)
            .limit(20),
            "index": ([("agent_id", ASCENDING), ("metadata.topic", ASCENDING), ("created_at", DESCENDING)], "idx_agent_topic_created"),
        },
        "q3_session_history": {
            "description": "Session replay (agent_id + session_id) + Sort (created_at desc)",
            "query_fn": lambda c: c.find({"agent_id": "agent-042", "session_id": "sess-007"})
            .sort("created_at", DESCENDING)
            .limit(20),
            "index": ([("agent_id", ASCENDING), ("session_id", ASCENDING), ("created_at", DESCENDING)], "idx_agent_session_created"),
        },
        "q4_multikey_tags_imp": {
            "description": "Multikey tag filter (tags) + Range (importance >= 0.85) + Sort",
            "query_fn": lambda c: c.find({"tags": "sla-critical", "importance": {"$gte": 0.85}})
            .sort("importance", DESCENDING)
            .limit(20),
            "index": ([("tags", ASCENDING), ("importance", DESCENDING)], "idx_tags_importance"),
        },
        "q5_working_memory_ttl": {
            "description": "Short-term working memory lookup on TTL-indexed expires_at",
            "query_fn": lambda c: c.find({"expires_at": {"$gt": now}}).limit(20),
            "index": ([("expires_at", ASCENDING)], "idx_ttl_expires_at", {"expireAfterSeconds": 0}),
        },
    }

    before_results = {}
    for key, spec in patterns.items():
        print(f"[index_lab] Explaining BEFORE index: {key}...", flush=True)
        before_results[key] = explain_median(coll, spec["query_fn"], runs=runs)

    # Create all designed indexes PLUS one intentionally unused index in one collection scan
    print("[index_lab] Building indexes on 1M documents...", flush=True)
    models = []
    for spec in patterns.values():
        idx_spec = spec["index"]
        keys, name = idx_spec[0], idx_spec[1]
        kwargs = idx_spec[2] if len(idx_spec) > 2 else {}
        models.append(IndexModel(keys, name=name, **kwargs))
    models.append(IndexModel([("metadata.source", ASCENDING)], name="idx_unused_legacy_source"))
    coll.create_indexes(models)

    after_results = {}
    for key, spec in patterns.items():
        print(f"[index_lab] Explaining AFTER index: {key}...", flush=True)
        after_results[key] = explain_median(coll, spec["query_fn"], runs=runs)

    # Run real queries so $indexStats accumulates hits for used indexes and 0 for unused index
    for key, spec in patterns.items():
        list(spec["query_fn"](coll))

    index_stats_before = [
        {"name": doc["name"], "ops": int(doc["accesses"]["ops"])}
        for doc in coll.aggregate([{"$indexStats": {}}])
    ]
    unused_indexes = [
        s["name"]
        for s in index_stats_before
        if s["ops"] == 0 and s["name"] not in ("_id_", "idx_ttl_expires_at")
    ]
    for idx_name in unused_indexes:
        coll.drop_index(idx_name)
    index_stats_after = [
        {"name": doc["name"], "ops": int(doc["accesses"]["ops"])}
        for doc in coll.aggregate([{"$indexStats": {}}])
    ]

    print("[index_lab] Running TTL expiration verification (waiting up to ~65s for Mongo TTL sweep)...", flush=True)
    ttl_verification = run_ttl_verification(db)

    print("[index_lab] Running Embedded vs Referenced schema comparison...", flush=True)
    schema_comparison = run_schema_comparison(db, runs=runs)

    output = {
        "load_info": load_info,
        "runs": runs,
        "patterns": {
            k: {
                "description": patterns[k]["description"],
                "before": before_results[k],
                "after": after_results[k],
            }
            for k in patterns
        },
        "index_stats": {
            "before_cleanup": index_stats_before,
            "removed_unused": unused_indexes,
            "after_cleanup": index_stats_after,
        },
        "ttl_verification": ttl_verification,
        "schema_comparison": schema_comparison,
    }
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(output, indent=2))
    print(json.dumps(output, indent=2))
    client.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="results/raw/index_schema_lab.json")
    parser.add_argument("--docs", type=int, default=1_000_000)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--force-reload", action="store_true")
    args = parser.parse_args()
    main(Path(args.out), args.docs, args.runs, args.force_reload)
