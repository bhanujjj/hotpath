"""Seed realistic AI agent memories (20,000 vectorized docs) and facts into MongoDB."""

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import random
import sys
import time

import httpx
from pymongo import MongoClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from hotpath.embeddings import TOPICS, embed_text
from labs.mongo_host import get_primary_client

TEMPLATES = [
    "User asked about {topic} policy and preferred concise step-by-step troubleshooting.",
    "Agent resolved {topic} issue in session {session} after checking recent configuration logs.",
    "Important {topic} constraint noted: SLA target is under 50ms p99 during peak traffic.",
    "Follow-up action for {topic}: verify credentials, rotate token, and confirm audit trail.",
    "Context summary on {topic}: customer requested automated alerts and weekly digest.",
]


def seed(
    mongo_uri: str,
    api_url: str,
    num_memories: int = 20_000,
    num_agents: int = 50,
) -> dict:
    t0 = time.perf_counter()
    rng = random.Random(42)
    client = get_primary_client(timeout_ms=5000)
    db = client["hotpath"]

    db["memories"].delete_many({"metadata.seeded": True})
    db["facts"].delete_many({"seeded": True})

    now = datetime.now(timezone.utc)
    batch = []
    inserted = 0

    for i in range(num_memories):
        agent_id = f"agent-{i % num_agents:03d}"
        session_id = f"sess-{(i // num_agents) % 20:03d}"
        topic = TOPICS[i % len(TOPICS)]
        tmpl = TEMPLATES[i % len(TEMPLATES)]
        text = f"[mem-{i:06d}] {tmpl.format(topic=topic, session=session_id)} detail={rng.randint(100, 999)}"
        emb = embed_text(text, topic=topic, dim=128)
        created_at = now - timedelta(minutes=rng.randint(0, 60 * 24 * 14))
        batch.append(
            {
                "_id": f"seed-{i:06d}",
                "agent_id": agent_id,
                "session_id": session_id,
                "text": text,
                "embedding": emb,
                "metadata": {
                    "topic": topic,
                    "source": rng.choice(["chat", "tool", "doc"]),
                    "seeded": True,
                },
                "importance": round(rng.uniform(0.1, 1.0), 3),
                "created_at": created_at,
                "updated_at": created_at,
            }
        )
        if len(batch) >= 1000:
            db["memories"].insert_many(batch, ordered=False)
            inserted += len(batch)
            batch.clear()

    if batch:
        db["memories"].insert_many(batch, ordered=False)
        inserted += len(batch)

    # Seed facts (5 per agent)
    fact_docs = []
    for a in range(num_agents):
        agent_id = f"agent-{a:03d}"
        for k_idx, key in enumerate(["tier", "region", "language", "max_latency_ms", "owner"]):
            fact_docs.append(
                {
                    "agent_id": agent_id,
                    "key": key,
                    "value": f"val-{a}-{k_idx}",
                    "confidence": 0.98,
                    "seeded": True,
                    "created_at": now,
                    "updated_at": now,
                }
            )
    for fdoc in fact_docs:
        db["facts"].update_one(
            {"agent_id": fdoc["agent_id"], "key": fdoc["key"]},
            {"$set": fdoc},
            upsert=True,
        )

    # Reload API HNSW index
    resp = httpx.post(f"{api_url}/admin/reload-hnsw", timeout=60.0)
    resp.raise_for_status()
    hnsw_info = resp.json()
    elapsed_s = round(time.perf_counter() - t0, 2)
    summary = {
        "memories_seeded": inserted,
        "facts_seeded": len(fact_docs),
        "num_agents": num_agents,
        "hnsw_size": hnsw_info["hnsw_size"],
        "elapsed_s": elapsed_s,
    }
    print(json.dumps(summary, indent=2))
    client.close()
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mongo-uri", default="mongodb://localhost:27017,localhost:27018,localhost:27019/?replicaSet=rs0")
    parser.add_argument("--api-url", default="http://localhost:8000")
    parser.add_argument("--memories", type=int, default=20_000)
    parser.add_argument("--agents", type=int, default=50)
    args = parser.parse_args()
    seed(args.mongo_uri, args.api_url, args.memories, args.agents)
