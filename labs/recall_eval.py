"""Measure Recall@k and search latency of HNSW against exact brute-force cosine search."""

import argparse
import json
from pathlib import Path
import random
import statistics
import sys
import time

from pymongo import MongoClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from hotpath.embeddings import TOPICS, embed_text
from hotpath.hnsw_index import HNSWMemoryIndex
from labs.mongo_host import get_primary_client


def evaluate_recall(mongo_uri: str, out_path: Path, num_queries: int = 200, runs: int = 3) -> dict:
    client = get_primary_client(timeout_ms=5000)
    db = client["hotpath"]

    items: list[tuple[str, list[float]]] = []
    for doc in db["memories"].find({"embedding": {"$ne": None}}, {"_id": 1, "embedding": 1}):
        emb = doc.get("embedding")
        if isinstance(emb, list) and len(emb) == 128:
            items.append((str(doc["_id"]), emb))
    client.close()

    if len(items) < 100:
        raise RuntimeError(f"Expected seeded vectorized memories in hotpath.memories, found {len(items)}")

    rng = random.Random(123)
    queries = []
    for q_idx in range(num_queries):
        topic = TOPICS[q_idx % len(TOPICS)]
        q_text = f"troubleshooting {topic} latency sla token config case {rng.randint(100, 999)}"
        queries.append(embed_text(q_text, topic=topic, dim=128))

    configs = [
        {"name": "hnsw_ef64", "ef_search": 64},
        {"name": "hnsw_ef128", "ef_search": 128},
    ]

    results: dict = {"dataset_vectors": len(items), "num_queries": num_queries, "runs": runs, "configs": {}}

    for cfg in configs:
        run_metrics = []
        for _ in range(runs):
            index = HNSWMemoryIndex(dim=128, max_elements=max(len(items) + 1000, 30_000), ef_search=cfg["ef_search"])
            t_build0 = time.perf_counter()
            index.bulk_load(items)
            build_ms = (time.perf_counter() - t_build0) * 1000.0

            recalls = {5: [], 10: [], 20: []}
            hnsw_lat_ms = []
            exact_lat_ms = []

            for q in queries:
                t0 = time.perf_counter()
                exact = index.exact_search(q, k=20)
                exact_lat_ms.append((time.perf_counter() - t0) * 1000.0)

                t1 = time.perf_counter()
                approx = index.search(q, k=20)
                hnsw_lat_ms.append((time.perf_counter() - t1) * 1000.0)

                for k in (5, 10, 20):
                    exact_ids = {doc_id for doc_id, _ in exact[:k]}
                    approx_ids = {doc_id for doc_id, _ in approx[:k]}
                    recalls[k].append(len(exact_ids & approx_ids) / k)

            run_metrics.append(
                {
                    "build_ms": round(build_ms, 2),
                    "recall_at_5": round(statistics.mean(recalls[5]), 4),
                    "recall_at_10": round(statistics.mean(recalls[10]), 4),
                    "recall_at_20": round(statistics.mean(recalls[20]), 4),
                    "hnsw_avg_ms": round(statistics.mean(hnsw_lat_ms), 4),
                    "exact_avg_ms": round(statistics.mean(exact_lat_ms), 4),
                }
            )

        median_summary = {
            k: round(statistics.median(r[k] for r in run_metrics), 4)
            for k in run_metrics[0].keys()
        }
        results["configs"][cfg["name"]] = {
            "ef_search": cfg["ef_search"],
            "median": median_summary,
            "all_runs": run_metrics,
        }

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(results, indent=2))
    print(json.dumps(results, indent=2))
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--mongo-uri", default="mongodb://localhost:27017,localhost:27018,localhost:27019/?replicaSet=rs0")
    parser.add_argument("--out", default="results/raw/recall_eval.json")
    parser.add_argument("--queries", type=int, default=200)
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    evaluate_recall(args.mongo_uri, Path(args.out), args.queries, args.runs)
