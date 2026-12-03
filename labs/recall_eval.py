"""Measure Recall@k and search latency across tuned HNSW settings using real BAAI/bge-small-en-v1.5 text embeddings."""

import argparse
import json
from pathlib import Path
import random
import statistics
import sys
import time

from fastembed import TextEmbedding
import numpy as np

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from hotpath.hnsw_index import HNSWMemoryIndex

DOMAINS = [
    ("billing", ["invoice reconciliation", "prorated seat upgrade", "failed card retry", "tax exemption certificate", "enterprise contract renewal"]),
    ("authentication", ["OAuth2 refresh token rotation", "SAML assertion clock skew", "MFA recovery code", "session cookie SameSite policy", "API key revocation"]),
    ("kubernetes", ["CrashLoopBackOff memory limit", "HorizontalPodAutoscaler lag", "ingress TLS handshake failure", "CoreDNS timeout under load", "node taint eviction"]),
    ("mongodb", ["oplog window exhaustion", "replica set election timeout", "ESR compound index selectivity", "WiredTiger cache eviction", "writeConcern majority rollback"]),
    ("latency", ["open-loop tail latency spike", "single-flight request coalescing", "adaptive p95 hedged read", "connection pool saturation", "Redis pipeline batching"]),
    ("security", ["RBAC least-privilege audit", "secret rotation webhook", "rate limiter token bucket", "audit log tamper check", "IP allowlist enforcement"]),
    ("debugging", ["deadlock in async worker", "memory leak in cache LRU", "Kafka consumer lag spike", "stale read after failover", "circuit breaker half-open flap"]),
    ("workflow", ["multi-step tool retry", "agent working memory TTL", "checkpoint resume token", "idempotent event consumer", "parallel subagent fanout"]),
]

ACTORS = ["customer support agent", "SRE triage bot", "checkout assistant", "compliance reviewer", "deployment copilot", "incident responder"]
OUTCOMES = [
    "resolved automatically with fallback cache",
    "escalated to on-call engineer after 3 retries",
    "mitigated by switching read preference to secondary",
    "confirmed fixed in staging before production rollout",
    "logged as high-priority working memory for next session",
]


def build_real_corpus(num_docs: int = 5000, num_queries: int = 200) -> tuple[list[tuple[str, str]], list[str]]:
    rng = random.Random(2026)
    docs: list[tuple[str, str]] = []
    for i in range(num_docs):
        domain, scenarios = DOMAINS[i % len(DOMAINS)]
        scenario = scenarios[(i // len(DOMAINS)) % len(scenarios)]
        actor = ACTORS[rng.randrange(len(ACTORS))]
        outcome = OUTCOMES[rng.randrange(len(OUTCOMES))]
        latency_ms = rng.randint(2, 450)
        region = rng.choice(["us-east-1", "eu-west-1", "ap-south-1", "us-west-2"])
        text = (
            f"Memory {i}: {actor} handled {domain} {scenario} in {region} "
            f"(observed {latency_ms}ms p99) and {outcome}."
        )
        docs.append((f"mem-{i:05d}", text))

    queries: list[str] = []
    for q in range(num_queries):
        domain, scenarios = DOMAINS[q % len(DOMAINS)]
        scenario = scenarios[rng.randrange(len(scenarios))]
        actor = ACTORS[rng.randrange(len(ACTORS))]
        region = rng.choice(["us-east-1", "eu-west-1", "ap-south-1", "us-west-2"])
        queries.append(f"How did {actor} handle {domain} {scenario} in {region}?")
    return docs, queries


def evaluate_recall(out_path: Path, num_docs: int = 5000, num_queries: int = 200, runs: int = 3) -> dict:
    print(f"[recall_eval] Embedding {num_docs} documents + {num_queries} queries with BAAI/bge-small-en-v1.5...", flush=True)
    model = TextEmbedding("BAAI/bge-small-en-v1.5")
    docs, queries = build_real_corpus(num_docs=num_docs, num_queries=num_queries)

    t_emb0 = time.perf_counter()
    doc_vecs = [np.asarray(v, dtype=np.float32) for v in model.embed([t for _, t in docs], batch_size=64)]
    query_vecs = [np.asarray(v, dtype=np.float32) for v in model.embed(queries, batch_size=64)]
    embed_total_s = round(time.perf_counter() - t_emb0, 2)
    dim = int(doc_vecs[0].shape[0])
    items = [(doc_id, vec.tolist()) for (doc_id, _), vec in zip(docs, doc_vecs)]
    print(f"[recall_eval] Embedded {num_docs + num_queries} texts (dim={dim}) in {embed_total_s}s", flush=True)

    # Exact brute-force ground truth once
    doc_mat = np.vstack(doc_vecs)
    doc_mat = doc_mat / np.clip(np.linalg.norm(doc_mat, axis=1, keepdims=True), 1e-8, None)
    exact_top20: list[list[str]] = []
    exact_lat_ms: list[float] = []
    for qv in query_vecs:
        qn = qv / max(float(np.linalg.norm(qv)), 1e-8)
        t0 = time.perf_counter()
        sims = doc_mat @ qn
        top_idx = np.argpartition(-sims, 19)[:20]
        top_idx = top_idx[np.argsort(-sims[top_idx])]
        exact_lat_ms.append((time.perf_counter() - t0) * 1000.0)
        exact_top20.append([docs[int(i)][0] for i in top_idx])
    exact_avg_ms = round(statistics.mean(exact_lat_ms), 4)

    configs = [
        {"name": "M16_efc128_ef64", "M": 16, "ef_construction": 128, "ef_search": 64},
        {"name": "M32_efc200_ef64", "M": 32, "ef_construction": 200, "ef_search": 64},
        {"name": "M32_efc200_ef128", "M": 32, "ef_construction": 200, "ef_search": 128},
        {"name": "M32_efc200_ef256", "M": 32, "ef_construction": 200, "ef_search": 256},
        {"name": "M48_efc400_ef256", "M": 48, "ef_construction": 400, "ef_search": 256},
    ]

    results: dict = {
        "embedding_model": "BAAI/bge-small-en-v1.5",
        "dim": dim,
        "dataset_vectors": num_docs,
        "num_queries": num_queries,
        "runs": runs,
        "embed_total_s": embed_total_s,
        "exact_avg_ms": exact_avg_ms,
        "configs": {},
    }

    for cfg in configs:
        run_metrics = []
        for _ in range(runs):
            index = HNSWMemoryIndex(
                dim=dim,
                max_elements=num_docs + 1000,
                ef_construction=cfg["ef_construction"],
                M=cfg["M"],
                ef_search=cfg["ef_search"],
            )
            t_build0 = time.perf_counter()
            index.bulk_load(items)
            build_ms = (time.perf_counter() - t_build0) * 1000.0

            recalls = {5: [], 10: [], 20: []}
            hnsw_lat_ms = []
            for qv, exact_ids_20 in zip(query_vecs, exact_top20):
                t1 = time.perf_counter()
                approx = index.search(qv, k=20)
                hnsw_lat_ms.append((time.perf_counter() - t1) * 1000.0)
                for k in (5, 10, 20):
                    exact_set = set(exact_ids_20[:k])
                    approx_set = {doc_id for doc_id, _ in approx[:k]}
                    recalls[k].append(len(exact_set & approx_set) / k)

            run_metrics.append(
                {
                    "build_ms": round(build_ms, 2),
                    "recall_at_5": round(statistics.mean(recalls[5]), 4),
                    "recall_at_10": round(statistics.mean(recalls[10]), 4),
                    "recall_at_20": round(statistics.mean(recalls[20]), 4),
                    "hnsw_avg_ms": round(statistics.mean(hnsw_lat_ms), 4),
                    "exact_avg_ms": exact_avg_ms,
                }
            )

        median_summary = {
            k: round(statistics.median(r[k] for r in run_metrics), 4)
            for k in run_metrics[0].keys()
        }
        results["configs"][cfg["name"]] = {
            "M": cfg["M"],
            "ef_construction": cfg["ef_construction"],
            "ef_search": cfg["ef_search"],
            "median": median_summary,
            "all_runs": run_metrics,
        }

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(results, indent=2))
    print(json.dumps({k: v["median"] for k, v in results["configs"].items()}, indent=2))
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="results/raw/recall_eval.json")
    parser.add_argument("--docs", type=int, default=5000)
    parser.add_argument("--queries", type=int, default=200)
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    evaluate_recall(Path(args.out), args.docs, args.queries, args.runs)
