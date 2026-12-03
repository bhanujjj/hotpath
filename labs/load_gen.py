"""Open-loop constant-arrival-rate load generator comparing all 5 HotPath architecture variants."""

import argparse
import asyncio
import json
from pathlib import Path
import random
import statistics
import sys
import time

from hdrh.histogram import HdrHistogram
import httpx

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from hotpath.embeddings import TOPICS

VARIANTS = [
    {
        "name": "1_baseline",
        "flags": {
            "cache_enabled": False,
            "coalescing_enabled": False,
            "hedged_reads_enabled": False,
            "circuit_breaker_enabled": False,
            "stale_fallback_enabled": False,
        },
    },
    {
        "name": "2_plus_redis_cache",
        "flags": {
            "cache_enabled": True,
            "coalescing_enabled": False,
            "hedged_reads_enabled": False,
            "circuit_breaker_enabled": False,
            "stale_fallback_enabled": False,
        },
    },
    {
        "name": "3_plus_coalescing",
        "flags": {
            "cache_enabled": True,
            "coalescing_enabled": True,
            "hedged_reads_enabled": False,
            "circuit_breaker_enabled": False,
            "stale_fallback_enabled": False,
        },
    },
    {
        "name": "4_plus_hedged_reads",
        "flags": {
            "cache_enabled": True,
            "coalescing_enabled": True,
            "hedged_reads_enabled": True,
            "circuit_breaker_enabled": False,
            "stale_fallback_enabled": False,
        },
    },
    {
        "name": "5_all_on_circuit_breaker",
        "flags": {
            "cache_enabled": True,
            "coalescing_enabled": True,
            "hedged_reads_enabled": True,
            "circuit_breaker_enabled": True,
            "stale_fallback_enabled": True,
        },
    },
]


def build_query_payload(rng: random.Random, hot_pool_size: int = 32) -> dict:
    # 75% hot skewed queries (real agent loop repetition + cold bursts), 25% long-tail cold queries
    if rng.random() < 0.75:
        idx = int(rng.paretovariate(1.4)) % hot_pool_size
        agent_id = f"agent-{idx % 10:03d}"
        topic = TOPICS[idx % len(TOPICS)]
        query = f"hot agent policy {topic} slot {idx}"
    else:
        agent_id = f"agent-{rng.randint(0, 49):03d}"
        topic = TOPICS[rng.randint(0, len(TOPICS) - 1)]
        query = f"cold tail troubleshooting {topic} req {rng.randint(1, 50000)}"

    return {
        "agent_id": agent_id,
        "query": query,
        "k": 10,
        "topic": topic,
        "recency_weight": 0.25,
    }


async def run_open_loop_load(
    api_url: str,
    *,
    rps: float,
    duration_s: float,
    seed: int = 42,
    write_ratio: float = 0.03,
    max_concurrency: int = 128,
) -> dict:
    """True open-loop load generator dispatching requests on fixed arrival schedule."""
    rng = random.Random(seed)
    hist = HdrHistogram(1, 30_000_000, 3)  # 1us to 30s in microseconds
    sem = asyncio.Semaphore(max_concurrency)

    counts = {
        "total_dispatched": 0,
        "ok": 0,
        "errors": 0,
        "cache_hits": 0,
        "coalesced": 0,
        "hedged_won": 0,
        "stale_fallback": 0,
        "reads": 0,
        "writes": 0,
    }

    limits = httpx.Limits(max_connections=max_concurrency + 16, max_keepalive_connections=64)
    async with httpx.AsyncClient(base_url=api_url, timeout=5.0, limits=limits) as client:
        async def fire_one(is_write: bool, payload: dict) -> None:
            async with sem:
                t0 = time.perf_counter()
                try:
                    if is_write:
                        counts["writes"] += 1
                        resp = await client.post("/memories", json=payload)
                    else:
                        counts["reads"] += 1
                        resp = await client.post("/memories/retrieve", json=payload)
                    us = max(1, int((time.perf_counter() - t0) * 1_000_000))
                    hist.record_value(us)
                    if resp.status_code == 200:
                        counts["ok"] += 1
                        if not is_write:
                            body = resp.json()
                            if body.get("cache_hit"):
                                counts["cache_hits"] += 1
                            if body.get("coalesced"):
                                counts["coalesced"] += 1
                            if body.get("hedged_won"):
                                counts["hedged_won"] += 1
                            if body.get("stale_fallback"):
                                counts["stale_fallback"] += 1
                    else:
                        counts["errors"] += 1
                except Exception:
                    us = max(1, int((time.perf_counter() - t0) * 1_000_000))
                    hist.record_value(us)
                    counts["errors"] += 1

        tasks: list[asyncio.Task] = []
        interval = 1.0 / rps
        start = time.perf_counter()
        next_t = start
        end_t = start + duration_s

        while True:
            now = time.perf_counter()
            if now >= end_t:
                break
            if now < next_t:
                await asyncio.sleep(next_t - now)

            counts["total_dispatched"] += 1
            if rng.random() < write_ratio:
                topic = TOPICS[rng.randint(0, len(TOPICS) - 1)]
                payload = {
                    "agent_id": f"agent-{rng.randint(0, 9):03d}",
                    "session_id": "sess-live",
                    "text": f"Live agent update on {topic} event {counts['total_dispatched']}",
                    "metadata": {"topic": topic, "source": "loadgen"},
                    "importance": 0.75,
                }
                tasks.append(asyncio.create_task(fire_one(True, payload)))
            else:
                tasks.append(asyncio.create_task(fire_one(False, build_query_payload(rng))))

            next_t += interval

        await asyncio.gather(*tasks, return_exceptions=True)
        actual_duration = time.perf_counter() - start

    reads = max(1, counts["reads"])
    total = max(1, counts["total_dispatched"])
    return {
        "duration_s": round(actual_duration, 3),
        "target_rps": rps,
        "total_requests": counts["total_dispatched"],
        "throughput_rps": round(counts["ok"] / actual_duration, 2),
        "p50_ms": round(hist.get_value_at_percentile(50.0) / 1000.0, 3),
        "p95_ms": round(hist.get_value_at_percentile(95.0) / 1000.0, 3),
        "p99_ms": round(hist.get_value_at_percentile(99.0) / 1000.0, 3),
        "error_rate_pct": round((counts["errors"] / total) * 100.0, 3),
        "errors": counts["errors"],
        "cache_hit_rate_pct": round((counts["cache_hits"] / reads) * 100.0, 2),
        "coalesced_rate_pct": round((counts["coalesced"] / reads) * 100.0, 2),
        "hedged_win_rate_pct": round((counts["hedged_won"] / reads) * 100.0, 2),
        "stale_fallback_count": counts["stale_fallback"],
    }


def set_toxiproxy_tail_jitter(toxiproxy_url: str, enabled: bool) -> None:
    """Optional light network jitter on mongo1 to simulate realistic multi-AZ primary tail variance."""
    with httpx.Client(base_url=toxiproxy_url, timeout=5.0) as client:
        # Clear any existing toxics
        try:
            toxics = client.get("/proxies/mongo1/toxics").json()
            for t in toxics:
                client.delete(f"/proxies/mongo1/toxics/{t['name']}")
        except Exception:
            pass
        if enabled:
            # Realistic 6ms mean + 18ms jitter simulating cross-AZ primary latency tail
            client.post(
                "/proxies/mongo1/toxics",
                json={
                    "name": "az_tail_jitter",
                    "type": "latency",
                    "attributes": {"latency": 6, "jitter": 18},
                },
            )


async def benchmark_variants(
    api_url: str,
    toxiproxy_url: str,
    out_path: Path,
    rps: float,
    duration_s: float,
    runs: int,
) -> dict:
    results = {"rps": rps, "duration_s": duration_s, "runs": runs, "toxiproxy_jitter": False, "variants": {}}
    set_toxiproxy_tail_jitter(toxiproxy_url, enabled=False)

    try:
        for variant in VARIANTS:
            vname = variant["name"]
            run_list = []
            for r in range(runs):
                with httpx.Client(base_url=api_url, timeout=10.0) as c:
                    c.post("/admin/flags", json=variant["flags"]).raise_for_status()
                    c.post("/admin/flush-cache").raise_for_status()
                # Short 2s cold-query warmup to warm TCP/Motor pools without priming hot-pool keys
                await run_open_loop_load(api_url, rps=40.0, duration_s=2.0, seed=900 + r, write_ratio=0.0)
                if variant["flags"]["cache_enabled"]:
                    with httpx.Client(base_url=api_url, timeout=10.0) as c:
                        c.post("/admin/flush-cache").raise_for_status()
                print(f"[load_gen] Running {vname} (run {r + 1}/{runs} @ {rps} RPS)...", flush=True)
                res = await run_open_loop_load(api_url, rps=rps, duration_s=duration_s, seed=100 + r)
                run_list.append(res)
                print("  ->", json.dumps(res), flush=True)

            metric_keys = [
                "throughput_rps",
                "p50_ms",
                "p95_ms",
                "p99_ms",
                "error_rate_pct",
                "errors",
                "cache_hit_rate_pct",
                "coalesced_rate_pct",
                "hedged_win_rate_pct",
            ]
            median_summary = {
                k: round(statistics.median(item[k] for item in run_list), 3) for k in metric_keys
            }
            results["variants"][vname] = {"median": median_summary, "all_runs": run_list}
    finally:
        set_toxiproxy_tail_jitter(toxiproxy_url, enabled=False)

    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(results, indent=2))
    print("\n=== VARIANT BENCHMARK MEDIANS ===")
    print(json.dumps({k: v["median"] for k, v in results["variants"].items()}, indent=2))
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--api-url", default="http://localhost:8000")
    parser.add_argument("--toxiproxy-url", default="http://localhost:8474")
    parser.add_argument("--out", default="results/raw/variant_benchmarks.json")
    parser.add_argument("--rps", type=float, default=70.0)
    parser.add_argument("--duration", type=float, default=15.0)
    parser.add_argument("--runs", type=int, default=3)
    args = parser.parse_args()
    asyncio.run(
        benchmark_variants(args.api_url, args.toxiproxy_url, Path(args.out), args.rps, args.duration, args.runs)
    )
