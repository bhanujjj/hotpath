# HotPath

A failure-tolerant, low-latency retrieval and memory layer for AI agents built on a 3-node MongoDB replica set, FastAPI, Redis, Apache Kafka, HNSW vector search, Toxiproxy, Prometheus, and Grafana.

Every metric in this repository was measured on live containers running on **Apple M2 (8 cores, 8.0 GB RAM, macOS 26.6.2)** using an open-loop constant-arrival-rate load generator (`HdrHistogram`). Raw JSON outputs and reproducible scripts live in [`results/raw/`](results/raw/) and [`labs/`](labs/).

---

## Architecture

```
                         ┌──────────────────────────────┐
                         │   Open-Loop Load Generator   │
                         │  / Agent Clients (FastAPI)   │
                         └──────────────┬───────────────┘
                                        │ HTTP
                                        ▼
┌───────────────────────────────────────────────────────────────────────────────┐
│                            HotPath FastAPI Service (:8000)                    │
│                                                                               │
│  ┌──────────────┐   ┌──────────────────┐   ┌───────────────────────────────┐  │
│  │ Redis Cache  │──▶│  Single-Flight   │──▶│  In-Process HNSW (hnswlib)    │  │
│  │ (O(1) ver +  │   │  Coalescing      │   │  cosine candidate IDs         │  │
│  │  stale TTL)  │   └────────┬─────────┘   └───────────────┬───────────────┘  │
│  └──────▲───────┘            │                             │                  │
│         │                    ▼                             ▼                  │
│         │           ┌──────────────────────────────────────────────┐          │
│         │           │ Per-Dependency Circuit Breakers (150ms r /   │          │
│         │           │ 1.5s cooldown) + Jitter Retries + Hedged     │          │
│         │           │ Reads across replicas                        │          │
│         │           └────────┬───────────────────────┬─────────────┘          │
└─────────┼────────────────────┼───────────────────────┼────────────────────────┘
          │                    │ primary               │ hedged secondary
          │                    ▼                       ▼
          │           ┌──────────────────────────────────────────────┐
          │           │         Toxiproxy (:8474 / :27117-27119)     │
          │           └──┬──────────────────┬──────────────────┬─────┘
          │              ▼                  ▼                  ▼
          │         ┌─────────┐        ┌─────────┐        ┌─────────┐
          │         │ mongo1  │◄──────►│ mongo2  │◄──────►│ mongo3  │
          │         │ PRIMARY │  rs0   │SECONDARY│  rs0   │SECONDARY│
          │         └────┬────┘        └─────────┘        └─────────┘
          │              │ Change Streams (+ persisted resume token in _cdc_state)
          │              ▼
          │         ┌─────────┐        ┌──────────────────────────────┐
          │         │  Kafka  │───────▶│ Idempotent CDC Worker (:8001)│
          │         │ (KRaft) │        │  - Redis SETNX dedup         │
          └─────────┴─────────┴────────│  - O(1) agent_ver bump       │
            Redis Pub/Sub HNSW sync    │  - Recent list + HNSW upsert │
                                       └──────────────────────────────┘
```

### Vector Search Choice: 3-Node Replica Set + In-Process HNSW vs. `mongodb-atlas-local`
- **`mongodb/mongodb-atlas-local` constraint:** `mongodb-atlas-local` bundles `mongod` + `mongot` inside a **single-node** replica set (`rs0` with 1 member) to power `$vectorSearch`. It cannot run a 3-node replica set with multi-container failover, hedged secondary reads, or `w:1` vs. `w:majority` split-brain durability testing.
- **HotPath choice:** Run a genuine **3-node MongoDB 7.0 replica set (`mongo1`, `mongo2`, `mongo3`)** as the durable source of truth (using `mongo:7.0` rather than `mongo:8.0` due to `SERVER-121912` on Linux kernel `7.0.11` inside OrbStack) paired with an **in-process `hnswlib` cosine index** (`M=32, ef_construction=200, ef_search=128`) warmed from MongoDB on startup and kept synchronized via **Change Streams → Kafka → Idempotent Consumer → Redis Pub/Sub**.

---

## Reproducing Benchmarks

Start the stack and reproduce the variant benchmarks with a single command:

```bash
make up && make seed && make bench
```

Additional one-command targets:
- `make test` — unit tests + live integration correctness tests (`w:majority`, idempotent CDC, resume-token recovery)
- `make recall` — HNSW parameter sweep (`M`, `ef_construction`, `ef_search`) with real `BAAI/bge-small-en-v1.5` (384-dim) embeddings vs. exact cosine search
- `make durability` — `w:1` vs. `w:majority` step-down (3 runs) and high-volume network partition (>=1,000 writes/run, 5 runs)
- `make index-lab` — 1,000,000 documents `explain()`, ESR compound index, TTL sweep, `$indexStats`, and embedded vs. referenced schema comparison
- `make chaos` — open-loop load during primary kill, full primary isolation partition, 220 ms slow node, and Kafka CDC kill/restart
- `make charts` — regenerate PNG plots in `results/charts/`
- `make all` — run everything end-to-end

Endpoints when running: API `http://localhost:8000` (`/docs`, `/health`, `/metrics`), CDC Worker `http://localhost:8001`, Prometheus `http://localhost:9090`, Grafana `http://localhost:3000` (`admin` / `hotpath`), Toxiproxy `http://localhost:8474`.

---

## Measured Results Summary

### 1. Open-Loop Variant Comparison (`70 RPS`, 15s runs, no artificial jitter, median of 3 runs)
Dataset: 20,000 vectorized memories, 250 facts, 50 agents. Each run performs a 2s cold-query warmup (`40 RPS`) to warm TCP/Motor pools and flushes Redis before measurement.

> **Steady-state finding:** Hedging and coalescing gave **no steady-state latency benefit** at 70 RPS and only helped under faults/overload. When MongoDB is healthy and below its uncached saturation knee (~75–85 RPS on this host), primary reads already finish in ~3.5 ms, so Redis caching improves p50 (`3.47 ms → 2.71 ms`) while shedding ~70% of database read load, whereas speculative hedging adds slight tail overhead (`p99 = 56.96 ms`).

| Variant | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (RPS) | Errors (%) | Cache Hit (%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `1_baseline` | 3.47 | 12.65 | 23.52 | 70.03 | 0.00 | 0.00 |
| `2_plus_redis_cache` | 2.71 | 13.34 | 36.54 | 70.05 | 0.00 | 69.97 |
| `3_plus_coalescing` | 2.45 | 11.52 | 21.57 | 70.04 | 0.00 | 70.55 |
| `4_plus_hedged_reads` | 4.07 | 32.45 | 56.96 | 70.04 | 0.00 | 70.55 |
| `5_all_on_circuit_breaker` | 2.85 | 15.53 | 39.33 | 70.05 | 0.00 | 70.55 |

![Variant Latency and Throughput](results/charts/variant_latency_throughput.png)

### 2. Chaos Drills Under Load (`70 RPS` Open-Loop, Resilience OFF vs. ON, median of 3 runs)
Tuned resilience settings: `mongo_read_timeout_s = 0.15s`, `breaker_failure_threshold = 3`, `breaker_recovery_timeout_s = 1.5s`, `retry_base_delay_s = 0.005s`, topology refresh `0.5s`, direct client `connect/socketTimeout = 250/300ms`.

| Drill | Mode | p99 During Fault (ms) | Overall p99 (ms) | Peak 1s Error Spike (%) | Overall Error (%) | Recovery Time (s) | Stale / Hedged Wins |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Kill Primary (`mongo1`) | OFF | 1171.45 | 861.70 | 54.29 | 2.71 | 1.14 | 0 / 0 |
| Kill Primary (`mongo1`) | ON | 39.39 | 80.89 | 0.00 | 0.00 | 0.00 | 0 / 8 |
| Partition Primary (`mongo1` isolated; `mongo2` elected in ~3.4s) | OFF | 1612.80 | 1550.34 | 100.00 | 37.90 | 9.28 | 0 / 0 |
| Partition Primary (`mongo1` isolated; `mongo2` elected in ~3.28s) | ON | 29.90 | 28.11 | 0.00 | 0.00 | 0.00 | 0 / 15 |
| Slow Node (`mongo1` +220ms ± 30ms) | OFF | 1514.49 | 1509.38 | 50.00 | 2.64 | 0.56 | 0 / 0 |
| Slow Node (`mongo1` +220ms ± 30ms) | ON | 308.99 | 59.30 | 27.14 | 2.71 | 1.64 | 0 / 109 |
| Kill & Restart Kafka CDC Worker | OFF | 26.70 | 299.01 | 0.00 | 0.00 | 1.58 | 0 / 0 |
| Kill & Restart Kafka CDC Worker | ON | 18.37 | 369.41 | 0.00 | 0.00 | 1.25 | 0 / 1 |

![Chaos Drills](results/charts/chaos_drills.png)

### 3. Durability Lab (`w:1` vs. `w:majority`)
Partition runs use 8 concurrent writer threads sending 11,339–46,684 writes per run across 5 runs (step-down: 3 runs).

| Scenario | Attempted Median [Range] | Acknowledged Median [Range] | Acknowledged-but-Lost Median [Range] | Unavailability (s) | Recovery (s) | Write p50 / p95 (ms) |
| --- | --- | --- | --- | ---: | ---: | --- |
| Primary Step-Down (`w:1`) | 632 [620–650] | 501 [498–505] | **0** [0–0] | 3.066 | 3.109 | 0.78 / 3.71 |
| Primary Step-Down (`w:majority`) | 513 [270–515] | 368 [249–369] | **0** [0–0] | 3.159 | 3.498 | 4.94 / 9.22 |
| Network Partition (`w:1`) | 43,810 [41,857–46,684] | 31,799 [30,193–34,321] | **27,008** [26,641–29,556] | 1.583 | 7.961 | 0.75 / 2.17 |
| Network Partition (`w:majority`) | 15,666 [11,339–17,425] | 966 [7–1,315] | **0** [0–0] | 4.469 | 12.131 | 4.83 / 17.62 |

![Durability Lab](results/charts/durability_lab.png)

### 4. Index & Schema Lab (`1,000,000` Documents, median of 3 runs)
- **Bulk load:** `1,000,000` documents in `65.04 s`.
- **`$indexStats` cleanup:** Detected unused `idx_unused_legacy_source` (`ops: 0`) and dropped it.
- **TTL expiration:** Inserted `50` expired + `10` active docs; MongoDB's TTL sweep deleted all `50` in `52.82 s`, leaving `10`.
- **Schema choice (20k sessions / 300k events):** Embedded reads `0.349 ms` p50 (`1.028 ms` p95) vs. Referenced `0.745 ms` p50 (`2.288 ms` p95); Embedded `$push + $slice` writes `6.157 ms` p50 vs. Referenced `insert_one` `5.992 ms` p50.

| Query Pattern | Before Stage | Before Docs / Keys | Before Time (ms) | After Stage | After Docs / Keys | After Time (ms) |
| --- | --- | ---: | ---: | --- | ---: | ---: |
| Q1: ESR (`agent_id` + `created_at` desc + `importance >= 0.7`) | `SORT -> COLLSCAN` | 1,000,000 / 0 | 960 | `LIMIT -> FETCH -> IXSCAN` | 20 / 22 | 0 |
| Q2: `agent_id` + `metadata.topic` + `created_at` desc | `SORT -> COLLSCAN` | 1,000,000 / 0 | 764 | `LIMIT -> FETCH -> IXSCAN` | 20 / 20 | 2 |
| Q3: `agent_id` + `session_id` + `created_at` desc | `SORT -> COLLSCAN` | 1,000,000 / 0 | 700 | `LIMIT -> FETCH -> IXSCAN` | 20 / 20 | 0 |
| Q4: Multikey `tags` + `importance >= 0.85` desc | `SORT -> COLLSCAN` | 1,000,000 / 0 | 963 | `LIMIT -> FETCH -> IXSCAN` | 20 / 20 | 0 |
| Q5: Working memory TTL (`expires_at > now`) | `LIMIT -> COLLSCAN` | 20 / 0 | 0 | `LIMIT -> FETCH -> IXSCAN` | 20 / 20 | 0 |

![Index Lab](results/charts/index_lab_before_after.png)

### 5. Retrieval Quality (`Recall@k` with Real `BAAI/bge-small-en-v1.5` Embeddings, 5,000 Docs, 200 Queries, median of 3 runs)

| HNSW Config (`M`, `ef_construction`, `ef_search`) | Build (ms) | Recall@5 | Recall@10 | Recall@20 | HNSW Avg (ms) | Exact BLAS Avg (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `M=16, ef_c=128, ef=64` | 347.51 | 0.9990 | 1.0000 | 1.0000 | 0.1595 | 0.1914 |
| `M=32, ef_c=200, ef=64` | 566.34 | 0.9990 | 1.0000 | 1.0000 | 0.2372 | 0.1914 |
| `M=32, ef_c=200, ef=128` | 562.75 | 0.9990 | 1.0000 | 1.0000 | 0.3292 | 0.1914 |
| `M=32, ef_c=200, ef=256` | 484.57 | 0.9990 | 1.0000 | 1.0000 | 0.4585 | 0.1914 |
| `M=48, ef_c=400, ef=256` | 774.93 | 0.9990 | 1.0000 | 1.0000 | 0.5495 | 0.1914 |

---

## Limitations

1. **Single-machine Docker virtualization:** All 11 containers (3 `mongod` nodes, Kafka, Redis, Toxiproxy, API, CDC, Prometheus, Grafana) and the load generator ran on a single **Apple M2 (8 cores, 8 GB RAM)** laptop. Host CPU scheduling and shared VM I/O limit peak uncached throughput to ~75–85 RPS on 1 Uvicorn worker; multi-host network latency only occurs when injected via Toxiproxy.
2. **Request rate and workload shape:** Steady-state benchmarks ran at `70 RPS` (below the single-worker uncached saturation knee) with a synthetic Zipfian hot-key / 25% cold-tail query distribution and `3%` writes. **Hedging and request coalescing gave no steady-state benefit at 70 RPS** (hedging slightly raised p99 from `23.52 ms` to `56.96 ms`) and only paid off under faults or tail-latency spikes.
3. **Timeout vs. slow-node error trade-off:** Tuning `mongo_read_timeout_s` down to `0.15s` and `breaker_failure_threshold` to `3` eliminated errors and cut p99 on `kill_primary` (`4382.72 ms → 39.39 ms`) and `partition_node` (`1612.80 ms → 29.90 ms`), at the cost of tripping the breaker (`2.71%` errors) when `slow_node` injected `220 ms ± 30 ms` latency above the `150 ms` read timeout.
4. **Synthetic API load vs. real embedding corpus:** `labs/recall_eval.py` uses real `BAAI/bge-small-en-v1.5` (384-dim) transformer embeddings on 5,000 structured agent memory texts (where `Recall@10` reached `1.0` across all configs and exact numpy BLAS was `0.1914 ms`), while the live HTTP load test uses lightweight 128-dim deterministic embeddings so HTTP benchmarks isolate database/cache behavior rather than local ONNX CPU cost.
5. **Atlas `$vectorSearch` not multi-node testable locally:** `mongodb-atlas-local` runs as a single-node replica set only, so multi-node failover and secondary hedged reads could only be tested with in-process HNSW synced via Kafka CDC.
