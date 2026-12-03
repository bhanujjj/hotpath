# HotPath

A failure-tolerant, low-latency retrieval and memory layer for AI agents built on a 3-node MongoDB replica set, FastAPI, Redis, Apache Kafka, HNSW vector search, Toxiproxy, Prometheus, and Grafana.

Every metric in this repository was measured on live containers running on **Apple M2 (8 cores, 8 GB RAM, macOS 26.6.2)** using an open-loop constant-arrival-rate load generator (`HdrHistogram`) across 3 runs per experiment (reporting medians). Raw JSON outputs and reproducible scripts live in [`results/raw/`](results/raw/) and [`labs/`](labs/).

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
│  │ (O(1) ver +  │   │  Coalescing      │   │  128-dim cosine candidate IDs │  │
│  │  stale TTL)  │   └────────┬─────────┘   └───────────────┬───────────────┘  │
│  └──────▲───────┘            │                             │                  │
│         │                    ▼                             ▼                  │
│         │           ┌──────────────────────────────────────────────┐          │
│         │           │ Per-Dependency Circuit Breakers + Jitter     │          │
│         │           │ Retries + Adaptive p95 Hedged Reads          │          │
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
- **`mongodb/mongodb-atlas-local` constraint:** `mongodb-atlas-local` bundles `mongod` + `mongot` inside a **single-node** replica set (`rs0` with 1 member) to power `$vectorSearch`. It cannot run a 3-node replica set with multi-container failover, primary step-down, hedged reads to secondary replicas, or `w:1` vs. `w:majority` split-brain durability testing.
- **HotPath choice:** Run a genuine **3-node MongoDB 7.0 replica set (`mongo1`, `mongo2`, `mongo3`)** as the durable source of truth (using `mongo:7.0` rather than `mongo:8.0` due to `SERVER-121912` on Linux kernel `7.0.11` inside OrbStack) paired with an **in-process `hnswlib` cosine index** (`dim=128, M=16, ef_construction=128`) warmed from MongoDB on startup and kept synchronized via **Change Streams → Kafka → Idempotent Consumer → Redis Pub/Sub**. MongoDB remains the authoritative store for metadata filters, recency scoring, working-memory TTL expiration, and agent facts.

---

## Quickstart (One-Command Stack + Benchmarks)

Prerequisites: Docker / Docker Compose (`OrbStack` or Docker Desktop), Python 3.12 (`make` uses `.venv/bin/python`).

```bash
# 1. Start the full stack (3-node Mongo RS, Redis, Kafka KRaft, Toxiproxy, API, CDC, Prometheus, Grafana)
make up

# 2. Seed 20,000 vectorized memories + 250 agent facts and warm HNSW
make seed

# 3. Run unit + live integration correctness tests (w:majority, idempotent CDC, resume token recovery)
make test

# 4. Run individual labs & benchmarks (or run everything end-to-end with `make all`)
make recall       # HNSW vs exact brute-force Recall@k
make durability   # w:1 vs w:majority under step-down and network partition
make index-lab    # 1,000,000 docs explain('executionStats'), ESR, TTL, $indexStats, schema comparison
make bench        # Open-loop 100 RPS variant comparison (baseline -> all resilience on)
make chaos        # Chaos drills during live load (resilience OFF vs ON)
make charts       # Generate PNG plots into results/charts/
```

Endpoints when running:
- **HotPath API:** `http://localhost:8000` (`/docs`, `/health`, `/metrics`)
- **CDC Worker:** `http://localhost:8001` (`/health`, `/metrics`)
- **Prometheus:** `http://localhost:9090`
- **Grafana:** `http://localhost:3000` (credentials `admin` / `hotpath`, pre-provisioned `HotPath AI Memory Layer` dashboard)
- **Toxiproxy API:** `http://localhost:8474`

---

## Measured Results Summary

### 1. Open-Loop Variant Comparison (`100 RPS`, 15s runs, median of 3 runs)
Dataset: 20,000 vectorized memories, 250 facts, 50 agents, with realistic multi-AZ primary jitter (`latency=6ms, jitter=18ms` via Toxiproxy).

| Variant | p50 (ms) | p95 (ms) | p99 (ms) | Throughput (RPS) | Errors (%) | Cache Hit (%) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `1_baseline` | 507.65 | 3287.04 | 4411.39 | 95.73 | 0.00 | 0.00 |
| `2_plus_redis_cache` | 3.25 | 31.15 | 59.07 | 99.97 | 0.00 | 69.95 |
| `3_plus_coalescing` | 3.83 | 32.72 | 58.34 | 100.01 | 0.00 | 69.95 |
| `4_plus_hedged_reads` | 3.75 | 37.06 | 82.94 | 99.95 | 0.00 | 69.88 |
| `5_all_on_circuit_breaker` | 3.67 | 32.80 | 62.82 | 97.98 | 0.00 | 69.23 |

![Variant Latency and Throughput](results/charts/variant_latency_throughput.png)

### 2. Chaos Drills Under Load (`80 RPS`, Resilience OFF vs. ON, median of 3 runs)

| Drill | Mode | p99 During Fault (ms) | Peak 1s Error Spike (%) | Overall Error (%) | Recovery Time (s) | Stale Fallbacks / Hedged Wins |
| --- | --- | ---: | ---: | ---: | ---: | --- |
| Kill Primary (`mongo1`) | OFF | 1670.14 | 100.00 | 40.62 | 10.98 | 0 / 0 |
| Kill Primary (`mongo1`) | ON | 4382.72 | 30.77 | 7.88 | 13.11 | 358 / 19 |
| Partition Node (`mongo1` from `rs_net`) | OFF | 231.94 | 0.00 | 0.00 | 0.00 | 0 / 0 |
| Partition Node (`mongo1` from `rs_net`) | ON | 57.15 | 0.00 | 0.00 | 0.00 | 0 / 0 |
| Slow Node (`mongo1` +220ms ± 30ms) | OFF | 1542.14 | 100.00 | 12.12 | 3.11 | 0 / 0 |
| Slow Node (`mongo1` +220ms ± 30ms) | ON | 128.96 | 0.00 | 0.00 | 0.00 | 0 / 168 |
| Kill & Restart Kafka CDC Worker | OFF | 282.62 | 0.00 | 0.00 | 1.06 | 0 / 0 |
| Kill & Restart Kafka CDC Worker | ON | 35.07 | 0.00 | 0.00 | 1.27 | 0 / 1 |

![Chaos Drills](results/charts/chaos_drills.png)

### 3. Durability Lab (`w:1` vs. `w:majority`, median of 3 runs)

| Scenario | Attempted | Acknowledged | Acknowledged-but-Lost | Unavailability (s) | Recovery Time (s) | Write p50 / p95 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Primary Step-Down (`w:1`) | 356 | 267 | 0 | 3.367 | 3.418 | 1.24 / 5.12 |
| Primary Step-Down (`w:majority`) | 302 | 217 | 0 | 3.118 | 3.191 | 6.80 / 11.87 |
| Network Partition (`w:1`) | 186 | 131 | **116** | 1.387 | 6.950 | 1.13 / 3.06 |
| Network Partition (`w:majority`) | 58 | 15 | **0** | 3.312 | 7.061 | 477.03* / 483.86* |

\*In `partition_w_majority`, runs 1 and 3 absorbed post-rollback secondary oplog catch-up during the pre-partition baseline (`480.4 ms` and `477.03 ms`, vs. `6.73 ms` in run 2), while `w:majority` blocked and rejected partitioned writes rather than returning false acknowledgments.

![Durability Lab](results/charts/durability_lab.png)

### 4. Index & Schema Lab (1,000,000 Documents, median of 3 runs)

- **Bulk load:** `1,000,000` documents inserted in `65.04 s`.
- **Unused index cleanup (`$indexStats`):** Detected `idx_unused_legacy_source` (`ops: 0`) and dropped it.
- **TTL expiration verification:** Inserted `50` expired + `10` active working-memory docs; background TTL monitor removed all `50` expired docs in `52.82 s`, leaving `10`.
- **Schema choice (20,000 sessions / 300,000 events):** Embedded reads `0.349 ms` p50 / `1.028 ms` p95 vs. Referenced reads `0.745 ms` p50 / `2.288 ms` p95; Embedded `$push + $slice` writes `6.157 ms` p50 / `35.54 ms` p95 vs. Referenced `insert_one` writes `5.992 ms` p50 / `31.429 ms` p95.

| Query Pattern | Before Stage | Before Docs / Keys | Before Time (ms) | After Stage | After Docs / Keys | After Time (ms) |
| --- | --- | ---: | ---: | --- | ---: | ---: |
| Q1: ESR (`agent_id` + `created_at` desc + `importance >= 0.7`) | `SORT -> COLLSCAN` | 1,000,000 / 0 | 960 | `LIMIT -> FETCH -> IXSCAN` | 20 / 22 | 0 |
| Q2: `agent_id` + `metadata.topic` + `created_at` desc | `SORT -> COLLSCAN` | 1,000,000 / 0 | 764 | `LIMIT -> FETCH -> IXSCAN` | 20 / 20 | 2 |
| Q3: `agent_id` + `session_id` + `created_at` desc | `SORT -> COLLSCAN` | 1,000,000 / 0 | 700 | `LIMIT -> FETCH -> IXSCAN` | 20 / 20 | 0 |
| Q4: Multikey `tags` + `importance >= 0.85` desc | `SORT -> COLLSCAN` | 1,000,000 / 0 | 963 | `LIMIT -> FETCH -> IXSCAN` | 20 / 20 | 0 |
| Q5: Working memory TTL (`expires_at > now`) | `LIMIT -> COLLSCAN` | 20 / 0 | 0 | `LIMIT -> FETCH -> IXSCAN` | 20 / 20 | 0 |

![Index Lab](results/charts/index_lab_before_after.png)

### 5. Retrieval Quality (`Recall@k` on 20,000 Vectors, 200 Queries, median of 3 runs)

| HNSW Config | Build Time (ms) | Recall@5 | Recall@10 | Recall@20 | HNSW Avg (ms) | Exact Brute-Force Avg (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `ef_search = 64` | 1928.67 | 0.7290 | 0.7280 | 0.7235 | 0.7054 | 27.9231 |
| `ef_search = 128` | 2316.58 | 0.8290 | 0.8350 | 0.8307 | 1.8242 | 44.5570 |

---

## Design Decisions

1. **O(1) Cache Invalidation + Stale Fallback:** Fresh Redis keys include a per-agent version counter (`hotpath:q:{agent_id}:v{ver}:{sig}`). CDC invalidates an agent's cached queries with a single `INCR` instead of `KEYS`/`SCAN`, while stale fallback keys omit the version (`hotpath:stale:{agent_id}:{sig}`) and carry a longer TTL (`600s`) so degraded reads continue serving recent stale data when `mongo_read` opens.
2. **Non-Blocking Hedged Read Cancellation:** Winning hedged reads immediately return the fastest replica's answer and cancel the slower task asynchronously without `await asyncio.gather(*pending)` in `finally`, preventing slow Motor/socket cleanup from stalling the winning caller.
3. **Resumable, Idempotent CDC:** MongoDB Change Stream resume tokens are persisted in `hotpath._cdc_state` after each `acks="all"` Kafka publish. The Kafka consumer uses `enable_auto_commit=False` and Redis `SET ... NX EX 86400` deduplication so crash-replays never double-apply state.
