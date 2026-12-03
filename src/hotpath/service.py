"""Core HotPath memory service combining HNSW, MongoDB, Redis, SingleFlight, Hedged Reads, and Circuit Breakers."""

import asyncio
from datetime import datetime, timedelta, timezone
import math
import time
from typing import Any
import uuid

from bson import ObjectId

from hotpath.cache import HotPathCache
from hotpath.config import FeatureFlags, Settings
from hotpath.db import MongoManager
from hotpath.embeddings import embed_text
from hotpath.hedged import RollingP95Tracker, execute_hedged_read
from hotpath.hnsw_index import HNSWMemoryIndex
from hotpath.metrics import ERRORS_TOTAL, REQUEST_LATENCY
from hotpath.resilience import CircuitBreaker, CircuitOpenError, call_with_resilience
from hotpath.singleflight import SingleFlight


class MemoryService:
    """Orchestrates low-latency, fault-tolerant memory writes and retrieval."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.flags = FeatureFlags()

        self.mongo = MongoManager(settings)
        self.mongo_read_breaker = CircuitBreaker(
            "mongo_read",
            failure_threshold=settings.breaker_failure_threshold,
            recovery_timeout_s=settings.breaker_recovery_timeout_s,
        )
        self.mongo_write_breaker = CircuitBreaker(
            "mongo_write",
            failure_threshold=settings.breaker_failure_threshold,
            recovery_timeout_s=settings.breaker_recovery_timeout_s,
        )
        self.redis_breaker = CircuitBreaker(
            "redis",
            failure_threshold=settings.breaker_failure_threshold,
            recovery_timeout_s=settings.breaker_recovery_timeout_s,
        )

        self.cache = HotPathCache(
            settings.redis_url,
            fresh_ttl_s=settings.cache_fresh_ttl_s,
            stale_ttl_s=settings.cache_stale_ttl_s,
            recent_limit=settings.recent_list_limit,
            redis_timeout_s=settings.redis_timeout_s,
            breaker=self.redis_breaker,
        )
        self.singleflight = SingleFlight()
        self.p95_tracker = RollingP95Tracker(
            min_delay_ms=settings.hedge_min_delay_ms,
            max_delay_ms=settings.hedge_max_delay_ms,
            default_delay_ms=settings.hedge_default_delay_ms,
        )
        self.hnsw = HNSWMemoryIndex(
            dim=settings.embedding_dim,
            max_elements=settings.hnsw_max_elements,
            ef_construction=settings.hnsw_ef_construction,
            M=settings.hnsw_m,
            ef_search=settings.hnsw_ef_search,
        )
        self._pubsub_task: asyncio.Task | None = None

    async def startup(self) -> None:
        await self.mongo.ensure_indexes()
        await self.mongo.start_monitor()
        await self.warm_hnsw_from_mongo()
        self._pubsub_task = asyncio.create_task(self._hnsw_pubsub_loop())

    async def shutdown(self) -> None:
        if self._pubsub_task is not None:
            self._pubsub_task.cancel()
            try:
                await self._pubsub_task
            except asyncio.CancelledError:
                pass
        await self.cache.close()
        await self.mongo.close()

    async def warm_hnsw_from_mongo(self) -> int:
        """Load vectorized memories from MongoDB into the in-process HNSW index."""
        cursor = self.mongo.db["memories"].find(
            {"embedding": {"$ne": None}},
            {"_id": 1, "embedding": 1},
        )
        batch: list[tuple[str, list[float]]] = []
        total = 0
        async for doc in cursor:
            emb = doc.get("embedding")
            if isinstance(emb, list) and len(emb) == self.settings.embedding_dim:
                batch.append((str(doc["_id"]), emb))
                if len(batch) >= 2000:
                    total += self.hnsw.bulk_load(batch)
                    batch.clear()
        if batch:
            total += self.hnsw.bulk_load(batch)
        return total

    async def _hnsw_pubsub_loop(self) -> None:
        """Listen for CDC updates pushed via Redis Pub/Sub to keep HNSW synchronized."""
        import json

        while True:
            try:
                pubsub = self.cache.redis.pubsub()
                await pubsub.subscribe(self.settings.hnsw_sync_redis_channel)
                async for msg in pubsub.listen():
                    if msg.get("type") != "message":
                        continue
                    data = json.loads(msg["data"])
                    op = data.get("op")
                    doc_id = data.get("doc_id")
                    if not doc_id:
                        continue
                    if op in ("insert", "update", "replace") and data.get("embedding"):
                        self.hnsw.upsert(doc_id, data["embedding"])
                    elif op == "delete":
                        self.hnsw.delete(doc_id)
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(1.0)

    async def write_memory(
        self,
        *,
        agent_id: str,
        session_id: str,
        text: str,
        metadata: dict[str, Any] | None = None,
        importance: float = 0.5,
        ttl_seconds: int | None = None,
        write_concern: str | int = "majority",
        doc_id: str | None = None,
    ) -> dict[str, Any]:
        t0 = time.perf_counter()
        now = datetime.now(timezone.utc)
        mem_id = doc_id or str(uuid.uuid4())
        topic = (metadata or {}).get("topic")
        embedding = embed_text(text, topic=topic, dim=self.settings.embedding_dim)

        doc: dict[str, Any] = {
            "_id": mem_id,
            "agent_id": agent_id,
            "session_id": session_id,
            "text": text,
            "embedding": embedding,
            "metadata": metadata or {},
            "importance": importance,
            "created_at": now,
            "updated_at": now,
        }
        if ttl_seconds is not None and ttl_seconds > 0:
            doc["expires_at"] = now + timedelta(seconds=ttl_seconds)

        coll = self.mongo.get_write_collection("memories", w=write_concern)
        try:
            await call_with_resilience(
                lambda: coll.insert_one(doc),
                breaker=self.mongo_write_breaker,
                timeout_s=self.settings.mongo_write_timeout_s,
                max_attempts=self.settings.retry_max_attempts if self.flags.circuit_breaker_enabled else 1,
                base_delay_s=self.settings.retry_base_delay_s,
                enabled=self.flags.circuit_breaker_enabled,
            )
            self.hnsw.upsert(mem_id, embedding)
            if self.flags.cache_enabled:
                await self.cache.bump_agent_version(agent_id)
                await self.cache.push_recent_memory(
                    agent_id,
                    {
                        "id": mem_id,
                        "agent_id": agent_id,
                        "session_id": session_id,
                        "text": text,
                        "metadata": metadata or {},
                        "created_at": now.isoformat(),
                    },
                )
            REQUEST_LATENCY.labels(operation="write", status="ok").observe(time.perf_counter() - t0)
            return {"id": mem_id, "agent_id": agent_id, "created_at": now.isoformat()}
        except Exception as exc:
            ERRORS_TOTAL.labels(operation="write", error_type=type(exc).__name__).inc()
            REQUEST_LATENCY.labels(operation="write", status="error").observe(time.perf_counter() - t0)
            raise

    async def write_fact(
        self,
        *,
        agent_id: str,
        key: str,
        value: Any,
        confidence: float = 1.0,
    ) -> dict[str, Any]:
        t0 = time.perf_counter()
        now = datetime.now(timezone.utc)
        coll = self.mongo.get_write_collection("facts", w="majority")
        try:
            await call_with_resilience(
                lambda: coll.update_one(
                    {"agent_id": agent_id, "key": key},
                    {
                        "$set": {
                            "value": value,
                            "confidence": confidence,
                            "updated_at": now,
                        },
                        "$setOnInsert": {"created_at": now},
                    },
                    upsert=True,
                ),
                breaker=self.mongo_write_breaker,
                timeout_s=self.settings.mongo_write_timeout_s,
                max_attempts=1,
                enabled=self.flags.circuit_breaker_enabled,
            )
            if self.flags.cache_enabled:
                await self.cache.bump_agent_version(agent_id)
            REQUEST_LATENCY.labels(operation="write_fact", status="ok").observe(time.perf_counter() - t0)
            return {"agent_id": agent_id, "key": key, "updated_at": now.isoformat()}
        except Exception as exc:
            ERRORS_TOTAL.labels(operation="write_fact", error_type=type(exc).__name__).inc()
            REQUEST_LATENCY.labels(operation="write_fact", status="error").observe(time.perf_counter() - t0)
            raise

    async def retrieve_memories(
        self,
        *,
        agent_id: str,
        query: str,
        k: int = 10,
        topic: str | None = None,
        session_id: str | None = None,
        min_importance: float | None = None,
        recency_weight: float = 0.25,
    ) -> dict[str, Any]:
        t0 = time.perf_counter()
        sig_payload = {
            "agent_id": agent_id,
            "query": query,
            "k": k,
            "topic": topic,
            "session_id": session_id,
            "min_importance": min_importance,
            "recency_weight": round(recency_weight, 3),
        }
        sig = self.cache.query_signature(sig_payload)

        # 1. Redis hot cache lookup
        if self.flags.cache_enabled:
            cached = await self.cache.get_fresh(
                agent_id, sig, breaker_enabled=self.flags.circuit_breaker_enabled
            )
            if cached is not None:
                cached["cache_hit"] = True
                cached["coalesced"] = False
                cached["hedged_won"] = False
                cached["stale_fallback"] = False
                REQUEST_LATENCY.labels(operation="retrieve", status="ok").observe(time.perf_counter() - t0)
                return cached

        async def _compute() -> dict[str, Any]:
            return await self._retrieve_from_mongo_and_hnsw(
                agent_id=agent_id,
                query=query,
                k=k,
                topic=topic,
                session_id=session_id,
                min_importance=min_importance,
                recency_weight=recency_weight,
                sig=sig,
            )

        # 2. Single-flight request coalescing + DB execution
        try:
            if self.flags.coalescing_enabled:
                result, was_coalesced = await self.singleflight.do(f"{agent_id}:{sig}", _compute)
            else:
                result = await _compute()
                was_coalesced = False

            out = dict(result)
            out["coalesced"] = was_coalesced
            REQUEST_LATENCY.labels(operation="retrieve", status="ok").observe(time.perf_counter() - t0)
            return out
        except Exception as exc:
            ERRORS_TOTAL.labels(operation="retrieve", error_type=type(exc).__name__).inc()
            REQUEST_LATENCY.labels(operation="retrieve", status="error").observe(time.perf_counter() - t0)
            raise

    async def _retrieve_from_mongo_and_hnsw(
        self,
        *,
        agent_id: str,
        query: str,
        k: int,
        topic: str | None,
        session_id: str | None,
        min_importance: float | None,
        recency_weight: float,
        sig: str,
    ) -> dict[str, Any]:
        q_emb = embed_text(query, topic=topic, dim=self.settings.embedding_dim)
        # Over-fetch vector candidates so metadata filters still yield k items
        candidates = self.hnsw.search(q_emb, k=max(k * 8, 60))
        sim_map: dict[str, float] = {}
        candidate_ids: list[Any] = []
        for doc_id, sim in candidates:
            sim_map[doc_id] = sim
            if ObjectId.is_valid(doc_id):
                candidate_ids.append(ObjectId(doc_id))
            else:
                candidate_ids.append(doc_id)

        mongo_filter: dict[str, Any] = {"agent_id": agent_id}
        if topic:
            mongo_filter["metadata.topic"] = topic
        if session_id:
            mongo_filter["session_id"] = session_id
        if min_importance is not None:
            mongo_filter["importance"] = {"$gte": min_importance}

        projection = {
            "_id": 1,
            "agent_id": 1,
            "session_id": 1,
            "text": 1,
            "metadata": 1,
            "importance": 1,
            "created_at": 1,
        }

        async def _query_node(node_name: str | None, secondary_ok: bool) -> tuple[list[dict], list[dict]]:
            if node_name:
                mem_coll = self.mongo.get_collection_for_node(
                    node_name, "memories", secondary_ok=secondary_ok
                )
                fact_coll = self.mongo.get_collection_for_node(
                    node_name, "facts", secondary_ok=secondary_ok
                )
            else:
                mem_coll = self.mongo.db["memories"]
                fact_coll = self.mongo.db["facts"]

            async def _fetch_cands() -> list[dict]:
                if not candidate_ids:
                    return []
                cand_filter = {**mongo_filter, "_id": {"$in": candidate_ids}}
                return await mem_coll.find(cand_filter, projection).limit(max(k * 4, 40)).to_list(
                    length=max(k * 4, 40)
                )

            async def _fetch_recent() -> list[dict]:
                return await mem_coll.find(mongo_filter, projection).sort("created_at", -1).limit(k).to_list(
                    length=k
                )

            async def _fetch_facts() -> list[dict]:
                return await fact_coll.find(
                    {"agent_id": agent_id},
                    {"_id": 0, "key": 1, "value": 1, "confidence": 1},
                ).limit(10).to_list(length=10)

            cand_docs, recent_docs, facts_docs = await asyncio.gather(
                _fetch_cands(), _fetch_recent(), _fetch_facts()
            )

            seen = {str(d["_id"]): d for d in cand_docs}
            for d in recent_docs:
                seen.setdefault(str(d["_id"]), d)
            return list(seen.values()), facts_docs

        primary_node, alt_node = self.mongo.pick_read_targets()
        timeout_s = (
            self.settings.mongo_read_timeout_s if self.flags.circuit_breaker_enabled else 1.5
        )
        max_attempts = self.settings.retry_max_attempts if self.flags.circuit_breaker_enabled else 1

        async def _db_call() -> tuple[tuple[list[dict], list[dict]], bool]:
            return await execute_hedged_read(
                lambda: _query_node(primary_node, secondary_ok=False),
                lambda: _query_node(alt_node, secondary_ok=True),
                tracker=self.p95_tracker,
                enabled=self.flags.hedged_reads_enabled,
            )

        try:
            (docs, facts), hedged_won = await call_with_resilience(
                _db_call,
                breaker=self.mongo_read_breaker,
                timeout_s=timeout_s,
                max_attempts=max_attempts,
                base_delay_s=self.settings.retry_base_delay_s,
                enabled=self.flags.circuit_breaker_enabled,
            )
        except Exception as exc:
            # Stale fallback ONLY when circuit breaker & stale fallback are enabled
            if self.flags.circuit_breaker_enabled and self.flags.stale_fallback_enabled:
                stale = await self.cache.get_stale(
                    agent_id, sig, breaker_enabled=self.flags.circuit_breaker_enabled
                )
                if stale is not None:
                    stale["cache_hit"] = False
                    stale["hedged_won"] = False
                    stale["stale_fallback"] = True
                    return stale
                recent = await self.cache.get_recent_memories(agent_id, limit=k)
                if recent:
                    return {
                        "agent_id": agent_id,
                        "memories": recent,
                        "facts": [],
                        "cache_hit": False,
                        "hedged_won": False,
                        "stale_fallback": True,
                    }
            if isinstance(exc, CircuitOpenError):
                raise
            raise

        now = datetime.now(timezone.utc)
        scored: list[dict[str, Any]] = []
        for doc in docs:
            doc_id = str(doc["_id"])
            sim = sim_map.get(doc_id, 0.25)
            created_at = doc.get("created_at") or now
            if created_at.tzinfo is None:
                created_at = created_at.replace(tzinfo=timezone.utc)
            age_hours = max(0.0, (now - created_at).total_seconds() / 3600.0)
            recency_score = math.exp(-age_hours / 24.0)
            imp = float(doc.get("importance", 0.5))
            score = (1.0 - recency_weight) * sim + recency_weight * (0.7 * recency_score + 0.3 * imp)
            scored.append(
                {
                    "id": doc_id,
                    "agent_id": doc["agent_id"],
                    "session_id": doc.get("session_id"),
                    "text": doc.get("text"),
                    "metadata": doc.get("metadata", {}),
                    "importance": imp,
                    "similarity": round(sim, 4),
                    "score": round(score, 4),
                    "created_at": created_at.isoformat(),
                }
            )
        scored.sort(key=lambda x: x["score"], reverse=True)
        top_memories = scored[:k]

        response = {
            "agent_id": agent_id,
            "memories": top_memories,
            "facts": facts,
            "cache_hit": False,
            "hedged_won": hedged_won,
            "stale_fallback": False,
        }
        if self.flags.cache_enabled:
            await self.cache.set_result(
                agent_id, sig, response, breaker_enabled=self.flags.circuit_breaker_enabled
            )
        return response
