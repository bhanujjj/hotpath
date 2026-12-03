"""FastAPI service exposing HotPath memory endpoints, Prometheus metrics, and admin controls."""

from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI, HTTPException, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field

from hotpath.config import FeatureFlags, Settings
from hotpath.resilience import CircuitOpenError
from hotpath.service import MemoryService

settings = Settings()
service = MemoryService(settings)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    await service.startup()
    try:
        yield
    finally:
        await service.shutdown()


app = FastAPI(title="HotPath AI Memory Layer", version="0.1.0", lifespan=lifespan)


class WriteMemoryRequest(BaseModel):
    agent_id: str
    session_id: str = "default"
    text: str
    metadata: dict[str, Any] = Field(default_factory=dict)
    importance: float = 0.5
    ttl_seconds: int | None = None
    write_concern: str | int = "majority"


class WriteFactRequest(BaseModel):
    agent_id: str
    key: str
    value: Any
    confidence: float = 1.0


class RetrieveRequest(BaseModel):
    agent_id: str
    query: str
    k: int = 10
    topic: str | None = None
    session_id: str | None = None
    min_importance: float | None = None
    recency_weight: float = 0.25


@app.get("/health")
async def health() -> dict[str, Any]:
    redis_ok = await service.cache.ping()
    return {
        "status": "ok",
        "hnsw_size": service.hnsw.size,
        "primary_node": service.mongo.primary_node,
        "secondary_nodes": service.mongo.secondary_nodes,
        "redis_ok": redis_ok,
        "flags": service.flags.model_dump(),
        "breakers": {
            "mongo_read": service.mongo_read_breaker.state.name,
            "mongo_write": service.mongo_write_breaker.state.name,
            "redis": service.redis_breaker.state.name,
        },
    }


@app.get("/metrics")
async def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/memories")
async def write_memory(req: WriteMemoryRequest) -> dict[str, Any]:
    try:
        return await service.write_memory(
            agent_id=req.agent_id,
            session_id=req.session_id,
            text=req.text,
            metadata=req.metadata,
            importance=req.importance,
            ttl_seconds=req.ttl_seconds,
            write_concern=req.write_concern,
        )
    except CircuitOpenError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Write failed: {exc}") from exc


@app.post("/facts")
async def write_fact(req: WriteFactRequest) -> dict[str, Any]:
    try:
        return await service.write_fact(
            agent_id=req.agent_id,
            key=req.key,
            value=req.value,
            confidence=req.confidence,
        )
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Fact write failed: {exc}") from exc


@app.post("/memories/retrieve")
async def retrieve_memories(req: RetrieveRequest) -> dict[str, Any]:
    try:
        return await service.retrieve_memories(
            agent_id=req.agent_id,
            query=req.query,
            k=req.k,
            topic=req.topic,
            session_id=req.session_id,
            min_importance=req.min_importance,
            recency_weight=req.recency_weight,
        )
    except CircuitOpenError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=503, detail=f"Retrieve failed: {exc}") from exc


@app.post("/admin/flags")
async def set_flags(flags: FeatureFlags) -> dict[str, Any]:
    service.flags = flags
    await service.mongo_read_breaker.reset()
    await service.mongo_write_breaker.reset()
    await service.redis_breaker.reset()
    return {"flags": service.flags.model_dump()}


@app.post("/admin/flush-cache")
async def flush_cache() -> dict[str, Any]:
    try:
        await service.cache.redis.flushdb()
        service.cache._local_stale.clear()
        return {"flushed": True}
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.post("/admin/reload-hnsw")
async def reload_hnsw() -> dict[str, Any]:
    loaded = await service.warm_hnsw_from_mongo()
    return {"hnsw_size": service.hnsw.size, "loaded": loaded}
