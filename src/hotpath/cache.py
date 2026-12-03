"""Redis hot query cache, O(1) per-agent versioning, recent memory list, and stale fallback."""

import asyncio
from collections import OrderedDict
import hashlib
import json
from typing import Any

import redis.asyncio as aioredis

from hotpath.metrics import CACHE_REQUESTS
from hotpath.resilience import CircuitBreaker, call_with_resilience


class HotPathCache:
    """Two-tier cache (Redis fresh + Redis stale + bounded in-memory emergency stale map)."""

    def __init__(
        self,
        redis_url: str,
        fresh_ttl_s: int = 30,
        stale_ttl_s: int = 600,
        recent_limit: int = 50,
        redis_timeout_s: float = 0.08,
        breaker: CircuitBreaker | None = None,
    ) -> None:
        self.redis = aioredis.from_url(redis_url, decode_responses=True)
        self.fresh_ttl_s = fresh_ttl_s
        self.stale_ttl_s = stale_ttl_s
        self.recent_limit = recent_limit
        self.redis_timeout_s = redis_timeout_s
        self.breaker = breaker
        # Small emergency LRU in case both Mongo and Redis fail simultaneously
        self._local_stale: OrderedDict[str, Any] = OrderedDict()
        self._local_max = 2048

    @staticmethod
    def query_signature(payload: dict[str, Any]) -> str:
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        return hashlib.blake2b(raw.encode("utf-8"), digest_size=16).hexdigest()

    async def _get_agent_version(self, agent_id: str, breaker_enabled: bool) -> str:
        key = f"hotpath:agent_ver:{agent_id}"
        val = await call_with_resilience(
            lambda: self.redis.get(key),
            breaker=self.breaker,
            timeout_s=self.redis_timeout_s,
            max_attempts=1,
            enabled=breaker_enabled,
        )
        return val or "0"

    async def get_fresh(
        self, agent_id: str, sig: str, *, breaker_enabled: bool = True
    ) -> dict[str, Any] | None:
        try:
            ver = await self._get_agent_version(agent_id, breaker_enabled)
            key = f"hotpath:q:{agent_id}:v{ver}:{sig}"
            raw = await call_with_resilience(
                lambda: self.redis.get(key),
                breaker=self.breaker,
                timeout_s=self.redis_timeout_s,
                max_attempts=1,
                enabled=breaker_enabled,
            )
            if raw is not None:
                CACHE_REQUESTS.labels(result="hit").inc()
                return json.loads(raw)
            CACHE_REQUESTS.labels(result="miss").inc()
            return None
        except Exception:
            CACHE_REQUESTS.labels(result="error").inc()
            return None

    async def set_result(
        self, agent_id: str, sig: str, payload: dict[str, Any], *, breaker_enabled: bool = True
    ) -> None:
        encoded = json.dumps(payload)
        stale_key = f"hotpath:stale:{agent_id}:{sig}"
        self._put_local_stale(stale_key, payload)
        try:
            ver = await self._get_agent_version(agent_id, breaker_enabled)
            fresh_key = f"hotpath:q:{agent_id}:v{ver}:{sig}"

            async def _write() -> None:
                pipe = self.redis.pipeline(transaction=False)
                pipe.setex(fresh_key, self.fresh_ttl_s, encoded)
                pipe.setex(stale_key, self.stale_ttl_s, encoded)
                await pipe.execute()

            await call_with_resilience(
                _write,
                breaker=self.breaker,
                timeout_s=self.redis_timeout_s,
                max_attempts=1,
                enabled=breaker_enabled,
            )
        except Exception:
            pass

    async def get_stale(
        self, agent_id: str, sig: str, *, breaker_enabled: bool = True
    ) -> dict[str, Any] | None:
        stale_key = f"hotpath:stale:{agent_id}:{sig}"
        try:
            raw = await call_with_resilience(
                lambda: self.redis.get(stale_key),
                breaker=self.breaker,
                timeout_s=self.redis_timeout_s,
                max_attempts=1,
                enabled=breaker_enabled,
            )
            if raw is not None:
                CACHE_REQUESTS.labels(result="stale_hit").inc()
                return json.loads(raw)
        except Exception:
            pass

        local_hit = self._local_stale.get(stale_key)
        if local_hit is not None:
            CACHE_REQUESTS.labels(result="stale_hit").inc()
            return local_hit
        return None

    async def bump_agent_version(self, agent_id: str) -> None:
        """O(1) logical invalidation of all fresh cached queries for `agent_id`."""
        try:
            await self.redis.incr(f"hotpath:agent_ver:{agent_id}")
        except Exception:
            pass

    async def push_recent_memory(self, agent_id: str, summary: dict[str, Any]) -> None:
        key = f"hotpath:recent:{agent_id}"
        try:
            pipe = self.redis.pipeline(transaction=False)
            pipe.lpush(key, json.dumps(summary))
            pipe.ltrim(key, 0, self.recent_limit - 1)
            pipe.expire(key, self.stale_ttl_s)
            await pipe.execute()
        except Exception:
            pass

    async def get_recent_memories(self, agent_id: str, limit: int = 10) -> list[dict[str, Any]]:
        try:
            items = await self.redis.lrange(f"hotpath:recent:{agent_id}", 0, limit - 1)
            return [json.loads(x) for x in items]
        except Exception:
            return []

    def _put_local_stale(self, key: str, value: dict[str, Any]) -> None:
        self._local_stale[key] = value
        self._local_stale.move_to_end(key)
        while len(self._local_stale) > self._local_max:
            self._local_stale.popitem(last=False)

    async def ping(self) -> bool:
        try:
            return bool(await asyncio.wait_for(self.redis.ping(), timeout=0.5))
        except Exception:
            return False

    async def close(self) -> None:
        await self.redis.aclose()
