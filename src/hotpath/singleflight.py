"""Async single-flight request coalescing for identical in-flight queries."""

import asyncio
from typing import Awaitable, Callable, TypeVar

from hotpath.metrics import COALESCED_REQUESTS

T = TypeVar("T")


class SingleFlight:
    """Deduplicates concurrent in-flight async calls sharing the same key."""

    def __init__(self) -> None:
        self._inflight: dict[str, asyncio.Future] = {}
        self._lock = asyncio.Lock()

    async def do(self, key: str, fn: Callable[[], Awaitable[T]]) -> tuple[T, bool]:
        """Run `fn` once per key while concurrent callers await the same shared result.

        Returns `(result, was_coalesced)`.
        """
        async with self._lock:
            existing = self._inflight.get(key)
            if existing is not None:
                COALESCED_REQUESTS.labels(role="follower").inc()
                is_leader = False
                fut = existing
            else:
                COALESCED_REQUESTS.labels(role="leader").inc()
                is_leader = True
                fut = asyncio.get_running_loop().create_future()
                self._inflight[key] = fut

        if not is_leader:
            return await asyncio.shield(fut), True

        try:
            result = await fn()
            if not fut.done():
                fut.set_result(result)
            return result, False
        except BaseException as exc:
            if not fut.done():
                fut.set_exception(exc)
            raise
        finally:
            async with self._lock:
                if self._inflight.get(key) is fut:
                    self._inflight.pop(key, None)
