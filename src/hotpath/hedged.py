"""Adaptive p95 latency tracker and hedged read executor across MongoDB replicas."""

import asyncio
from collections import deque
import time
from typing import Awaitable, Callable, TypeVar

import numpy as np

from hotpath.metrics import HEDGED_READS

T = TypeVar("T")


class RollingP95Tracker:
    """Tracks rolling read latency samples and computes clamped p95 hedge delay."""

    def __init__(
        self,
        window_size: int = 256,
        min_delay_ms: float = 8.0,
        max_delay_ms: float = 60.0,
        default_delay_ms: float = 12.0,
    ) -> None:
        self._samples: deque[float] = deque(maxlen=window_size)
        self.min_delay_ms = min_delay_ms
        self.max_delay_ms = max_delay_ms
        self.default_delay_ms = default_delay_ms

    def observe(self, latency_ms: float) -> None:
        self._samples.append(latency_ms)

    def hedge_delay_s(self) -> float:
        if len(self._samples) < 20:
            return self.default_delay_ms / 1000.0
        p95_ms = float(np.percentile(np.fromiter(self._samples, dtype=np.float64), 95))
        clamped = max(self.min_delay_ms, min(self.max_delay_ms, p95_ms))
        return clamped / 1000.0


async def execute_hedged_read(
    primary_fn: Callable[[], Awaitable[T]],
    secondary_fn: Callable[[], Awaitable[T]],
    *,
    tracker: RollingP95Tracker,
    enabled: bool = True,
) -> tuple[T, bool]:
    """Execute `primary_fn`; if slower than rolling p95 delay, race `secondary_fn`.

    Returns `(result, hedge_won)`.
    """
    t0 = time.perf_counter()
    if not enabled:
        res = await primary_fn()
        tracker.observe((time.perf_counter() - t0) * 1000.0)
        return res, False

    delay_s = tracker.hedge_delay_s()
    primary_task = asyncio.create_task(primary_fn())

    done, _ = await asyncio.wait({primary_task}, timeout=delay_s)
    if primary_task in done:
        try:
            res = primary_task.result()
            tracker.observe((time.perf_counter() - t0) * 1000.0)
            return res, False
        except Exception:
            # Primary failed fast: immediately fall back to secondary replica
            HEDGED_READS.labels(outcome="triggered").inc()
            try:
                res = await secondary_fn()
                HEDGED_READS.labels(outcome="hedge_won").inc()
                return res, True
            except Exception:
                HEDGED_READS.labels(outcome="both_failed").inc()
                raise

    # Primary exceeded p95 threshold — launch hedged read on another replica
    HEDGED_READS.labels(outcome="triggered").inc()
    secondary_task = asyncio.create_task(secondary_fn())
    pending = {primary_task, secondary_task}
    last_exc: Exception | None = None

    try:
        while pending:
            finished, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
            for task in finished:
                try:
                    res = task.result()
                    hedge_won = task is secondary_task
                    if hedge_won:
                        HEDGED_READS.labels(outcome="hedge_won").inc()
                    else:
                        HEDGED_READS.labels(outcome="primary_won").inc()
                    tracker.observe((time.perf_counter() - t0) * 1000.0)
                    return res, hedge_won
                except Exception as exc:
                    last_exc = exc
        HEDGED_READS.labels(outcome="both_failed").inc()
        assert last_exc is not None
        raise last_exc
    finally:
        for t in pending:
            t.cancel()
            t.add_done_callback(lambda fut: None if fut.cancelled() else fut.exception())
