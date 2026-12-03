"""Unit tests for SingleFlight, CircuitBreaker, HedgedReads, and HNSWMemoryIndex."""

import asyncio
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from hotpath.embeddings import embed_text
from hotpath.hedged import RollingP95Tracker, execute_hedged_read
from hotpath.hnsw_index import HNSWMemoryIndex
from hotpath.resilience import BreakerState, CircuitBreaker, CircuitOpenError, call_with_resilience
from hotpath.singleflight import SingleFlight


@pytest.mark.asyncio
async def test_singleflight_coalesces_concurrent_calls() -> None:
    sf = SingleFlight()
    calls = 0

    async def expensive() -> str:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.05)
        return "shared-result"

    results = await asyncio.gather(*(sf.do("key-1", expensive) for _ in range(10)))
    assert calls == 1
    assert sum(1 for _, coalesced in results if not coalesced) == 1
    assert sum(1 for _, coalesced in results if coalesced) == 9
    assert all(val == "shared-result" for val, _ in results)


@pytest.mark.asyncio
async def test_circuit_breaker_opens_and_recovers() -> None:
    cb = CircuitBreaker("test_dep", failure_threshold=2, recovery_timeout_s=0.1, half_open_max_calls=1)

    async def fail() -> None:
        raise RuntimeError("boom")

    for _ in range(2):
        with pytest.raises(RuntimeError):
            await call_with_resilience(fail, breaker=cb, timeout_s=0.5, max_attempts=1)

    assert cb.state == BreakerState.OPEN
    with pytest.raises(CircuitOpenError):
        await call_with_resilience(fail, breaker=cb, timeout_s=0.5, max_attempts=1)

    await asyncio.sleep(0.12)

    async def succeed() -> str:
        return "ok"

    res = await call_with_resilience(succeed, breaker=cb, timeout_s=0.5, max_attempts=1)
    assert res == "ok"
    assert cb.state == BreakerState.CLOSED


@pytest.mark.asyncio
async def test_hedged_read_takes_faster_secondary() -> None:
    tracker = RollingP95Tracker(min_delay_ms=10.0, max_delay_ms=50.0, default_delay_ms=15.0)

    async def slow_primary() -> str:
        await asyncio.sleep(0.15)
        return "primary"

    async def fast_secondary() -> str:
        await asyncio.sleep(0.005)
        return "secondary"

    res, hedge_won = await execute_hedged_read(slow_primary, fast_secondary, tracker=tracker, enabled=True)
    assert res == "secondary"
    assert hedge_won is True


def test_hnsw_index_upsert_delete_and_recall() -> None:
    idx = HNSWMemoryIndex(dim=128, max_elements=500, ef_search=64)
    items = [(f"doc-{i}", embed_text(f"mongodb latency policy item {i}", topic="mongodb")) for i in range(100)]
    idx.bulk_load(items)
    assert idx.size == 100

    q = embed_text("mongodb latency policy item 42", topic="mongodb")
    approx_ids = {d for d, _ in idx.search(q, k=5)}
    exact_ids = {d for d, _ in idx.exact_search(q, k=5)}
    assert len(approx_ids & exact_ids) >= 4

    idx.delete("doc-42")
    assert idx.size == 99
    assert all(d != "doc-42" for d, _ in idx.search(q, k=10))
