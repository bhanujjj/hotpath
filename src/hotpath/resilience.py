"""Per-dependency Circuit Breaker, timeouts, and exponential backoff retries with jitter."""

import asyncio
import enum
import random
import time
from typing import Awaitable, Callable, TypeVar

from hotpath.metrics import CIRCUIT_BREAKER_STATE

T = TypeVar("T")


class BreakerState(enum.IntEnum):
    CLOSED = 0
    HALF_OPEN = 1
    OPEN = 2


class CircuitOpenError(RuntimeError):
    """Raised immediately when a dependency's circuit breaker is OPEN."""


class CircuitBreaker:
    """Thread/async-safe per-dependency circuit breaker."""

    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        recovery_timeout_s: float = 5.0,
        half_open_max_calls: int = 2,
    ) -> None:
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout_s = recovery_timeout_s
        self.half_open_max_calls = half_open_max_calls

        self._state = BreakerState.CLOSED
        self._failure_count = 0
        self._opened_at = 0.0
        self._half_open_in_flight = 0
        self._half_open_successes = 0
        self._lock = asyncio.Lock()
        CIRCUIT_BREAKER_STATE.labels(dependency=self.name).set(int(self._state))

    @property
    def state(self) -> BreakerState:
        return self._state

    async def before_call(self) -> None:
        async with self._lock:
            now = time.monotonic()
            if self._state == BreakerState.OPEN:
                if now - self._opened_at >= self.recovery_timeout_s:
                    self._transition(BreakerState.HALF_OPEN)
                    self._half_open_in_flight = 0
                    self._half_open_successes = 0
                else:
                    raise CircuitOpenError(f"Circuit breaker '{self.name}' is OPEN")

            if self._state == BreakerState.HALF_OPEN:
                if self._half_open_in_flight >= self.half_open_max_calls:
                    raise CircuitOpenError(f"Circuit breaker '{self.name}' HALF_OPEN saturated")
                self._half_open_in_flight += 1

    async def record_success(self) -> None:
        async with self._lock:
            if self._state == BreakerState.HALF_OPEN:
                self._half_open_in_flight = max(0, self._half_open_in_flight - 1)
                self._half_open_successes += 1
                if self._half_open_successes >= self.half_open_max_calls:
                    self._failure_count = 0
                    self._transition(BreakerState.CLOSED)
            else:
                self._failure_count = 0

    async def record_failure(self) -> None:
        async with self._lock:
            if self._state == BreakerState.HALF_OPEN:
                self._half_open_in_flight = max(0, self._half_open_in_flight - 1)
                self._opened_at = time.monotonic()
                self._transition(BreakerState.OPEN)
                return

            self._failure_count += 1
            if self._failure_count >= self.failure_threshold:
                self._opened_at = time.monotonic()
                self._transition(BreakerState.OPEN)

    async def reset(self) -> None:
        async with self._lock:
            self._failure_count = 0
            self._half_open_in_flight = 0
            self._half_open_successes = 0
            self._transition(BreakerState.CLOSED)

    def _transition(self, new_state: BreakerState) -> None:
        if self._state != new_state:
            self._state = new_state
            CIRCUIT_BREAKER_STATE.labels(dependency=self.name).set(int(new_state))


async def call_with_resilience(
    fn: Callable[[], Awaitable[T]],
    *,
    breaker: CircuitBreaker | None,
    timeout_s: float,
    max_attempts: int = 2,
    base_delay_s: float = 0.015,
    enabled: bool = True,
) -> T:
    """Execute an async call with optional circuit breaker, timeout, and jittered retries."""
    if not enabled or breaker is None:
        return await asyncio.wait_for(fn(), timeout=timeout_s)

    await breaker.before_call()
    last_exc: Exception | None = None
    for attempt in range(max_attempts):
        try:
            result = await asyncio.wait_for(fn(), timeout=timeout_s)
            await breaker.record_success()
            return result
        except Exception as exc:
            last_exc = exc
            if attempt < max_attempts - 1:
                # Full jitter exponential backoff
                cap = base_delay_s * (2**attempt)
                await asyncio.sleep(random.uniform(0.0, cap))
    await breaker.record_failure()
    assert last_exc is not None
    raise last_exc
