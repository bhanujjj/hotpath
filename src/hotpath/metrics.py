"""Prometheus instrumentation for HotPath API and CDC pipeline."""

from prometheus_client import Counter, Gauge, Histogram

LATENCY_BUCKETS = (
    0.0005,
    0.001,
    0.002,
    0.004,
    0.008,
    0.015,
    0.030,
    0.060,
    0.120,
    0.250,
    0.500,
    1.0,
    2.5,
    5.0,
)

REQUEST_LATENCY = Histogram(
    "hotpath_request_latency_seconds",
    "Request latency in seconds by operation and status",
    labelnames=("operation", "status"),
    buckets=LATENCY_BUCKETS,
)

CACHE_REQUESTS = Counter(
    "hotpath_cache_requests_total",
    "Redis cache lookup results",
    labelnames=("result",),  # hit | miss | stale_hit | error
)

COALESCED_REQUESTS = Counter(
    "hotpath_coalesced_requests_total",
    "Single-flight coalescing roles",
    labelnames=("role",),  # leader | follower
)

HEDGED_READS = Counter(
    "hotpath_hedged_reads_total",
    "Hedged read outcomes",
    labelnames=("outcome",),  # triggered | hedge_won | primary_won | both_failed
)

CIRCUIT_BREAKER_STATE = Gauge(
    "hotpath_circuit_breaker_state",
    "Circuit breaker state (0=CLOSED, 1=HALF_OPEN, 2=OPEN)",
    labelnames=("dependency",),
)

ERRORS_TOTAL = Counter(
    "hotpath_errors_total",
    "Errors by operation and error_type",
    labelnames=("operation", "error_type"),
)

MONGO_REPLICATION_LAG = Gauge(
    "hotpath_mongo_replication_lag_seconds",
    "Replica set secondary replication lag relative to primary",
    labelnames=("member",),
)

CDC_EVENTS_PROCESSED = Counter(
    "hotpath_cdc_events_processed_total",
    "Kafka CDC events processed by idempotency status",
    labelnames=("status",),  # applied | duplicate_skipped | error
)

CDC_LAG_SECONDS = Gauge(
    "hotpath_cdc_lag_seconds",
    "Estimated end-to-end CDC lag from MongoDB oplog clusterTime",
)
