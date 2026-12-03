"""Runtime configuration and feature flags for HotPath."""

from pydantic import BaseModel
from pydantic_settings import BaseSettings


class FeatureFlags(BaseModel):
    """Toggleable resilience and caching features for controlled variant benchmarking."""

    cache_enabled: bool = True
    coalescing_enabled: bool = True
    hedged_reads_enabled: bool = True
    circuit_breaker_enabled: bool = True
    stale_fallback_enabled: bool = True


class Settings(BaseSettings):
    mongo_uri: str = "mongodb://localhost:27017,localhost:27018,localhost:27019/?replicaSet=rs0"
    direct_node_uris: str = (
        "mongo1:27017=mongodb://localhost:27117/?directConnection=true,"
        "mongo2:27017=mongodb://localhost:27118/?directConnection=true,"
        "mongo3:27017=mongodb://localhost:27119/?directConnection=true"
    )
    mongo_db: str = "hotpath"
    redis_url: str = "redis://localhost:6379/0"
    kafka_bootstrap: str = "localhost:29092"
    kafka_topic: str = "hotpath.memory.events"
    kafka_group_id: str = "hotpath-cdc-consumer"
    hnsw_sync_redis_channel: str = "hotpath:hnsw:sync"

    embedding_dim: int = 128
    hnsw_max_elements: int = 100_000
    hnsw_ef_construction: int = 200
    hnsw_m: int = 32
    hnsw_ef_search: int = 128

    cache_fresh_ttl_s: int = 30
    cache_stale_ttl_s: int = 600
    recent_list_limit: int = 50

    mongo_read_timeout_s: float = 0.15
    mongo_write_timeout_s: float = 1.5
    redis_timeout_s: float = 0.08
    hedge_min_delay_ms: float = 6.0
    hedge_max_delay_ms: float = 40.0
    hedge_default_delay_ms: float = 10.0

    breaker_failure_threshold: int = 3
    breaker_recovery_timeout_s: float = 1.5
    retry_max_attempts: int = 2
    retry_base_delay_s: float = 0.005

    cdc_metrics_port: int = 8001

    model_config = {"env_prefix": "HOTPATH_"}


def parse_direct_node_uris(raw: str) -> dict[str, str]:
    """Parse 'host1:port=uri1,host2:port=uri2' into a mapping."""
    out: dict[str, str] = {}
    for pair in raw.split(","):
        pair = pair.strip()
        if not pair or "=" not in pair:
            continue
        node, uri = pair.split("=", 1)
        out[node.strip()] = uri.strip()
    return out
