"""Idempotent Kafka consumer updating Redis cache invalidation and HNSW sync channel."""

import asyncio
from datetime import datetime, timezone
import json
import logging
from typing import Any

from aiokafka import AIOKafkaConsumer
import redis.asyncio as aioredis

from hotpath.metrics import CDC_EVENTS_PROCESSED, CDC_LAG_SECONDS

logger = logging.getLogger("hotpath.cdc.consumer")


class IdempotentKafkaConsumer:
    """Consumes CDC events from Kafka, deduplicates by event_id, and syncs Redis + HNSW."""

    def __init__(
        self,
        *,
        kafka_bootstrap: str,
        topic: str,
        group_id: str,
        redis_url: str,
        hnsw_channel: str,
        recent_limit: int = 50,
    ) -> None:
        self.kafka_bootstrap = kafka_bootstrap
        self.topic = topic
        self.group_id = group_id
        self.redis = aioredis.from_url(redis_url, decode_responses=True)
        self.hnsw_channel = hnsw_channel
        self.recent_limit = recent_limit

        self.applied_count = 0
        self.duplicate_count = 0

    async def apply_event(self, event: dict[str, Any]) -> str:
        """Idempotently process one CDC event. Returns 'applied' or 'duplicate_skipped'."""
        event_id = event["event_id"]
        dedup_key = f"hotpath:cdc:seen:{event_id}"
        was_new = await self.redis.set(dedup_key, "1", ex=86400, nx=True)
        if not was_new:
            self.duplicate_count += 1
            CDC_EVENTS_PROCESSED.labels(status="duplicate_skipped").inc()
            return "duplicate_skipped"

        agent_id = event.get("agent_id", "unknown")
        coll = event.get("coll", "memories")
        op = event.get("op", "insert")
        doc_id = event.get("doc_id")

        pipe = self.redis.pipeline(transaction=False)
        pipe.incr(f"hotpath:agent_ver:{agent_id}")

        if coll == "memories" and doc_id:
            if op in ("insert", "update", "replace") and event.get("text"):
                summary = json.dumps(
                    {
                        "id": doc_id,
                        "agent_id": agent_id,
                        "session_id": event.get("session_id", "default"),
                        "text": event["text"],
                        "metadata": event.get("metadata", {}),
                        "created_at": event.get("created_at", ""),
                    }
                )
                recent_key = f"hotpath:recent:{agent_id}"
                pipe.lpush(recent_key, summary)
                pipe.ltrim(recent_key, 0, self.recent_limit - 1)
                pipe.expire(recent_key, 600)

            sync_msg = json.dumps(
                {
                    "op": op,
                    "doc_id": doc_id,
                    "embedding": event.get("embedding"),
                }
            )
            pipe.publish(self.hnsw_channel, sync_msg)

        await pipe.execute()

        cluster_ts = event.get("cluster_time_s")
        if isinstance(cluster_ts, (int, float)):
            lag = max(0.0, datetime.now(timezone.utc).timestamp() - float(cluster_ts))
            CDC_LAG_SECONDS.set(lag)

        self.applied_count += 1
        CDC_EVENTS_PROCESSED.labels(status="applied").inc()
        return "applied"

    async def run(self, stop_event: asyncio.Event | None = None) -> None:
        consumer = AIOKafkaConsumer(
            self.topic,
            bootstrap_servers=self.kafka_bootstrap,
            group_id=self.group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
        )
        await consumer.start()
        logger.info("Kafka consumer started (group=%s, topic=%s)", self.group_id, self.topic)
        try:
            async for msg in consumer:
                if stop_event is not None and stop_event.is_set():
                    break
                try:
                    await self.apply_event(msg.value)
                    await consumer.commit()
                except Exception as exc:
                    CDC_EVENTS_PROCESSED.labels(status="error").inc()
                    logger.warning("CDC consumer failed processing event: %s", exc)
        finally:
            await consumer.stop()
            await self.redis.aclose()
