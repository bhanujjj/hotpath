"""MongoDB Change Stream -> Kafka producer with durable resume token persistence."""

import asyncio
from datetime import datetime, timezone
import json
import logging
from typing import Any

from aiokafka import AIOKafkaProducer
from bson import json_util
from motor.motor_asyncio import AsyncIOMotorDatabase

logger = logging.getLogger("hotpath.cdc.producer")


class ChangeStreamProducer:
    """Streams writes from MongoDB `memories` and `facts` to Kafka and persists resume tokens."""

    STATE_ID = "hotpath_db_stream"

    def __init__(self, db: AsyncIOMotorDatabase, kafka_bootstrap: str, topic: str) -> None:
        self.db = db
        self.kafka_bootstrap = kafka_bootstrap
        self.topic = topic
        self.events_published = 0
        self.last_resume_token: dict[str, Any] | None = None

    async def load_resume_token(self) -> dict[str, Any] | None:
        doc = await self.db["_cdc_state"].find_one({"_id": self.STATE_ID})
        if doc and "resume_token" in doc:
            return doc["resume_token"]
        return None

    async def save_resume_token(self, token: dict[str, Any]) -> None:
        self.last_resume_token = token
        await self.db["_cdc_state"].update_one(
            {"_id": self.STATE_ID},
            {"$set": {"resume_token": token, "updated_at": datetime.now(timezone.utc)}},
            upsert=True,
        )

    @staticmethod
    def serialize_change(change: dict[str, Any]) -> dict[str, Any]:
        token = change["_id"]
        event_id = token.get("_data", json_util.dumps(token))
        ns = change.get("ns", {})
        coll = ns.get("coll", "memories")
        op = change.get("operationType", "insert")
        doc_key = change.get("documentKey", {})
        doc_id = str(doc_key.get("_id", ""))
        full_doc = change.get("fullDocument") or {}
        cluster_time = change.get("clusterTime")
        cluster_ts = float(cluster_time.time) if cluster_time else datetime.now(timezone.utc).timestamp()

        created_at = full_doc.get("created_at")
        created_iso = created_at.isoformat() if hasattr(created_at, "isoformat") else str(created_at or "")

        return {
            "event_id": event_id,
            "coll": coll,
            "op": op,
            "doc_id": doc_id,
            "agent_id": full_doc.get("agent_id", "unknown"),
            "session_id": full_doc.get("session_id", "default"),
            "text": full_doc.get("text"),
            "embedding": full_doc.get("embedding"),
            "metadata": full_doc.get("metadata", {}),
            "created_at": created_iso,
            "cluster_time_s": cluster_ts,
        }

    async def run(self, stop_event: asyncio.Event | None = None) -> None:
        producer = AIOKafkaProducer(
            bootstrap_servers=self.kafka_bootstrap,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            acks="all",
        )
        await producer.start()
        logger.info("Kafka producer started (%s -> %s)", self.kafka_bootstrap, self.topic)

        pipeline = [{"$match": {"ns.coll": {"$in": ["memories", "facts"]}}}]
        try:
            while stop_event is None or not stop_event.is_set():
                resume_token = await self.load_resume_token()
                watch_kwargs: dict[str, Any] = {"full_document": "updateLookup"}
                if resume_token is not None:
                    watch_kwargs["resume_after"] = resume_token
                    logger.info("Resuming MongoDB change stream from persisted token")

                try:
                    async with self.db.watch(pipeline, **watch_kwargs) as stream:
                        async for change in stream:
                            if stop_event is not None and stop_event.is_set():
                                break
                            payload = self.serialize_change(change)
                            await producer.send_and_wait(
                                self.topic,
                                key=payload["agent_id"],
                                value=payload,
                            )
                            await self.save_resume_token(change["_id"])
                            self.events_published += 1
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    logger.warning("Change stream error (%s), retrying in 1s...", exc)
                    await asyncio.sleep(1.0)
        finally:
            await producer.stop()
