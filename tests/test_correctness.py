"""Integration correctness tests against live Docker stack:
1. No acknowledged data loss with w:majority under step-down.
2. Idempotent Kafka CDC consumer skips duplicate events.
3. Resume token recovery catches every write made while producer was stopped.
"""

import asyncio
from datetime import datetime, timezone
from pathlib import Path
import sys
import uuid

from pymongo import MongoClient, WriteConcern
import pytest
import redis.asyncio as aioredis

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from hotpath.cdc.consumer import IdempotentKafkaConsumer
from hotpath.cdc.producer import ChangeStreamProducer

RS_URI = "mongodb://localhost:27017,localhost:27018,localhost:27019/?replicaSet=rs0"
REDIS_URL = "redis://localhost:6379/0"
KAFKA_BOOTSTRAP = "localhost:29092"


def test_w_majority_no_acknowledged_loss_on_stepdown() -> None:
    client = MongoClient(RS_URI, serverSelectionTimeoutMS=5000, retryWrites=False)
    coll = client["hotpath"].get_collection("correctness_test", write_concern=WriteConcern(w="majority", wtimeout=2500))
    tag = f"corr-{uuid.uuid4().hex[:8]}"
    acked = []

    for i in range(20):
        if i == 10:
            try:
                client.admin.command("replSetStepDown", 5, force=True)
            except Exception:
                pass
        doc_id = f"{tag}-{i}"
        try:
            coll.insert_one({"_id": doc_id, "tag": tag, "ts": datetime.now(timezone.utc)})
            acked.append(doc_id)
        except Exception:
            pass

    # Wait briefly for election & verify 100% of acknowledged docs persist
    import time

    time.sleep(3.0)
    verify = client["hotpath"]["correctness_test"]
    found = {d["_id"] for d in verify.find({"tag": tag}, {"_id": 1})}
    assert len(acked) >= 10
    assert set(acked).issubset(found)
    verify.delete_many({"tag": tag})
    client.close()


@pytest.mark.asyncio
async def test_idempotent_cdc_consumer_skips_duplicates() -> None:
    r = aioredis.from_url(REDIS_URL, decode_responses=True)
    agent_id = f"agent-idem-{uuid.uuid4().hex[:6]}"
    await r.delete(f"hotpath:agent_ver:{agent_id}")

    consumer = IdempotentKafkaConsumer(
        kafka_bootstrap=KAFKA_BOOTSTRAP,
        topic="hotpath.memory.events",
        group_id="test-idem",
        redis_url=REDIS_URL,
        hnsw_channel="hotpath:hnsw:sync",
    )
    event = {
        "event_id": f"evt-{uuid.uuid4().hex}",
        "coll": "memories",
        "op": "insert",
        "doc_id": "doc-idem-1",
        "agent_id": agent_id,
        "session_id": "s1",
        "text": "idempotency check",
        "embedding": [0.0] * 128,
        "metadata": {},
        "created_at": datetime.now(timezone.utc).isoformat(),
        "cluster_time_s": datetime.now(timezone.utc).timestamp(),
    }

    assert await consumer.apply_event(event) == "applied"
    assert await consumer.apply_event(event) == "duplicate_skipped"
    assert await consumer.apply_event(event) == "duplicate_skipped"
    assert await r.get(f"hotpath:agent_ver:{agent_id}") == "1"
    await consumer.redis.aclose()
    await r.aclose()


@pytest.mark.asyncio
async def test_resume_token_recovery_captures_missed_writes() -> None:
    from motor.motor_asyncio import AsyncIOMotorClient

    client = AsyncIOMotorClient(RS_URI, serverSelectionTimeoutMS=5000)
    db = client["hotpath"]
    topic = f"hotpath.test.resume.{uuid.uuid4().hex[:6]}"
    producer = ChangeStreamProducer(db, KAFKA_BOOTSTRAP, topic)
    producer.STATE_ID = f"test_resume_{uuid.uuid4().hex[:6]}"

    # 1. Start producer, write doc1 so resume token is persisted
    stop1 = asyncio.Event()
    t1 = asyncio.create_task(producer.run(stop1))
    await asyncio.sleep(1.5)

    tag = f"res-{uuid.uuid4().hex[:6]}"
    await db["memories"].insert_one(
        {
            "_id": f"{tag}-1",
            "agent_id": "agent-resume",
            "session_id": "s1",
            "text": "before crash",
            "embedding": None,
            "metadata": {"test_tag": tag},
            "created_at": datetime.now(timezone.utc),
        }
    )
    for _ in range(30):
        if producer.events_published >= 1 and await producer.load_resume_token() is not None:
            break
        await asyncio.sleep(0.2)

    assert producer.events_published >= 1
    saved_token = await producer.load_resume_token()
    assert saved_token is not None

    # 2. Simulate producer crash
    stop1.set()
    t1.cancel()
    await asyncio.gather(t1, return_exceptions=True)

    # 3. Write doc2 & doc3 while producer is DOWN
    for idx in (2, 3):
        await db["memories"].insert_one(
            {
                "_id": f"{tag}-{idx}",
                "agent_id": "agent-resume",
                "session_id": "s1",
                "text": f"while down {idx}",
                "embedding": None,
                "metadata": {"test_tag": tag},
                "created_at": datetime.now(timezone.utc),
            }
        )

    # 4. Restart producer -> must resume from saved_token and publish doc2 & doc3
    producer2 = ChangeStreamProducer(db, KAFKA_BOOTSTRAP, topic)
    producer2.STATE_ID = producer.STATE_ID
    stop2 = asyncio.Event()
    t2 = asyncio.create_task(producer2.run(stop2))

    for _ in range(40):
        if producer2.events_published >= 2:
            break
        await asyncio.sleep(0.25)

    stop2.set()
    t2.cancel()
    await asyncio.gather(t2, return_exceptions=True)

    assert producer2.events_published >= 2
    await db["memories"].delete_many({"metadata.test_tag": tag})
    await db["_cdc_state"].delete_one({"_id": producer.STATE_ID})
    client.close()
