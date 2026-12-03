"""Entrypoint for the CDC worker container (ChangeStreamProducer + IdempotentKafkaConsumer + /metrics)."""

import asyncio
from contextlib import asynccontextmanager
import logging

from fastapi import FastAPI, Response
from motor.motor_asyncio import AsyncIOMotorClient
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
import uvicorn

from hotpath.cdc.consumer import IdempotentKafkaConsumer
from hotpath.cdc.producer import ChangeStreamProducer
from hotpath.config import Settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")

settings = Settings()
stop_event = asyncio.Event()
producer_ref: ChangeStreamProducer | None = None
consumer_ref: IdempotentKafkaConsumer | None = None
tasks: list[asyncio.Task] = []


@asynccontextmanager
async def lifespan(_app: FastAPI):
    global producer_ref, consumer_ref
    client = AsyncIOMotorClient(settings.mongo_uri, serverSelectionTimeoutMS=3000)
    db = client[settings.mongo_db]

    producer_ref = ChangeStreamProducer(db, settings.kafka_bootstrap, settings.kafka_topic)
    consumer_ref = IdempotentKafkaConsumer(
        kafka_bootstrap=settings.kafka_bootstrap,
        topic=settings.kafka_topic,
        group_id=settings.kafka_group_id,
        redis_url=settings.redis_url,
        hnsw_channel=settings.hnsw_sync_redis_channel,
        recent_limit=settings.recent_list_limit,
    )
    tasks.append(asyncio.create_task(producer_ref.run(stop_event)))
    tasks.append(asyncio.create_task(consumer_ref.run(stop_event)))
    try:
        yield
    finally:
        stop_event.set()
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        client.close()


app = FastAPI(title="HotPath CDC Worker", lifespan=lifespan)


@app.get("/health")
async def health() -> dict:
    return {
        "status": "ok",
        "events_published": producer_ref.events_published if producer_ref else 0,
        "events_applied": consumer_ref.applied_count if consumer_ref else 0,
        "duplicates_skipped": consumer_ref.duplicate_count if consumer_ref else 0,
        "has_resume_token": bool(producer_ref and producer_ref.last_resume_token),
    }


@app.get("/metrics")
async def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=settings.cdc_metrics_port)
