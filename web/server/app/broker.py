"""Thin helpers over Kafka (aiokafka) for the publisher, the worker and the gateways."""

import asyncio
import json
from collections.abc import Awaitable, Callable

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.structs import ConsumerRecord

from . import config


async def start_producer() -> AIOKafkaProducer:
    """acks="all": send_and_wait() returns after the broker stored the message (O4.2 relies on it)."""
    producer = AIOKafkaProducer(bootstrap_servers=config.KAFKA_BOOTSTRAP, acks="all", enable_idempotence=True)
    await producer.start()
    return producer


async def send(producer: AIOKafkaProducer, topic: str, key: str, value: dict) -> None:
    await producer.send_and_wait(topic, key=key.encode(), value=json.dumps(value, ensure_ascii=False).encode())


async def consume(
    topic: str,
    group_id: str,
    handle: Callable[[ConsumerRecord], Awaitable[None]],
    stop: asyncio.Event,
    offset_reset: str = "earliest",
) -> None:
    """Read `topic` in `group_id`; the offset is committed only after `handle` returned, so a
    message whose handling did not finish comes again after a restart (at-least-once)."""
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=config.KAFKA_BOOTSTRAP,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset=offset_reset,
    )
    await consumer.start()
    try:
        while not stop.is_set():
            batch = await consumer.getmany(timeout_ms=500, max_records=50)
            for records in batch.values():
                for record in records:
                    await handle(record)
                    await consumer.commit()
    finally:
        await consumer.stop()
