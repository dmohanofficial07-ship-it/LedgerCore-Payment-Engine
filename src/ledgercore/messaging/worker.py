"""Kafka outbox relay process with row-level claims and at-least-once delivery."""

import asyncio
import json
import logging
from datetime import UTC, datetime
from pathlib import Path

from aiokafka import AIOKafkaProducer
from sqlalchemy import select

from ledgercore.config import Settings
from ledgercore.db.models import OutboxEvent
from ledgercore.db.session import create_database
from ledgercore.observability.logging import configure_logging

logger = logging.getLogger(__name__)


async def publish_pending(
    producer: AIOKafkaProducer,
    session_factory,
    settings: Settings,
) -> int:
    """Publish a locked batch and mark it sent in the same DB transaction."""
    sent = 0
    async with session_factory() as session:
        async with session.begin():
            statement = (
                select(OutboxEvent)
                .where(OutboxEvent.published_at.is_(None))
                .order_by(OutboxEvent.created_at, OutboxEvent.id)
                .limit(settings.outbox_batch_size)
                .with_for_update(skip_locked=True)
            )
            events = (await session.scalars(statement)).all()
            for event in events:
                message = {
                    "event_id": str(event.id),
                    "event_type": event.event_type,
                    "created_at": event.created_at.isoformat(),
                    "payload": event.payload,
                }
                await producer.send_and_wait(
                    settings.kafka_topic,
                    key=str(event.id).encode("utf-8"),
                    value=json.dumps(message, separators=(",", ":")).encode("utf-8"),
                )
                event.published_at = datetime.now(UTC)
                sent += 1
    return sent


async def run() -> None:
    settings = Settings()
    configure_logging(settings.log_level)
    engine, session_factory = create_database(settings)
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        client_id=f"{settings.kafka_client_id}-outbox",
        enable_idempotence=True,
    )
    await producer.start()
    logger.info("outbox_worker_started")
    try:
        while True:
            try:
                sent = await publish_pending(producer, session_factory, settings)
                Path("/tmp/ledgercore-worker-health").touch()
                if sent:
                    logger.info("outbox_batch_published", extra={"event_count": sent})
            except Exception:
                logger.exception("outbox_batch_failed")
            await asyncio.sleep(settings.outbox_poll_seconds)
    finally:
        await producer.stop()
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(run())

