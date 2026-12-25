"""Kafka outbox relay and idempotent transfer reconciliation consumer."""

import asyncio
import json
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.structs import OffsetAndMetadata, TopicPartition  # type: ignore[import-untyped]
from redis.asyncio import Redis
from sqlalchemy import or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ledgercore.config import Settings
from ledgercore.db.models import OutboxEvent
from ledgercore.db.session import create_database
from ledgercore.domain.errors import ReconciliationError
from ledgercore.messaging.reconciliation import reconcile_transfer_event
from ledgercore.observability.logging import configure_logging

logger = logging.getLogger(__name__)


class MessageProducer(Protocol):
    async def send_and_wait(
        self,
        topic: str,
        value: bytes,
        *,
        key: bytes | None = None,
    ) -> Any: ...


def retry_delay_seconds(attempt: int, *, base: float, maximum: float) -> float:
    """Return capped exponential backoff for a one-based failed attempt."""
    if attempt < 1:
        raise ValueError("attempt must be at least one")
    if base <= 0 or maximum <= 0:
        raise ValueError("retry base and maximum must be positive")
    return min(maximum, base * (2 ** min(attempt - 1, 60)))


def _event_topic(event_type: str, settings: Settings) -> str:
    if event_type == "ledger.transfer.committed.v1":
        return settings.kafka_topic
    if event_type == "ledger.journal.committed.v1":
        return settings.kafka_journal_topic
    raise ValueError(f"Unsupported outbox event type: {event_type}")


def _event_envelope(event: OutboxEvent) -> dict[str, Any]:
    return {
        "event_id": str(event.id),
        "event_type": event.event_type,
        "created_at": event.created_at.isoformat(),
        "payload": event.payload,
    }


async def _send_to_dlq(
    producer: MessageProducer,
    event: OutboxEvent,
    *,
    settings: Settings,
    now: datetime,
) -> None:
    error = event.last_error or "outbox event exhausted its delivery attempts"
    dead_letter = {
        "event_id": str(event.id),
        "event_type": "ledger.outbox.dead-letter.v1",
        "failed_at": now.isoformat(),
        "attempts": event.attempts,
        "error": error,
        "original_event": _event_envelope(event),
    }
    await producer.send_and_wait(
        settings.kafka_dlq_topic,
        key=str(event.id).encode("utf-8"),
        value=json.dumps(dead_letter, separators=(",", ":")).encode("utf-8"),
    )
    event.dead_lettered_at = now
    event.next_attempt_at = None


async def publish_pending(
    producer: MessageProducer,
    session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
) -> int:
    """Claim pending events with SKIP LOCKED and persist delivery outcomes."""
    advanced = 0
    now = datetime.now(UTC)
    async with session_factory() as session, session.begin():
        statement = (
            select(OutboxEvent)
            .where(
                OutboxEvent.published_at.is_(None),
                OutboxEvent.dead_lettered_at.is_(None),
                or_(OutboxEvent.next_attempt_at.is_(None), OutboxEvent.next_attempt_at <= now),
            )
            .order_by(OutboxEvent.created_at, OutboxEvent.id)
            .limit(settings.outbox_batch_size)
            .with_for_update(skip_locked=True)
        )
        events = (await session.scalars(statement)).all()
        for event in events:
            now = datetime.now(UTC)
            if event.attempts >= settings.outbox_max_attempts:
                try:
                    await _send_to_dlq(producer, event, settings=settings, now=now)
                except Exception as exc:
                    event.last_error = (
                        f"{event.last_error or 'delivery exhausted'}; DLQ: {exc}"
                    )[:2000]
                    event.next_attempt_at = now + timedelta(
                        seconds=retry_delay_seconds(
                            event.attempts,
                            base=settings.outbox_retry_base_seconds,
                            maximum=settings.outbox_retry_max_seconds,
                        )
                    )
                    logger.exception("outbox_dlq_publish_failed", extra={"event_id": str(event.id)})
                else:
                    advanced += 1
                continue

            event.attempts += 1
            try:
                topic = _event_topic(event.event_type, settings)
                await producer.send_and_wait(
                    topic,
                    key=str(event.id).encode("utf-8"),
                    value=json.dumps(_event_envelope(event), separators=(",", ":")).encode("utf-8"),
                )
            except Exception as exc:
                event.last_error = str(exc)[:2000]
                if event.attempts >= settings.outbox_max_attempts:
                    try:
                        await _send_to_dlq(producer, event, settings=settings, now=now)
                    except Exception as dlq_exc:
                        event.last_error = f"{event.last_error}; DLQ: {dlq_exc}"[:2000]
                        event.next_attempt_at = now + timedelta(
                            seconds=retry_delay_seconds(
                                event.attempts,
                                base=settings.outbox_retry_base_seconds,
                                maximum=settings.outbox_retry_max_seconds,
                            )
                        )
                        logger.exception(
                            "outbox_dlq_publish_failed", extra={"event_id": str(event.id)}
                        )
                    else:
                        advanced += 1
                else:
                    event.next_attempt_at = now + timedelta(
                        seconds=retry_delay_seconds(
                            event.attempts,
                            base=settings.outbox_retry_base_seconds,
                            maximum=settings.outbox_retry_max_seconds,
                        )
                    )
                    logger.warning(
                        "outbox_publish_retry_scheduled",
                        extra={"event_id": str(event.id), "attempts": event.attempts},
                    )
            else:
                event.published_at = now
                event.last_error = None
                event.next_attempt_at = None
                advanced += 1
    return advanced


async def _relay_loop(
    producer: AIOKafkaProducer,
    session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
) -> None:
    while True:
        try:
            advanced = await publish_pending(producer, session_factory, settings)
            Path("/tmp/ledgercore-worker-health").touch()
            if advanced:
                logger.info("outbox_batch_advanced", extra={"event_count": advanced})
        except Exception:
            logger.exception("outbox_batch_failed")
        await asyncio.sleep(settings.outbox_poll_seconds)


async def consume_transfers(
    consumer: AIOKafkaConsumer,
    producer: AIOKafkaProducer,
    session_factory: async_sessionmaker[AsyncSession],
    redis: Redis,
    settings: Settings,
) -> None:
    """Apply DB effects before committing Kafka offsets; dedupe handles redelivery."""
    async for record in consumer:
        partition = TopicPartition(record.topic, record.partition)
        try:
            result = await reconcile_transfer_event(
                session_factory,
                record.value,
                redis=redis,
                settings=settings,
            )
        except ReconciliationError as exc:
            dead_letter = {
                "event_id": record.key.decode("utf-8") if record.key else None,
                "event_type": "ledger.reconciliation.dead-letter.v1",
                "failed_at": datetime.now(UTC).isoformat(),
                "error": str(exc),
                "original_message": record.value.decode("utf-8", errors="replace"),
            }
            await producer.send_and_wait(
                settings.kafka_dlq_topic,
                key=record.key,
                value=json.dumps(dead_letter, separators=(",", ":")).encode("utf-8"),
            )
            await consumer.commit({partition: OffsetAndMetadata(record.offset + 1, "")})
            logger.error(
                "transfer_reconciliation_dead_lettered",
                extra={"event_id": dead_letter["event_id"], "partition": record.partition},
            )
            continue
        except Exception:
            logger.exception(
                "transfer_reconciliation_retrying",
                extra={"partition": record.partition, "offset": record.offset},
            )
            consumer.seek(partition, record.offset)
            await asyncio.sleep(settings.outbox_retry_base_seconds)
            continue

        await consumer.commit({partition: OffsetAndMetadata(record.offset + 1, "")})
        logger.info(
            "transfer_reconciled",
            extra={
                "event_id": str(record.key.decode("utf-8")) if record.key else None,
                "processed": result.processed,
                "batch_date": result.batch_date.isoformat(),
                "currency": result.currency,
            },
        )


async def run() -> None:
    settings = Settings()
    configure_logging(settings.log_level)
    engine, session_factory = create_database(settings)
    redis = Redis.from_url(settings.redis_url, decode_responses=True)
    producer = AIOKafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        client_id=f"{settings.kafka_client_id}-outbox",
        enable_idempotence=True,
    )
    consumer = AIOKafkaConsumer(
        settings.kafka_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        client_id=f"{settings.kafka_client_id}-reconciliation",
        group_id=settings.kafka_group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await producer.start()
    try:
        await consumer.start()
        async with asyncio.TaskGroup() as task_group:
            task_group.create_task(_relay_loop(producer, session_factory, settings))
            task_group.create_task(
                consume_transfers(consumer, producer, session_factory, redis, settings)
            )
    finally:
        await consumer.stop()
        await producer.stop()
        await redis.aclose()
        await engine.dispose()


if __name__ == "__main__":
    asyncio.run(run())
