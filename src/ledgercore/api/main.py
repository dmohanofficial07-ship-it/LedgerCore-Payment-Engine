"""FastAPI application factory and process lifecycle."""

import logging
import re
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from uuid import uuid4

from aiokafka import AIOKafkaProducer
from fastapi import FastAPI, Request, Response
from redis.asyncio import Redis

from ledgercore.api.routes import router
from ledgercore.config import Settings
from ledgercore.db.session import create_database
from ledgercore.observability.logging import configure_logging
from ledgercore.observability.request_context import correlation_id_var

_VALID_CORRELATION_ID = re.compile(r"^[A-Za-z0-9._:-]{1,128}$")
logger = logging.getLogger(__name__)


def create_app(settings: Settings | None = None) -> FastAPI:
    runtime_settings = settings or Settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        configure_logging(runtime_settings.log_level)
        engine, session_factory = create_database(runtime_settings)
        redis_client = Redis.from_url(runtime_settings.redis_url, decode_responses=True)
        producer = AIOKafkaProducer(
            bootstrap_servers=runtime_settings.kafka_bootstrap_servers,
            client_id=runtime_settings.kafka_client_id,
            enable_idempotence=True,
        )
        app.state.engine = engine
        app.state.session_factory = session_factory
        app.state.redis_client = redis_client
        app.state.settings = runtime_settings
        app.state.kafka_producer = producer
        app.state.kafka_started = False
        try:
            await producer.start()
            app.state.kafka_started = True
            logger.info("application_started", extra={"environment": runtime_settings.app_env})
            yield
        finally:
            app.state.kafka_started = False
            await producer.stop()
            await redis_client.aclose()
            await engine.dispose()

    app = FastAPI(title="LedgerCore", version="0.1.0", lifespan=lifespan)
    app.include_router(router)

    @app.middleware("http")
    async def correlation_middleware(
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        supplied = request.headers.get("X-Correlation-ID", "")
        correlation_id = supplied if _VALID_CORRELATION_ID.fullmatch(supplied) else str(uuid4())
        request.state.correlation_id = correlation_id
        token = correlation_id_var.set(correlation_id)
        started_at = time.perf_counter()
        try:
            response = await call_next(request)
            response.headers["X-Correlation-ID"] = correlation_id
            logger.info(
                "http_request_complete",
                extra={
                    "http_method": request.method,
                    "http_path": request.url.path,
                    "http_status_code": response.status_code,
                    "duration_ms": round((time.perf_counter() - started_at) * 1000, 2),
                },
            )
            return response
        finally:
            correlation_id_var.reset(token)

    return app


app = create_app()

