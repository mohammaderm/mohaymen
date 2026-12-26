from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from redis import Redis

from src.config import KAFKA_BOOTSTRAP_SERVERS, REDIS_URL
from src.messaging.kafka import KafkaRequestLogPublisher
from src.presentation.http.middleware.request_logging import (
    register_request_logging_middleware,
)
from src.repositories.postgres.database import engine
from src.repositories.redis.city_cache import RedisCityCache

from .handlers.cities import router as cities_router


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    redis_client = Redis.from_url(REDIS_URL, decode_responses=True)
    request_log_publisher = KafkaRequestLogPublisher(KAFKA_BOOTSTRAP_SERVERS)

    try:
        await request_log_publisher.start()
        app.state.request_log_publisher = request_log_publisher
        app.state.city_cache = RedisCityCache(redis_client)
        app.state.cache_hit_count = 0
        app.state.cache_lookup_count = 0
        yield
    finally:
        await request_log_publisher.stop()
        redis_client.close()
        engine.dispose()


def create_http_app() -> FastAPI:
    app = FastAPI(title="Mohaymen API", lifespan=lifespan)
    register_request_logging_middleware(app)
    app.include_router(cities_router)
    return app
