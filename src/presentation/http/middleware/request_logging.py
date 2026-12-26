import logging
import time

from fastapi import FastAPI, Request

from src.messaging.request_log_publisher import (
    RequestLogEvent,
    RequestLogPublisher,
)

logger = logging.getLogger(__name__)


def register_request_logging_middleware(app: FastAPI) -> None:
    @app.middleware("http")
    async def request_logging_middleware(request: Request, call_next):
        started_at = time.perf_counter()
        request.state.cache_status = "not_applicable"
        response = None

        try:
            response = await call_next(request)
            return response
        finally:
            duration_ms = (time.perf_counter() - started_at) * 1000
            cache_status = request.state.cache_status
            app_state = request.app.state

            if cache_status in {"hit", "miss"}:
                app_state.cache_lookup_count += 1
                if cache_status == "hit":
                    app_state.cache_hit_count += 1

            cache_hit_percentage = (
                round(
                    app_state.cache_hit_count
                    / app_state.cache_lookup_count
                    * 100,
                    2,
                )
                if app_state.cache_lookup_count
                else None
            )

            event = RequestLogEvent(
                method=request.method,
                path=request.url.path,
                status_code=response.status_code if response else 500,
                duration_ms=round(duration_ms, 2),
                cache_status=cache_status,
                cache_hit_percentage=cache_hit_percentage,
            )

            try:
                publisher: RequestLogPublisher = app_state.request_log_publisher
                await publisher.publish(event)
            except Exception:
                logger.exception("Could not publish request log event")
