from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True, slots=True)
class RequestLogEvent:
    method: str
    path: str
    status_code: int
    duration_ms: float
    cache_status: str
    cache_hit_percentage: float | None


class RequestLogPublisher(Protocol):
    async def publish(self, event: RequestLogEvent) -> None: ...
