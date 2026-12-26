from typing import Protocol
from dataclasses import dataclass
from enum import Enum


class CacheReadStatus(str, Enum):
    HIT = "hit"
    MISS = "miss"
    UNAVAILABLE = "unavailable"


@dataclass(frozen=True)
class CacheRead:
    status: CacheReadStatus
    value: str | None = None

class CityCache(Protocol):
    def get_county_code(self, city: str) -> CacheRead: ...

    def set_county_code(self, city: str, county_code: str) -> None: ...

    def delete_city(self, city: str) -> None: ...
