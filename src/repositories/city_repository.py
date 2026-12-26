from typing import Protocol

from src.entity.city import City, NewCity


class CityRepository(Protocol):
    def upsert(self, city: NewCity) -> City: ...

    def get_by_city(self, city: str) -> City | None: ...
