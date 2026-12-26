from src.entity.city import City, NewCity
from src.repositories.city_cache import CacheReadStatus, CityCache
from src.repositories.city_repository import CityRepository
from collections.abc import Callable

class CityService:
    def __init__(
        self,
        repository: CityRepository,
        cache: CityCache | None = None,
        cache_status_observer: Callable[[CacheReadStatus], None] | None = None,
    ) -> None:
        self._repository = repository
        self._cache = cache
        self._cache_status_observer = cache_status_observer

    def upsert_city(self, *, city: str, county_code: str) -> City:
        saved_city = self._repository.upsert(
            NewCity(city=city, county_code=county_code)
        )
        if self._cache is not None:
            self._cache.delete_city(saved_city.city)
        return saved_city

    def get_county_code(self, *, city: str) -> str | None:
        if self._cache is not None:
            cache_read = self._cache.get_county_code(city)
            if self._cache_status_observer is not None:
                self._cache_status_observer(cache_read.status)
            if cache_read.status == CacheReadStatus.HIT:
                return cache_read.value

        city_record = self._repository.get_by_city(city)
        if city_record is None:
            return None

        county_code = city_record.county_code
        if self._cache is not None:
            self._cache.set_county_code(city, county_code)
        return county_code
