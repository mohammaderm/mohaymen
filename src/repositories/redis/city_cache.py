from redis import Redis
from redis.exceptions import RedisError
from src.repositories.city_cache import CacheRead, CacheReadStatus

_CACHE_TTL_SECONDS = 600
_MAX_CACHED_CITIES = 10
_LRU_KEY = "mohaymen:city:county_code:lru"
_CITY_KEY_PREFIX = "mohaymen:city:county_code:"

_GET_AND_TOUCH_SCRIPT = """
local members = redis.call('LRANGE', KEYS[2], 0, -1)
for _, key in ipairs(members) do
    if redis.call('EXISTS', key) == 0 then
        redis.call('LREM', KEYS[2], 0, key)
    end
end

local value = redis.call('GET', KEYS[1])
if not value then
    redis.call('LREM', KEYS[2], 0, KEYS[1])
    return false
end

redis.call('LREM', KEYS[2], 0, KEYS[1])
redis.call('LPUSH', KEYS[2], KEYS[1])
while redis.call('LLEN', KEYS[2]) > tonumber(ARGV[1]) do
    local oldest = redis.call('RPOP', KEYS[2])
    if oldest then
        redis.call('DEL', oldest)
    end
end
return value
"""

_SET_AND_TOUCH_SCRIPT = """
local members = redis.call('LRANGE', KEYS[2], 0, -1)
for _, key in ipairs(members) do
    if redis.call('EXISTS', key) == 0 then
        redis.call('LREM', KEYS[2], 0, key)
    end
end

redis.call('SET', KEYS[1], ARGV[1], 'EX', tonumber(ARGV[2]))
redis.call('LREM', KEYS[2], 0, KEYS[1])
redis.call('LPUSH', KEYS[2], KEYS[1])
while redis.call('LLEN', KEYS[2]) > tonumber(ARGV[3]) do
    local oldest = redis.call('RPOP', KEYS[2])
    if oldest then
        redis.call('DEL', oldest)
    end
end
return 1
"""

_DELETE_SCRIPT = """
redis.call('DEL', KEYS[1])
redis.call('LREM', KEYS[2], 0, KEYS[1])
return 1
"""


class RedisCityCache:
    def __init__(self, client: Redis) -> None:
        self._get_and_touch = client.register_script(_GET_AND_TOUCH_SCRIPT)
        self._set_and_touch = client.register_script(_SET_AND_TOUCH_SCRIPT)
        self._delete = client.register_script(_DELETE_SCRIPT)

    def get_county_code(self, city: str) -> CacheRead:
        city_key = self._city_key(city)
        try:
            value = self._get_and_touch(
                keys=[city_key, _LRU_KEY],
                args=[_MAX_CACHED_CITIES],
            )
        except RedisError:
            return CacheRead(CacheReadStatus.UNAVAILABLE)

        if value is None:
            return CacheRead(CacheReadStatus.MISS)
        if isinstance(value, bytes):
            value = value.decode()
        return CacheRead(CacheReadStatus.HIT, str(value))

    def set_county_code(self, city: str, county_code: str) -> None:
        try:
            self._set_and_touch(
                keys=[self._city_key(city), _LRU_KEY],
                args=[county_code, _CACHE_TTL_SECONDS, _MAX_CACHED_CITIES],
            )
        except RedisError:
            return

    def delete_city(self, city: str) -> None:
        try:
            self._delete(keys=[self._city_key(city), _LRU_KEY])
        except RedisError:
            return

    @staticmethod
    def _city_key(city: str) -> str:
        return f"{_CITY_KEY_PREFIX}{city}"
