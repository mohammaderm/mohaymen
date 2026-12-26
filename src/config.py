import os
from pathlib import Path

from dotenv import load_dotenv


PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")


def _required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"{name} must be set in the project .env file or environment")
    return value


POSTGRES_HOST = os.getenv("POSTGRES_HOST", "localhost")
try:
    POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "55432"))
except ValueError as exc:
    raise RuntimeError("POSTGRES_PORT must be an integer") from exc




if not 1 <= POSTGRES_PORT <= 65535:
    raise RuntimeError("POSTGRES_PORT must be between 1 and 65535")

POSTGRES_DB = _required("POSTGRES_DB")
POSTGRES_USER = _required("POSTGRES_USER")
POSTGRES_PASSWORD = _required("POSTGRES_PASSWORD")

KAFKA_BOOTSTRAP_SERVERS = _required("KAFKA_BOOTSTRAP_SERVERS")
REDIS_URL = _required("REDIS_URL")

