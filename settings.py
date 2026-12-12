from os import getenv
from pathlib import Path

DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"
MODERATION_TOPIC = "moderation.requests"
MODERATION_DLQ_TOPIC = "moderation.requests.dlq"
LOGS_DIR = Path(__file__).resolve().parent / "logs"


def database_url() -> str:
    return getenv("DATABASE_URL", DEFAULT_DATABASE_URL)
