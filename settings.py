from os import getenv
from pathlib import Path

DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@localhost:5435/hw"
MODERATION_TOPIC = "moderation.requests"
MODERATION_DLQ_TOPIC = "moderation.requests.dlq"
LOGS_DIR = Path(__file__).resolve().parent / "logs"
MODEL_DELAY_MIN_S = float(getenv("MODEL_DELAY_MIN_S", "0.1"))
MODEL_DELAY_MAX_S = float(getenv("MODEL_DELAY_MAX_S", "6"))
MODEL_FAILURE_RATE = float(getenv("MODEL_FAILURE_RATE", "0"))
MODEL_TIMEOUT_S = float(getenv("MODEL_TIMEOUT_S", "3"))
POOL_TIMEOUT_S = 0.2


def database_url() -> str:
    return getenv("DATABASE_URL", DEFAULT_DATABASE_URL)
