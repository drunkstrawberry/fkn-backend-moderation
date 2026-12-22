from os import getenv
from pathlib import Path

DEFAULT_DATABASE_URL = "postgresql://postgres:postgres@127.0.0.1:5435/hw"
KAFKA_BOOTSTRAP_SERVERS = getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_GROUP_ID = getenv("KAFKA_GROUP_ID", "moderation-worker")
WORKER_METRICS_PORT = int(getenv("WORKER_METRICS_PORT", "8001"))
RELAY_METRICS_PORT = int(getenv("RELAY_METRICS_PORT", "8002"))
MODERATION_TOPIC = getenv("MODERATION_TOPIC", "moderation.requests")
MODERATION_DLQ_TOPIC = getenv("MODERATION_DLQ_TOPIC", "moderation.requests.dlq")
LOGS_DIR = Path(__file__).resolve().parent / "logs"
MODEL_DELAY_MIN_S = float(getenv("MODEL_DELAY_MIN_S", "0.1"))
MODEL_DELAY_MAX_S = float(getenv("MODEL_DELAY_MAX_S", "6"))
MODEL_FAILURE_RATE = float(getenv("MODEL_FAILURE_RATE", "0"))
MODEL_TIMEOUT_S = float(getenv("MODEL_TIMEOUT_S", "3"))
MODEL_MAX_CONCURRENCY = int(getenv("MODEL_MAX_CONCURRENCY", "64"))
MODEL_QUEUE_TIMEOUT_S = float(getenv("MODEL_QUEUE_TIMEOUT_S", "0.05"))
POOL_TIMEOUT_S = float(getenv("POOL_TIMEOUT_S", "0.2"))
REDIS_URL = getenv("REDIS_URL", "redis://127.0.0.1:6379/0")
RECONNECT_INTERVAL = 5


def database_url() -> str:
    return getenv("DATABASE_URL", DEFAULT_DATABASE_URL)
