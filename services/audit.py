import json
import logging
from datetime import UTC, datetime

from observability.tracing import trace_id
from settings import LOGS_DIR

logger = logging.getLogger(__name__)
AUDIT_LOG = LOGS_DIR / "predictions.jsonl"


def write_prediction(item_id: int, is_violation: bool, endpoint: str) -> None:
    record = {
        "trace_id": trace_id.get(),
        "timestamp": datetime.now(UTC).isoformat(),
        "item_id": item_id,
        "is_violation": is_violation,
        "endpoint": endpoint,
    }
    try:
        AUDIT_LOG.parent.mkdir(parents=True, exist_ok=True)
        with AUDIT_LOG.open("a", encoding="utf-8") as file:
            file.write(json.dumps(record) + "\n")
    except OSError:
        logger.exception("Не удалось записать аудит объявления %s", item_id)
