from time import process_time

from prometheus_client import Counter, Gauge, Histogram

# Миллисекундные интервалы разделяют попадания в Redis, далее идут границы
# нагрузочного профиля (50–300 мс), SLO, таймаута (3 с) и максимума модели (6 с).
BUCKETS = (.001, .0025, .005, .01, .025, .05, .1, .15, .2, .25, .3, .35, .4,
           .5, .75, 1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10)
HTTP_REQUESTS = Counter("http_requests_total", "HTTP responses", ["method", "path", "status"])
HTTP_DURATION = Histogram("http_request_duration_seconds", "HTTP latency",
                          ["method", "path"], buckets=BUCKETS)
IN_FLIGHT = Gauge("http_in_flight_requests", "Requests awaiting a response")
MODEL_IN_FLIGHT = Gauge("model_in_flight", "Active synchronous model calls")
MODEL_REJECTED = Counter("model_rejected_total", "Requests rejected while waiting for a model slot")
MODEL_PREDICTIONS = Counter("model_predictions_total", "Model outcomes", ["result"])
MODEL_DURATION = Histogram("model_prediction_duration_seconds", "Model latency", buckets=BUCKETS)
CACHE_REQUESTS = Counter("cache_requests_total", "Cache lookups and operation errors", ["result"])

MESSAGES = Counter("moderation_messages_total", "Processed moderation messages", ["status"])
RETRIES = Counter("moderation_retries_total", "Additional moderation attempts")
DLQ = Counter("moderation_dlq_total", "Messages published to the dead letter queue")
TASK_E2E = Histogram("moderation_task_e2e_seconds", "Task creation to result commit",
                     buckets=(*BUCKETS, 15, 30, 60, 120, 300, 600, 1800))
UNPUBLISHED = Gauge("outbox_unpublished", "Unpublished outbox rows")
OLDEST_AGE = Gauge("outbox_oldest_unpublished_age_seconds", "Oldest unpublished row age")

# На macOS стандартный process_cpu_seconds_total недоступен.
Gauge("app_cpu_seconds_total", "Process CPU seconds").set_function(process_time)
POOL_USED = Gauge("pg_pool_in_use", "Connections checked out")
POOL_LIMIT = Gauge("pg_pool_size", "Maximum connections")
POOL_TIMEOUTS = Counter("pg_pool_timeouts_total", "Pool acquisition timeouts")

for result in ("violation", "ok", "timeout", "error"):
    MODEL_PREDICTIONS.labels(result)
for result in ("hit", "miss", "error"):
    CACHE_REQUESTS.labels(result)
for status in ("completed", "duplicate", "failed"):
    MESSAGES.labels(status)
