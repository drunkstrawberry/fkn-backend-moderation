from time import perf_counter

from starlette.types import ASGIApp, Message, Receive, Scope, Send

from observability.metrics import HTTP_DURATION, HTTP_REQUESTS, IN_FLIGHT

EXCLUDED = {"/metrics", "/health/live", "/health/ready"}


class PrometheusMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] in EXCLUDED:
            await self.app(scope, receive, send)
            return

        started = perf_counter()
        status = 500
        IN_FLIGHT.inc()

        def record() -> None:
            path = getattr(scope.get("route"), "path", "unmatched")
            HTTP_REQUESTS.labels(scope["method"], path, str(status)).inc()
            HTTP_DURATION.labels(scope["method"], path).observe(perf_counter() - started)
            IN_FLIGHT.dec()

        # Ответ уже отправлен, когда FastAPI начинает фоновые задачи аудита.
        finished = False

        async def send_response(message: Message) -> None:
            nonlocal status, finished
            if message["type"] == "http.response.start":
                status = message["status"]
            await send(message)
            if message["type"] == "http.response.body" and not message.get("more_body"):
                finished = True
                record()

        try:
            await self.app(scope, receive, send_response)
        finally:
            if not finished:
                status = 500
                record()
