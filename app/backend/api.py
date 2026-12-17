"""FastAPI application with route registration."""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse

from src.version import __version__, register_user_agent

from .db import close_pool, ensure_measure_token_key_loaded
from .routes import adoption, cost, dashboard, impact, management, patterns, pipeline, pipelines, settings, workflow
from .schema import ensure_schema

logger = logging.getLogger(__name__)

# Largest JSON body any mutating /api route accepts; routes with a smaller cap check their own limit too.
API_BODY_LIMIT = 256 * 1024
_MUTATING_METHODS = frozenset({"POST", "PUT", "PATCH"})


class JsonApiBodyGuard:
    """ASGI guard for mutating ``/api`` requests.

    The Content-Type must be ``application/json`` (415), which a cross-site HTML form cannot send, and the body
    is read with a byte cap (413) before the route runs. The buffered body is replayed to the route unchanged.
    """

    def __init__(self, app, limit: int = API_BODY_LIMIT):
        self.app = app
        self.limit = limit

    async def __call__(self, scope, receive, send):
        if (
            scope["type"] != "http"
            or scope["method"] not in _MUTATING_METHODS
            or not scope.get("path", "").startswith("/api/")
        ):
            await self.app(scope, receive, send)
            return

        headers = {k.lower(): v for k, v in scope.get("headers", [])}
        media_type = headers.get(b"content-type", b"").decode("latin-1").split(";", 1)[0].strip().lower()
        if media_type != "application/json":
            await JSONResponse({"detail": "Request Content-Type must be application/json"}, 415)(scope, receive, send)
            return
        try:
            declared = int(headers.get(b"content-length", b"0") or 0)
        except ValueError:
            declared = 0
        if declared > self.limit:
            await JSONResponse({"detail": "Request body is too large"}, 413)(scope, receive, send)
            return

        buffered = bytearray()
        while True:
            message = await receive()
            if message["type"] != "http.request":
                # The client went away while the body was arriving; there is nothing to answer.
                return
            buffered.extend(message.get("body", b""))
            if len(buffered) > self.limit:
                await JSONResponse({"detail": "Request body is too large"}, 413)(scope, receive, send)
                return
            if not message.get("more_body", False):
                break

        replay_done = False

        async def replay():
            nonlocal replay_done
            if not replay_done:
                replay_done = True
                return {"type": "http.request", "body": bytes(buffered), "more_body": False}
            return await receive()

        await self.app(scope, replay, send)


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Automated UC Metric Views starting up...")
    try:
        ensure_schema()
    except Exception:
        logger.exception("Schema bootstrap failed during API lifespan startup")
    ensure_measure_token_key_loaded()
    yield
    close_pool()
    logger.info("Automated UC Metric Views shutting down.")


register_user_agent()

app = FastAPI(
    title="Automated UC Metric Views",
    version=__version__,
    lifespan=lifespan,
)
app.add_middleware(JsonApiBodyGuard)

app.include_router(dashboard.router, prefix="/api", tags=["dashboard"])
app.include_router(patterns.router, prefix="/api", tags=["patterns"])
app.include_router(workflow.router, prefix="/api", tags=["workflow"])
app.include_router(management.router, prefix="/api", tags=["management"])
app.include_router(settings.router, prefix="/api", tags=["settings"])
app.include_router(pipeline.router, prefix="/api", tags=["pipeline"])
app.include_router(pipelines.router, prefix="/api", tags=["pipelines"])
app.include_router(impact.router, prefix="/api", tags=["impact"])
app.include_router(cost.router, prefix="/api", tags=["cost"])
app.include_router(adoption.router, prefix="/api", tags=["adoption"])


@app.get("/api/me")
def get_me(request: Request):
    """Caller identity for the UI: admin-only controls are shown only when is_admin is true."""
    from .auth import caller_context

    try:
        ctx = caller_context(request)
    except HTTPException:
        return {"user_name": "", "is_admin": False, "identified": False}
    return {"user_name": ctx.user_name, "is_admin": ctx.is_admin, "identified": True}
