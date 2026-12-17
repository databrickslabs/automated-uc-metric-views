"""Entry point: serves FastAPI backend + React static files."""

import logging
import os
import uuid
from pathlib import Path

import uvicorn
from backend.db import LakebaseConfigError
from backend.static_files import safe_frontend_file
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from src.version import __version__, register_user_agent

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
logger = logging.getLogger("main")

register_user_agent()

app = FastAPI(title="Automated UC Metric Views", version=__version__)
app.state.schema_bootstrap_error = None
app.state.db_config_error = None


def _parse_cors_origins() -> list[str]:
    raw = os.getenv("CORS_ALLOW_ORIGINS", "").strip()
    if not raw:
        return []
    return [origin.strip() for origin in raw.split(",") if origin.strip()]


cors_origins = _parse_cors_origins()
if cors_origins:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=cors_origins,
        allow_credentials=True,
        allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
        allow_headers=["Authorization", "Content-Type", "X-Requested-With"],
    )
    logger.info("CORS enabled for %d origin(s)", len(cors_origins))
else:
    logger.info("CORS middleware disabled (same-origin mode)")


def _generic_error_body(error_id: str) -> dict:
    """Client-facing error text. The real detail is logged server-side under the same reference."""
    return {"detail": f"An internal error occurred. Reference: {error_id}", "error_id": error_id}


@app.exception_handler(Exception)
async def unhandled_exception_handler(request, exc):
    error_id = uuid.uuid4().hex[:12]
    logger.exception("Unhandled error [%s] on %s %s", error_id, request.method, request.url.path)
    return JSONResponse(_generic_error_body(error_id), status_code=500)


@app.exception_handler(LakebaseConfigError)
async def lakebase_config_error_handler(request, exc):
    error_id = uuid.uuid4().hex[:12]
    logger.error("Lakebase configuration error [%s] on %s %s: %s", error_id, request.method, request.url.path, exc)
    return JSONResponse(
        {**_generic_error_body(error_id), "code": "lakebase_config_error"},
        status_code=503,
    )


@app.get("/api/health")
async def health():
    """Health check with optional DB connectivity probe."""
    result = {"status": "ok"}
    schema_error = getattr(app.state, "schema_bootstrap_error", None)
    db_config_error = getattr(app.state, "db_config_error", None)
    result["schema"] = "degraded" if schema_error else "ok"
    result["db_config"] = "invalid" if db_config_error else "ok"
    # Error details go to the app logs, not to the response: the health route is reachable by any app user.
    if schema_error:
        result["schema_error"] = "schema bootstrap failed (see app logs)"
    if db_config_error:
        result["db_config_error"] = "database configuration is invalid (see app logs)"
        result["db"] = "misconfigured"
        return result
    try:
        from backend.db import fetch_val, validate_lakebase_config

        validate_lakebase_config()
        db_ok = fetch_val("SELECT 1") == 1
        result["db"] = "ok" if db_ok else "degraded"
    except Exception as exc:  # noqa: BLE001 - the health check reports any database failure as unavailable
        logger.warning("Health check database probe failed: %s", type(exc).__name__)
        result["db"] = "unavailable"
        result["db_error"] = "database probe failed (see app logs)"
    return result


try:
    from backend.api import app as backend_app

    for route in backend_app.routes:
        app.routes.append(route)
    # Middleware on the backend app does not travel with its routes: the guard is added to the served app too.
    from backend.api import JsonApiBodyGuard

    app.add_middleware(JsonApiBodyGuard)
    logger.info("Backend routes loaded successfully")
except Exception as e:  # noqa: BLE001 - the app serves a startup error page instead of crashing
    startup_error_id = uuid.uuid4().hex[:12]
    logger.error("Failed to load backend [%s]: %s", startup_error_id, e)

    @app.get("/api/error")
    async def startup_error():
        return JSONResponse(_generic_error_body(startup_error_id), 500)


@app.on_event("startup")
async def app_startup() -> None:
    app.state.schema_bootstrap_error = None
    app.state.db_config_error = None
    try:
        from backend.db import validate_lakebase_config
        from backend.schema import ensure_schema

        validate_lakebase_config()
        ensure_schema()
        from backend.discovery_pipelines import start_bootstrap_thread

        start_bootstrap_thread()
    except Exception as exc:
        app.state.db_config_error = str(exc)
        app.state.schema_bootstrap_error = str(exc)
        logger.exception("Schema/bootstrap initialization failed: %s", exc)


@app.on_event("shutdown")
async def app_shutdown() -> None:
    try:
        from backend.db import close_pool

        close_pool()
    except Exception:  # noqa: BLE001 - shutdown cleanup is best effort
        pass


FRONTEND_DIR = Path(__file__).parent / "frontend" / "dist"
if FRONTEND_DIR.is_dir():
    assets_dir = FRONTEND_DIR / "assets"
    if assets_dir.is_dir():
        app.mount("/assets", StaticFiles(directory=str(assets_dir)), name="assets")

    @app.get("/{full_path:path}")
    async def serve_spa(full_path: str):
        file = safe_frontend_file(FRONTEND_DIR, full_path)
        if file is not None:
            return FileResponse(file)
        return FileResponse(FRONTEND_DIR / "index.html")
else:

    @app.get("/")
    async def no_frontend():
        return {"message": "Automated UC Metric Views API is running. Frontend not built yet."}


if __name__ == "__main__":
    port = int(os.environ.get("DATABRICKS_APP_PORT") or os.environ.get("PORT", "8080"))
    uvicorn.run(app, host="0.0.0.0", port=port)
