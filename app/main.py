import logging
from contextlib import asynccontextmanager

from pathlib import Path

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

from app.api.auth_routes import router as auth_router
from app.api.demo import router as demo_router
from app.api.routes import eval_router, install_rate_limit, router
from app.config import Settings
from app.container import Container, build_container
from app.core.errors import install_error_handlers
from app.core.metrics import install_metrics

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")


def create_app(settings: Settings | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        container: Container = await build_container(settings)
        app.state.container = container
        if container.settings.run_workers:
            container.worker.start()
        yield
        await container.worker.stop()
        await container.close()

    app = FastAPI(
        title="Tomato Live — dispatch & tracking API",
        version="1.0.0",
        docs_url="/docs",
        openapi_url="/openapi.json",
        lifespan=lifespan,
        description="Order API, queue-driven dispatch, rider location ingestion and SSE live tracking. "
                    "All errors: `{\"error\": {\"code\", \"message\", \"details\"}}`. Auth: `Authorization: Bearer <JWT>`.",
    )
    install_error_handlers(app)
    install_rate_limit(app, lambda: getattr(app.state, "container", None))
    install_metrics(app, lambda: getattr(app.state, "container", None))
    app.include_router(router)
    app.include_router(auth_router)
    app.include_router(demo_router)
    app.mount("/static", StaticFiles(directory=Path(__file__).parent / "static"), name="static")
    app.include_router(eval_router)

    @app.get("/health", tags=["ops"])
    async def health():
        c = app.state.container
        await c.redis.ping()
        return {"ok": True}

    return app


app = create_app()
