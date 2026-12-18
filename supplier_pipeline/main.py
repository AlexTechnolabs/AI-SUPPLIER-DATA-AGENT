"""FastAPI application factory and Uvicorn entrypoint (--workers 1)."""

from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from supplier_pipeline.api.routes import create_router
from supplier_pipeline.core.config import Settings, get_settings
from supplier_pipeline.core.observability import configure_observability, shutdown_observability
from supplier_pipeline.pipeline.worker import (
    OutreachFn,
    PipelineWorker,
    ScraperFn,
    TenderBaseFactory,
)


def create_app(
    settings: Settings | None = None,
    *,
    tenderbase_factory: TenderBaseFactory | None = None,
    scraper_fn: ScraperFn | None = None,
    outreach_fn: OutreachFn | None = None,
) -> FastAPI:
    """Assemble FastAPI app with sequential worker lifespan and API router."""
    cfg = get_settings() if settings is None else settings
    worker = PipelineWorker(
        cfg,
        tenderbase_factory=tenderbase_factory,
        scraper_fn=scraper_fn,
        outreach_fn=outreach_fn,
    )

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        obs_active = configure_observability(cfg)
        worker.start()
        try:
            yield
        finally:
            await worker.stop()
            if obs_active:
                shutdown_observability()

    fastapi_app = FastAPI(title="TenderBase Supplier Connect", lifespan=lifespan)
    if allowed := cfg.parsed_allowed_origins():
        fastapi_app.add_middleware(
            CORSMiddleware,
            allow_origins=allowed,
            allow_methods=["*"],
            allow_headers=["*"],
        )
    fastapi_app.include_router(create_router(cfg, worker))
    return fastapi_app


app = create_app()

