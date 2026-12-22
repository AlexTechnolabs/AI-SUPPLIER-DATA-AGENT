"""FastAPI application factory and Uvicorn entrypoint (--workers 1)."""

from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from supplier_pipeline.api.routes import create_router
from supplier_pipeline.core.config import Settings, get_settings
from supplier_pipeline.core.observability import configure_observability, shutdown_observability
from supplier_pipeline.pipeline.worker import (
    PipelineWorker,
    ScraperFn,
    SupplierConnectFn,
    TenderBaseFactory,
)

_API_DESCRIPTION = """
### Access Control (`Origin` HTTP Header)
All endpoints except `GET /health` require an allowed `Origin` (or `Referer`) **HTTP header**
matching `.env` `ALLOWED_ORIGINS` (not in the JSON request body).
Browsers send this header automatically; backend/cron/Postman callers must pass
`-H "Origin: https://tenderbase.co.uk"`.

### Two Supplier Modes (`/run-supplier-pipeline` & `/run-scraper`)
1. **`mode: "tenderbase"`** *(or default `"auto"` / `{}`)* — fetches pending unprocessed suppliers
   directly from TenderBase `GET /api/suppliers`.
2. **`mode: "input"`** — runs only on the manual `suppliers` JSON list provided in the request body.
   In live TenderBase mode (`TENDERBASE_USE_MOCK=false`), `sup_id` must be the positive integer
   TenderBase `supplierId` (e.g. `"347287"`).
"""


def create_app(
    settings: Settings | None = None,
    *,
    tenderbase_factory: TenderBaseFactory | None = None,
    scraper_fn: ScraperFn | None = None,
    supplier_connect_fn: SupplierConnectFn | None = None,
) -> FastAPI:
    """Assemble FastAPI app with sequential worker lifespan and API router."""
    cfg = get_settings() if settings is None else settings
    worker = PipelineWorker(
        cfg,
        tenderbase_factory=tenderbase_factory,
        scraper_fn=scraper_fn,
        supplier_connect_fn=supplier_connect_fn,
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

    fastapi_app = FastAPI(
        title="TenderBase Supplier Connect",
        description=_API_DESCRIPTION,
        lifespan=lifespan,
    )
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

