"""HTTP routes for health, pipeline, scraper-only, outreach-only, and status polling."""

from typing import Annotated

from fastapi import APIRouter, Body, Depends, HTTPException, status

from supplier_pipeline.api.auth import make_api_key_dependency
from supplier_pipeline.core.config import Settings
from supplier_pipeline.core.models import (
    JobAcceptedResponse,
    JobStatusResponse,
    OutreachRequest,
    PipelineRequest,
    ScraperRequest,
)
from supplier_pipeline.core.run_logger import create_run, get_run
from supplier_pipeline.pipeline.worker import PipelineWorker


def _enqueue_job(
    cfg: Settings,
    worker: PipelineWorker,
    payload: PipelineRequest,
) -> JobAcceptedResponse:
    effective_dry_run = cfg.dry_run if payload.dry_run is None else payload.dry_run
    run = create_run(
        cfg.run_logs_dir,
        resolved_mode=payload.resolve_mode(),
        dry_run=effective_dry_run,
        llm_model=cfg.llm_model,
    )
    worker.enqueue(run.job_id, payload)
    return JobAcceptedResponse(
        job_id=run.job_id,
        resolved_mode=run.resolved_mode,
        queued_at=run.created_at,
    )


def create_router(cfg: Settings, worker: PipelineWorker) -> APIRouter:
    """Build the FastAPI router bound to Settings and the sequential PipelineWorker."""
    router = APIRouter()
    require_api_key = make_api_key_dependency(cfg)

    @router.get("/health")
    async def health() -> dict[str, object]:
        return {
            "status": "ok",
            "tenderbase_mock": cfg.tenderbase_use_mock,
            "gmail_mode": cfg.gmail_mode,
            "queue_depth": worker.queue_depth,
        }

    @router.post(
        "/run-supplier-pipeline",
        status_code=status.HTTP_202_ACCEPTED,
        response_model=JobAcceptedResponse,
        dependencies=[Depends(require_api_key)],
    )
    async def run_supplier_pipeline(
        req: Annotated[PipelineRequest | None, Body()] = None,
    ) -> JobAcceptedResponse:
        return _enqueue_job(cfg, worker, PipelineRequest() if req is None else req)

    @router.post(
        "/run-scraper",
        status_code=status.HTTP_202_ACCEPTED,
        response_model=JobAcceptedResponse,
        dependencies=[Depends(require_api_key)],
    )
    async def run_scraper_only(
        req: Annotated[ScraperRequest | None, Body()] = None,
    ) -> JobAcceptedResponse:
        payload = (ScraperRequest() if req is None else req).to_pipeline_request()
        return _enqueue_job(cfg, worker, payload)

    @router.post(
        "/run-outreach",
        status_code=status.HTTP_202_ACCEPTED,
        response_model=JobAcceptedResponse,
        dependencies=[Depends(require_api_key)],
    )
    async def run_outreach_only(
        req: Annotated[OutreachRequest | None, Body()] = None,
    ) -> JobAcceptedResponse:
        outreach_req = OutreachRequest() if req is None else req
        if outreach_req.job_id is not None:
            try:
                source_run = get_run(cfg.run_logs_dir, outreach_req.job_id)
            except ValueError as exc:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail=str(exc),
                ) from exc
            if source_run is None:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="Source scrape job not found",
                )
            if outreach_req.sup_id is not None:
                has_sup = any(
                    trace.sup_id == outreach_req.sup_id
                    or any(c.sup_id == outreach_req.sup_id for c in trace.contacts)
                    for trace in source_run.supplier_traces
                )
                if not has_sup:
                    raise HTTPException(
                        status_code=status.HTTP_404_NOT_FOUND,
                        detail=(
                            f"sup_id '{outreach_req.sup_id}' not found in job {outreach_req.job_id}"
                        ),
                    )
        return _enqueue_job(cfg, worker, outreach_req.to_pipeline_request())

    @router.get(
        "/status/{job_id}",
        response_model=JobStatusResponse,
        dependencies=[Depends(require_api_key)],
    )
    async def get_job_status(job_id: str) -> JobStatusResponse:
        try:
            run = get_run(cfg.run_logs_dir, job_id)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=str(exc),
            ) from exc
        if run is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Job not found",
            )
        return run

    return router
