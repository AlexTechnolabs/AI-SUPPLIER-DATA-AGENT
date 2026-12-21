"""HTTP routes for health, pipeline, scraper-only, outreach-only, and status polling."""

from typing import Annotated

from fastapi import APIRouter, Body, Depends, HTTPException, status

from supplier_pipeline.api.auth import make_origin_dependency
from supplier_pipeline.core.config import Settings
from supplier_pipeline.core.models import (
    FullPipelineRequest,
    JobAcceptedResponse,
    JobStatusResponse,
    OutreachRequest,
    PipelineRequest,
    ScraperRequest,
)
from supplier_pipeline.core.run_logger import create_run, get_run
from supplier_pipeline.pipeline.worker import PipelineWorker

_PIPELINE_EXAMPLES = {
    "tenderbase_batch": {
        "summary": "Option 1: TenderBase Batch Mode (Default)",
        "description": (
            "Pulls pending unprocessed suppliers directly from TenderBase API, "
            "saves contacts, and sends outreach."
        ),
        "value": {"mode": "tenderbase", "max_pages": 1, "outreach_limit": 25},
    },
    "manual_input": {
        "summary": "Option 2: Manual Supplier Input (mode='input')",
        "description": (
            "Pass 1 or more suppliers manually. In live mode, sup_id must be a positive "
            "integer TenderBase supplierId."
        ),
        "value": {
            "mode": "input",
            "suppliers": [
                {
                    "sup_id": "347287",
                    "name": "PDL MARINE LIMITED",
                    "address": "42 Flathouse Road, Portsmouth, PO1 4QJ, United Kingdom",
                }
            ],
        },
    },
}

_SCRAPER_EXAMPLES = {
    "tenderbase_batch": {
        "summary": "Option 1: TenderBase Batch Mode (Default)",
        "description": (
            "Pulls pending suppliers from TenderBase API and saves discovered contacts "
            "(no outreach sent)."
        ),
        "value": {"mode": "tenderbase", "max_pages": 1, "limit": 25},
    },
    "manual_input": {
        "summary": "Option 2: Manual Supplier Input (mode='input')",
        "description": "Scrape 1 or more manual suppliers without sending outreach.",
        "value": {
            "mode": "input",
            "suppliers": [
                {
                    "sup_id": "347287",
                    "name": "PDL MARINE LIMITED",
                    "address": "42 Flathouse Road, Portsmouth, PO1 4QJ, United Kingdom",
                }
            ],
        },
    },
}

_OUTREACH_EXAMPLES = {
    "full_scrape_job": {
        "summary": "Option 1: All Contacts in Scrape Job",
        "description": (
            "Sends email + LinkedIn sequentially for all pending contacts in the given "
            "scrape job_id."
        ),
        "value": {"job_id": "82fbc95c93da4e16bd89b5f9d8aecfa9", "outreach_limit": 25},
    },
    "single_supplier_filter": {
        "summary": "Option 2: Single Supplier Filter (job_id + sup_id)",
        "description": (
            "Sends outreach only to contacts belonging to sup_id inside that scrape job_id."
        ),
        "value": {"job_id": "82fbc95c93da4e16bd89b5f9d8aecfa9", "sup_id": "347287"},
    },
}


_PIPELINE_EXAMPLES = {
    "tenderbase_batch": {
        "summary": "Option 1: TenderBase Batch Mode (Default)",
        "description": (
            "Pulls pending unprocessed suppliers directly from TenderBase API, "
            "saves contacts, and sends outreach."
        ),
        "value": {"mode": "tenderbase", "max_pages": 1, "outreach_limit": 25},
    },
    "manual_input": {
        "summary": "Option 2: Manual Supplier Input (mode='input')",
        "description": (
            "Pass 1 or more suppliers manually. In live mode, sup_id must be a positive "
            "integer TenderBase supplierId."
        ),
        "value": {
            "mode": "input",
            "suppliers": [
                {
                    "sup_id": "347287",
                    "name": "PDL MARINE LIMITED",
                    "address": "42 Flathouse Road, Portsmouth, PO1 4QJ, United Kingdom",
                }
            ],
        },
    },
}

_SCRAPER_EXAMPLES = {
    "tenderbase_batch": {
        "summary": "Option 1: TenderBase Batch Mode (Default)",
        "description": (
            "Pulls pending suppliers from TenderBase API and saves discovered contacts "
            "(no outreach sent)."
        ),
        "value": {"mode": "tenderbase", "max_pages": 1, "limit": 25},
    },
    "manual_input": {
        "summary": "Option 2: Manual Supplier Input (mode='input')",
        "description": "Scrape 1 or more manual suppliers without sending outreach.",
        "value": {
            "mode": "input",
            "suppliers": [
                {
                    "sup_id": "347287",
                    "name": "PDL MARINE LIMITED",
                    "address": "42 Flathouse Road, Portsmouth, PO1 4QJ, United Kingdom",
                }
            ],
        },
    },
}

_OUTREACH_EXAMPLES = {
    "full_scrape_job": {
        "summary": "Option 1: All Contacts in Scrape Job",
        "description": (
            "Sends email + LinkedIn sequentially for all pending contacts in the given "
            "scrape job_id."
        ),
        "value": {"job_id": "82fbc95c93da4e16bd89b5f9d8aecfa9", "outreach_limit": 25},
    },
    "single_supplier_filter": {
        "summary": "Option 2: Single Supplier Filter (job_id + sup_id)",
        "description": (
            "Sends outreach only to contacts belonging to sup_id inside that scrape job_id."
        ),
        "value": {"job_id": "82fbc95c93da4e16bd89b5f9d8aecfa9", "sup_id": "347287"},
    },
}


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
    require_origin = make_origin_dependency(cfg)

    @router.get("/health")
    async def health() -> dict[str, object]:
        """Public health check reporting mock mode, active Gmail transport, and queue depth."""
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
        dependencies=[Depends(require_origin)],
    )
    async def run_supplier_pipeline(
        req: Annotated[
            FullPipelineRequest | None,
            Body(openapi_examples=_PIPELINE_EXAMPLES),
        ] = None,
    ) -> JobAcceptedResponse:
        """Queue Workflow 1 (scrape & save) followed by Workflow 2 (email + LinkedIn outreach).

        - **Two modes**: `tenderbase` (default / `auto` / `{}`) fetches pending suppliers from
          TenderBase; `input` runs on the manual `suppliers` array you provide.
        - **Default `dry_run`**: `false` (inherits `.env DRY_RUN`). Set `dry_run: true` to test
          without sending real emails or LinkedIn invites.
        - **Returns `202`**: Poll `GET /status/{job_id}` for progress and final status.
        """
        payload = (FullPipelineRequest() if req is None else req).to_pipeline_request()
        return _enqueue_job(cfg, worker, payload)

    @router.post(
        "/run-scraper",
        status_code=status.HTTP_202_ACCEPTED,
        response_model=JobAcceptedResponse,
        dependencies=[Depends(require_origin)],
    )
    async def run_scraper_only(
        req: Annotated[
            ScraperRequest | None,
            Body(openapi_examples=_SCRAPER_EXAMPLES),
        ] = None,
    ) -> JobAcceptedResponse:
        """Queue Workflow 1 only (discover decision-makers & save to TenderBase, no outreach).

        - **Two modes**: `tenderbase` (default / `auto` / `{}`) fetches pending suppliers from
          TenderBase; `input` scrapes the manual `suppliers` array you provide.
        - **Returns `202`**: Pass the returned `job_id` later to `POST /run-outreach` or poll
          `GET /status/{job_id}` to inspect discovered contacts.
        """
        payload = (ScraperRequest() if req is None else req).to_pipeline_request()
        return _enqueue_job(cfg, worker, payload)

    @router.post(
        "/run-outreach",
        status_code=status.HTTP_202_ACCEPTED,
        response_model=JobAcceptedResponse,
        dependencies=[Depends(require_origin)],
    )
    async def run_outreach_only(
        req: Annotated[
            OutreachRequest | None,
            Body(openapi_examples=_OUTREACH_EXAMPLES),
        ] = None,
    ) -> JobAcceptedResponse:
        """Queue Workflow 2 only (send email & LinkedIn invites for a prior `/run-scraper` job).

        - **Required in live mode**: `job_id` from a previous `/run-scraper` run.
        - **Optional filter**: `sup_id` restricts outreach to one supplier inside `job_id`.
        - **Default `dry_run`**: `false` (inherits `.env DRY_RUN`). Set `dry_run: true` to simulate
          without sending real messages.
        """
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
        dependencies=[Depends(require_origin)],
    )
    async def get_job_status(job_id: str) -> JobStatusResponse:
        """Poll progress, counts, usage tokens, and contacts for a queued or finished `job_id`.

        - **Statuses**: `queued`, `running`, `completed`, `stopped_rate_limit` (Unipile HTTP 422),
          or `failed`.
        - Requires a valid 32-char lowercase hex `job_id`.
        """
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
