"""HTTP routes for health, pipeline, scraper-only, supplier-connect-only, and status polling."""

from typing import Annotated

from fastapi import APIRouter, Body, Depends, HTTPException, status

from supplier_pipeline.api.auth import make_origin_dependency
from supplier_pipeline.core.config import Settings
from supplier_pipeline.core.models import (
    FullPipelineRequest,
    JobAcceptedResponse,
    JobStatusResponse,
    PipelineRequest,
    ScraperRequest,
    SupplierConnectRequest,
)
from supplier_pipeline.core.run_logger import create_run, find_sup_id_by_contact_id, get_run
from supplier_pipeline.pipeline.worker import PipelineWorker

_PIPELINE_EXAMPLES = {
    "tenderbase_batch": {
        "summary": "Option 1: TenderBase Batch Mode (Default)",
        "description": (
            "Pulls pending unprocessed suppliers directly from TenderBase API, "
            "saves contacts, and sends supplier connect messages."
        ),
        "value": {
            "mode": "tenderbase",
            "max_pages": 1,
            "supplier_limit": 10,
        },
    },
    "by_supplier_id": {
        "summary": "Option 2: Single Supplier ID (Auto Scrape + Connect)",
        "description": (
            "Fetches GET /api/supplier/{supplierId}. Scrapes only if isProcessed=0 and "
            "contacts=[], then sends supplier connect messages for pending contacts."
        ),
        "value": {"sup_id": "347287"},
    },
    "by_multiple_supplier_ids": {
        "summary": "Option 3: Multiple Supplier IDs (Auto Scrape + Connect)",
        "description": (
            "Fetches each supplier via GET /api/supplier/{supplierId}. Scrapes only unprocessed "
            "suppliers sequentially, then connects pending contacts in one job."
        ),
        "value": {"sup_id": ["347287", "347288"]},
    },
    "manual_input": {
        "summary": "Option 3: Manual Supplier Input (mode='input')",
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
            "(no supplier connect messages sent)."
        ),
        "value": {"mode": "tenderbase", "max_pages": 1, "supplier_limit": 25},
    },
    "by_supplier_id": {
        "summary": "Option 2: Single Supplier ID (Scrape If Unprocessed)",
        "description": (
            "Fetches GET /api/supplier/{supplierId} and scrapes only if isProcessed=0 and "
            "contacts=[]."
        ),
        "value": {"sup_id": "347287"},
    },
    "by_multiple_supplier_ids": {
        "summary": "Option 3: Multiple Supplier IDs (Scrape Unprocessed)",
        "description": (
            "Fetches each supplier via GET /api/supplier/{supplierId} and scrapes all "
            "unprocessed ones sequentially in one job."
        ),
        "value": {"sup_id": ["347287", "347288"]},
    },
    "manual_input": {
        "summary": "Option 3: Manual Supplier Input (mode='input')",
        "description": "Scrape 1 or more manual suppliers without sending supplier connect.",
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

_SUPPLIER_CONNECT_EXAMPLES = {
    "by_supplier_id": {
        "summary": "Option 1: By Supplier ID (Live TenderBase GET)",
        "description": (
            "Fetches all live contacts via GET /api/supplier/{supplierId} and sends "
            "supplier connect messages sequentially (no job_id needed)."
        ),
        "value": {"sup_id": "347287"},
    },
    "by_multiple_supplier_ids": {
        "summary": "Option 2: Multiple Supplier IDs",
        "description": (
            "Fetches each supplier via GET /api/supplier/{supplierId} and connects all pending "
            "contacts sequentially in one job."
        ),
        "value": {"sup_id": ["347287", "347288"]},
    },
    "by_supplier_and_contact_ids": {
        "summary": "Option 3: Supplier ID(s) + Contact ID(s)",
        "description": (
            "Fetches GET /api/supplier/{supplierId} and sends supplier connect only to the "
            "selected contact_id values."
        ),
        "value": {"sup_id": "347287", "contact_id": [1, 2]},
    },
    "by_supplier_and_contact_id": {
        "summary": "Option 4: By Supplier ID + Single Contact ID",
        "description": (
            "Fetches GET /api/supplier/{supplierId} and sends supplier connect only to the "
            "matching contactId."
        ),
        "value": {"sup_id": "347287", "contact_id": 42},
    },
    "by_contact_id_only": {
        "summary": "Option 5: By Contact ID Only",
        "description": (
            "Resolves sup_id from local scrape logs for contact_id, then fetches live contact "
            "data via GET /api/supplier/{sup_id}."
        ),
        "value": {"contact_id": 42},
    },
    "by_scrape_job_id": {
        "summary": "Option 6: By Scrape Job ID (Local / Job-Scoped)",
        "description": (
            "Sends email + LinkedIn sequentially for all pending contacts in the given "
            "scrape job_id."
        ),
        "value": {"job_id": "82fbc95c93da4e16bd89b5f9d8aecfa9"},
    },
}


def _validate_live_sup_id(sup_id: str | None) -> None:
    if sup_id is not None and (not sup_id.isdigit() or int(sup_id) <= 0):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="sup_id must be a positive integer TenderBase supplierId",
        )


def _enqueue_job(
    cfg: Settings,
    worker: PipelineWorker,
    payload: PipelineRequest,
    *,
    endpoint: str = "",
) -> JobAcceptedResponse:
    # Reject duplicates and full-queue spam before writing any run log file.
    duplicate_job_id = worker.find_in_flight_duplicate(payload)
    if duplicate_job_id is not None:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                f"A matching job is already running or queued (job_id={duplicate_job_id}). "
                "Poll GET /status/{job_id} or GET /live-status before submitting again."
            ),
        )
    if worker.queue_depth >= cfg.max_queued_jobs:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail=(
                f"Queue is full (max {cfg.max_queued_jobs} waiting jobs). "
                "Wait for active jobs to finish."
            ),
        )
    effective_dry_run = bool(payload.dry_run)
    run = create_run(
        cfg.run_logs_dir,
        resolved_mode=payload.resolve_mode(),
        dry_run=effective_dry_run,
        llm_model=cfg.llm_model,
        endpoint=endpoint,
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
        """Public health check reporting service status and queue depth."""
        return {
            "status": "ok",
            "queue_depth": worker.queue_depth,
        }

    @router.get(
        "/live-status",
        dependencies=[Depends(require_origin)],
    )
    async def live_status() -> dict[str, object]:
        """Read-only PII-free snapshot of the currently running job, waiting queue, and steps."""
        return worker.get_live_status()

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
        """Queue Workflow 1 (scrape & save) followed by Workflow 2 (supplier connect).

        - **Two modes**: `tenderbase` (default / `auto` / `{}`) fetches pending suppliers from
          TenderBase; `input` runs on the manual `suppliers` array you provide.
        - **Default `dry_run`**: `false`. Set `dry_run: true` to test
          without sending real emails or LinkedIn invites.
        - **Returns `202`**: Poll `GET /status/{job_id}` for progress and final status.
        """
        payload = (FullPipelineRequest() if req is None else req).to_pipeline_request()
        for sid in payload.effective_sup_ids():
            _validate_live_sup_id(sid)
        return _enqueue_job(cfg, worker, payload, endpoint="/run-supplier-pipeline")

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
        """Queue Workflow 1 only (discover decision-makers & save to TenderBase, no connect).

        - **Two modes**: `tenderbase` (default / `auto` / `{}`) fetches pending suppliers from
          TenderBase; `input` scrapes the manual `suppliers` array you provide.
        - **Returns `202`**: Pass `sup_id` (or `job_id`) later to `POST /run-supplier-connect`
          or poll `GET /status/{job_id}` to inspect discovered contacts.
        """
        payload = (ScraperRequest() if req is None else req).to_pipeline_request()
        for sid in payload.effective_sup_ids():
            _validate_live_sup_id(sid)
        return _enqueue_job(cfg, worker, payload, endpoint="/run-scraper")

    @router.post(
        "/run-supplier-connect",
        status_code=status.HTTP_202_ACCEPTED,
        response_model=JobAcceptedResponse,
        dependencies=[Depends(require_origin)],
    )
    async def run_supplier_connect_only(
        req: Annotated[
            SupplierConnectRequest | None,
            Body(openapi_examples=_SUPPLIER_CONNECT_EXAMPLES),
        ] = None,
    ) -> JobAcceptedResponse:
        """Queue Workflow 2 only (email & LinkedIn connect by `sup_id`, `contact_id`, or `job_id`).

        - **Live TenderBase**: pass `sup_id` (all contacts), `sup_id` + `contact_id` (one
          contact), or `contact_id` alone (resolved from local scrape logs when available).
        - **Optional `job_id`**: supported for local testing or job-scoped supplier connect.
        - **Default `dry_run`**: `false`. Set `dry_run: true` to simulate
          without sending real messages.
        """
        connect_req = SupplierConnectRequest() if req is None else req
        target_sup_ids = connect_req.effective_sup_ids()
        target_contact_ids = connect_req.effective_contact_ids()
        if connect_req.job_id is not None:
            try:
                source_run = get_run(cfg.run_logs_dir, connect_req.job_id)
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
            for sid in target_sup_ids:
                has_sup = any(
                    trace.sup_id == sid or any(c.sup_id == sid for c in trace.contacts)
                    for trace in source_run.supplier_traces
                )
                if not has_sup:
                    raise HTTPException(
                        status_code=status.HTTP_404_NOT_FOUND,
                        detail=f"sup_id '{sid}' not found in job {connect_req.job_id}",
                    )
            target_sup_set = set(target_sup_ids)
            for cid in target_contact_ids:
                has_contact = any(
                    c.contact_id == cid
                    for trace in source_run.supplier_traces
                    for c in trace.contacts
                    if not target_sup_set
                    or trace.sup_id in target_sup_set
                    or c.sup_id in target_sup_set
                )
                if not has_contact:
                    raise HTTPException(
                        status_code=status.HTTP_404_NOT_FOUND,
                        detail=(
                            f"contact_id {cid} not found in job {connect_req.job_id}"
                        ),
                    )
        else:
            if not target_sup_ids and not target_contact_ids:
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Provide sup_id, contact_id, or job_id for POST /run-supplier-connect.",
                )
            if not target_sup_ids and target_contact_ids:
                resolved_sup_ids: list[str] = []
                for cid in target_contact_ids:
                    resolved = find_sup_id_by_contact_id(cfg.run_logs_dir, cid)
                    if resolved is None:
                        raise HTTPException(
                            status_code=status.HTTP_404_NOT_FOUND,
                            detail=(
                                f"contact_id {cid} not found in local scrape logs; "
                                "pass sup_id alongside contact_id."
                            ),
                        )
                    if resolved not in resolved_sup_ids:
                        resolved_sup_ids.append(resolved)
                connect_req = connect_req.model_copy(update={"sup_id": resolved_sup_ids})
            for sid in connect_req.effective_sup_ids():
                _validate_live_sup_id(sid)
        return _enqueue_job(
            cfg,
            worker,
            connect_req.to_pipeline_request(),
            endpoint="/run-supplier-connect",
        )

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
