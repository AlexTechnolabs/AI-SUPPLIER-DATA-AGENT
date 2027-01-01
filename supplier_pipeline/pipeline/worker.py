"""Single-process asyncio.Queue sequential pipeline worker (no threads/locks)."""

import asyncio
import logging
import time
from collections import defaultdict
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, Literal

from supplier_pipeline.agent.scraper import scrape_supplier_decision_makers
from supplier_pipeline.clients.tenderbase import (
    TenderBaseClient,
    create_tenderbase_client,
)
from supplier_pipeline.core.config import Settings
from supplier_pipeline.core.models import (
    ContactRecord,
    DecisionMakerContact,
    JobStatusResponse,
    PipelineRequest,
    SupplierInput,
    SupplierRunTrace,
)
from supplier_pipeline.core.run_logger import (
    append_agent_trace,
    append_supplier_trace,
    find_sup_id_by_contact_id,
    get_run,
    update_run,
    utc_now_iso,
)
from supplier_pipeline.pipeline.supplier_connect import (
    SupplierConnectSummary,
    run_supplier_connect_for_contacts,
)

ScraperFn = Callable[
    [SupplierInput, Settings],
    Awaitable[tuple[list[DecisionMakerContact], SupplierRunTrace]],
]
SupplierConnectFn = Callable[..., Awaitable[SupplierConnectSummary]]
TenderBaseFactory = Callable[[Settings], TenderBaseClient]
ProgressFn = Callable[[dict[str, Any]], None]

_MAX_LIVE_EVENTS = 40
logger = logging.getLogger(__name__)


def _is_fatal_scrape_error(error: str | None) -> bool:
    """Return True on fatal LLM/Serper auth or billing errors that will fail every supplier."""
    if not error:
        return False
    lowered = error.lower()
    return any(
        marker in lowered
        for marker in (
            "status_code: 401",
            "status_code: 402",
            "status_code: 403",
            "in_flight_budget_exhausted",
            "insufficient credits",
            "invalid api key",
            "key expired",
            "serper fatal error",
        )
    )


def _build_scrape_log(run: JobStatusResponse, trace: SupplierRunTrace) -> dict[str, Any]:
    """Map run metadata and a supplier trace to TenderBase's Endpoint 22 scrapeLog payload."""
    return {
        "jobId": run.job_id,
        "endpoint": run.endpoint,
        "resolvedMode": run.resolved_mode,
        "dryRun": run.dry_run,
        "llmModel": run.llm_model,
        "inputTokens": trace.usage.input_tokens,
        "outputTokens": trace.usage.output_tokens,
        "totalTokens": trace.usage.total_tokens,
        "requests": trace.usage.requests,
        "toolCalls": trace.usage.tool_calls,
        "serperCreditsUsed": trace.serper_credits_used,
        "contactsKept": trace.contacts_kept,
        "contactsFilteredHr": trace.contacts_filtered_hr,
        "contactsFilteredGenericEmail": trace.contacts_filtered_generic_email,
        "durationSec": trace.duration_sec,
        "queriesRun": list(trace.queries_run),
        "urlsScraped": list(trace.urls_scraped),
        "contactIds": [c.contact_id for c in trace.contacts if c.contact_id is not None],
        "connectResults": list(trace.supplier_connect_results),
        "error": trace.error,
    }


def _job_mode_label(req: PipelineRequest) -> str:
    if req.run_scrape and req.run_supplier_connect:
        return "full"
    return "scraper" if req.run_scrape else "connect"


def _request_signature(req: PipelineRequest) -> tuple[Any, ...]:
    """Return a normalized deduplication key for anti-spam in-flight job checks."""
    label = _job_mode_label(req)
    target_sups = tuple(sorted(req.effective_sup_ids()))
    target_contacts = tuple(sorted(req.effective_contact_ids()))
    if req.source_job_id:
        return ("job", label, req.source_job_id, target_sups, target_contacts)
    if target_sups or target_contacts:
        return ("target", label, target_sups, target_contacts)
    if req.suppliers:
        targets = tuple(
            sorted((s.sup_id.strip() or s.name.strip().lower()) for s in req.suppliers)
        )
        return ("input", label, targets)
    return ("batch", label)


def _emit(on_progress: ProgressFn | None, event: dict[str, Any]) -> None:
    if on_progress is not None:
        on_progress(event)


def _initial_live_state() -> dict[str, Any]:
    return {
        "state": "idle",
        "active_job_id": None,
        "mode": None,
        "dry_run": False,
        "phase": "idle",
        "phase_index": -1,
        "active_station": None,
        "bubble_station": "research",
        "bubble_text": "Waiting for job",
        "headline": "Idle. Waiting for a pipeline request on the server.",
        "queue_depth": 0,
        "queued_jobs": [],
        "counts": {
            "total_suppliers": 0,
            "queued_suppliers": 0,
            "researched": 0,
            "saved": 0,
            "connected": 0,
            "api_calls": 0,
        },
        "suppliers": [],
        "recent_events": [],
        "updated_at": utc_now_iso(),
    }


async def _collect_suppliers(
    req: PipelineRequest,
    tenderbase: TenderBaseClient,
    settings: Settings,
) -> tuple[list[SupplierInput], int]:
    if req.resolve_mode() == "input":
        normalized = [
            sup.model_copy(update={"sup_id": sup.sup_id or f"INPUT-{idx}"})
            for idx, sup in enumerate(req.suppliers or [], start=1)
        ]
        return normalized, 0

    target_limit = (
        req.supplier_limit
        if req.supplier_limit is not None
        else (
            req.supplier_connect_limit
            if req.supplier_connect_limit is not None
            else 25
        )
    )
    collected: list[SupplierInput] = []
    pages_fetched = 0
    for page in range(1, req.max_pages + 1):
        remaining = target_limit - len(collected)
        if remaining <= 0:
            break
        page_size = min(settings.tenderbase_page_size, remaining)
        batch, has_more = await tenderbase.fetch_pending_suppliers(
            page,
            page_size,
        )
        pages_fetched += 1
        collected.extend(batch)
        if not has_more or len(collected) >= target_limit:
            break
    return collected[:target_limit], pages_fetched


async def _collect_supplier_connect_items(
    req: PipelineRequest,
    tenderbase: TenderBaseClient,
    settings: Settings,
) -> list[tuple[SupplierInput, ContactRecord]]:
    target_sup_ids = req.effective_sup_ids()
    target_sup_set = set(target_sup_ids)
    target_contact_ids = req.effective_contact_ids()
    target_contact_set = set(target_contact_ids)

    if req.source_job_id:
        source_run = get_run(settings.run_logs_dir, req.source_job_id)
        if source_run is None:
            raise FileNotFoundError(f"Source scrape run not found: {req.source_job_id}")
        items: list[tuple[SupplierInput, ContactRecord]] = []
        for trace in source_run.supplier_traces:
            sup = SupplierInput(sup_id=trace.sup_id, name=trace.supplier_name)
            for contact in trace.contacts:
                if (
                    target_sup_set
                    and trace.sup_id not in target_sup_set
                    and contact.sup_id not in target_sup_set
                ):
                    continue
                if target_contact_set and contact.contact_id not in target_contact_set:
                    continue
                items.append((sup, contact))
        return items

    resolved_sup_ids = list(target_sup_ids)
    if not resolved_sup_ids and target_contact_ids:
        for cid in target_contact_ids:
            resolved_sup = find_sup_id_by_contact_id(settings.run_logs_dir, cid)
            if not resolved_sup:
                raise ValueError(
                    f"contact_id {cid} not found in local scrape logs; "
                    "pass sup_id or sup_ids alongside contact_id/contact_ids"
                )
            if resolved_sup not in resolved_sup_ids:
                resolved_sup_ids.append(resolved_sup)

    if resolved_sup_ids:
        items = []
        for sid in resolved_sup_ids:
            sup, contacts = await tenderbase.fetch_supplier_with_contacts(sid)
            items.extend((sup, c) for c in contacts)
        if target_contact_set:
            items = [(sup, c) for sup, c in items if c.contact_id in target_contact_set]
            found_ids = {c.contact_id for _, c in items}
            missing = [cid for cid in target_contact_ids if cid not in found_ids]
            if missing:
                raise ValueError(
                    f"contact_id(s) {missing} not found on supplier(s) {resolved_sup_ids}"
                )
        return items

    raise ValueError(
        "sup_id/sup_ids, contact_id/contact_ids, or job_id is required for "
        "supplier-connect-only mode with live TenderBase API"
    )


def _contact_sync_key(contact: ContactRecord) -> tuple[str, str, str, str]:
    return (
        contact.sup_id,
        contact.contact_person_name.strip().lower(),
        (contact.email or "").strip().lower(),
        (contact.linkedin or "").strip().lower(),
    )


def _sync_source_run_contacts(
    run_logs_dir: Path,
    source_job_id: str,
    updated_contacts: list[ContactRecord],
) -> None:
    """Persist supplier connect Sent/Skipped/Failed statuses back onto the source run log."""
    source_run = get_run(run_logs_dir, source_job_id)
    if source_run is None or not updated_contacts:
        return
    by_key = {_contact_sync_key(c): c for c in updated_contacts}
    new_traces = [
        trace.model_copy(
            update={
                "contacts": [
                    by_key.get(_contact_sync_key(c), c) for c in trace.contacts
                ]
            }
        )
        for trace in source_run.supplier_traces
    ]
    update_run(run_logs_dir, source_job_id, supplier_traces=new_traces)


async def execute_pipeline_job(
    job_id: str,
    req: PipelineRequest,
    settings: Settings,
    *,
    tenderbase: TenderBaseClient | None = None,
    scraper_fn: ScraperFn | None = None,
    supplier_connect_fn: SupplierConnectFn | None = None,
    on_progress: ProgressFn | None = None,
) -> JobStatusResponse:
    """Execute Workflow 1 (scrape + save) and/or Workflow 2 (supplier connect) for one job."""
    tb = create_tenderbase_client(settings) if tenderbase is None else tenderbase
    scrape = scrape_supplier_decision_makers if scraper_fn is None else scraper_fn
    supplier_connect = (
        run_supplier_connect_for_contacts if supplier_connect_fn is None else supplier_connect_fn
    )
    effective_dry_run = bool(req.dry_run)

    run_meta = update_run(
        settings.run_logs_dir,
        job_id,
        status="running",
        started_at=utc_now_iso(),
    )
    _emit(
        on_progress,
        {
            "event": "job_started",
            "job_id": job_id,
            "mode": _job_mode_label(req),
            "dry_run": effective_dry_run,
        },
    )

    try:
        connect_items: list[tuple[SupplierInput, ContactRecord]] = []
        pages_fetched = 0
        suppliers_scraped = 0
        contacts_saved = 0
        llm_halt_error: str | None = None

        if req.run_scrape:
            target_sup_ids = req.effective_sup_ids()
            if target_sup_ids and not req.suppliers:
                suppliers = []
                pages_fetched = 0
                for sid in target_sup_ids:
                    sup, existing_contacts = await tb.fetch_supplier_with_contacts(sid)
                    if sup.is_processed == 0 and not existing_contacts:
                        suppliers.append(sup)
                    else:
                        # Skip scraping when already processed or contacts exist (no duplicates).
                        existing_trace = SupplierRunTrace(
                            sup_id=sup.sup_id,
                            supplier_name=sup.name,
                            contacts_kept=len(existing_contacts),
                            contacts=existing_contacts,
                        )
                        append_supplier_trace(settings.run_logs_dir, job_id, existing_trace)
                        connect_items.extend((sup, c) for c in existing_contacts)
            else:
                suppliers, pages_fetched = await _collect_suppliers(req, tb, settings)
            loaded_suppliers: list[SupplierInput] = list(suppliers)
            seen_loaded_ids = {s.sup_id for s in loaded_suppliers}
            for sup, _ in connect_items:
                if sup.sup_id not in seen_loaded_ids:
                    seen_loaded_ids.add(sup.sup_id)
                    loaded_suppliers.append(sup)
            _emit(
                on_progress,
                {
                    "event": "suppliers_loaded",
                    "mode": req.resolve_mode(),
                    "suppliers": [
                        {"index": idx, "sup_id": s.sup_id, "name": s.name, "stage": "queued"}
                        for idx, s in enumerate(loaded_suppliers, start=1)
                    ],
                },
            )
            for supplier in suppliers:
                _emit(
                    on_progress,
                    {
                        "event": "scrape_start",
                        "sup_id": supplier.sup_id,
                        "name": supplier.name,
                    },
                )
                agent_trace_entries: list[dict[str, Any]] = []
                scrape_t0 = time.perf_counter()
                try:
                    if scraper_fn is None:
                        contacts, trace = await scrape_supplier_decision_makers(
                            supplier,
                            settings,
                            agent_trace_out=agent_trace_entries,
                        )
                    else:
                        contacts, trace = await scrape(supplier, settings)
                except Exception as exc:
                    contacts = []
                    trace = SupplierRunTrace(
                        sup_id=supplier.sup_id,
                        supplier_name=supplier.name,
                        error=str(exc),
                    )
                duration_sec = round(time.perf_counter() - scrape_t0, 2)
                trace = trace.model_copy(update={"duration_sec": duration_sec})
                if agent_trace_entries:
                    append_agent_trace(
                        settings.run_logs_dir,
                        job_id,
                        llm_model=settings.llm_model,
                        entry=agent_trace_entries[-1],
                    )
                suppliers_scraped += 1

                saved_for_supplier: list[ContactRecord] = []
                try:
                    for dm in contacts:
                        saved = await tb.upsert_supplier_contact(
                            ContactRecord(
                                sup_id=supplier.sup_id,
                                contact_person_name=dm.contact_person_name,
                                designation=dm.designation,
                                email=dm.email,
                                linkedin=dm.linkedin,
                                phone_no=dm.phone_no,
                            )
                        )
                        contacts_saved += 1
                        saved_for_supplier.append(saved)
                        # Keep stored ContactRecord so supplier connect sees prior statuses.
                        connect_items.append((supplier, saved))

                    trace = trace.model_copy(update={"contacts": saved_for_supplier})
                    if supplier.sup_id.isdigit() and int(supplier.sup_id) > 0:
                        if trace.error is None:
                            processed_code: Literal[1, 2] = 1 if saved_for_supplier else 2
                            await tb.mark_supplier_processed(
                                supplier.sup_id,
                                processed_code,
                                scrape_log=_build_scrape_log(run_meta, trace),
                            )
                        else:
                            # Keep isProcessed=0 on scrape error so TenderBase retries later.
                            try:
                                await tb.mark_supplier_processed(
                                    supplier.sup_id,
                                    None,
                                    scrape_log=_build_scrape_log(run_meta, trace),
                                )
                            except Exception as log_exc:
                                logger.warning(
                                    "Failed to save error scrapeLog for supplier %s (job %s): %s",
                                    supplier.sup_id,
                                    job_id,
                                    log_exc,
                                )
                except Exception as save_exc:
                    err_msg = (
                        f"{trace.error}; {save_exc}" if trace.error else str(save_exc)
                    )
                    failed_trace = trace.model_copy(
                        update={"contacts": saved_for_supplier, "error": err_msg}
                    )
                    append_supplier_trace(settings.run_logs_dir, job_id, failed_trace)
                    update_run(
                        settings.run_logs_dir,
                        job_id,
                        pages_fetched=pages_fetched,
                        suppliers_scraped=suppliers_scraped,
                        contacts_saved=contacts_saved,
                    )
                    raise

                append_supplier_trace(settings.run_logs_dir, job_id, trace)
                _emit(
                    on_progress,
                    {
                        "event": "scrape_done",
                        "sup_id": supplier.sup_id,
                        "name": supplier.name,
                        "saved_contacts": len(saved_for_supplier),
                        "had_error": trace.error is not None,
                        "run_connect": req.run_supplier_connect,
                    },
                )
                update_run(
                    settings.run_logs_dir,
                    job_id,
                    pages_fetched=pages_fetched,
                    suppliers_scraped=suppliers_scraped,
                    contacts_saved=contacts_saved,
                )
                if _is_fatal_scrape_error(trace.error):
                    llm_halt_error = trace.error
                    break
        elif req.run_supplier_connect:
            connect_items = await _collect_supplier_connect_items(req, tb, settings)
            seen_sup: dict[str, str] = {}
            for sup, _ in connect_items:
                seen_sup.setdefault(sup.sup_id, sup.name)
            _emit(
                on_progress,
                {
                    "event": "suppliers_loaded",
                    "mode": "connect",
                    "suppliers": [
                        {"index": idx, "sup_id": sid, "name": sname, "stage": "queued"}
                        for idx, (sid, sname) in enumerate(seen_sup.items(), start=1)
                    ],
                },
            )

        if llm_halt_error is not None:
            _emit(
                on_progress,
                {"event": "job_finished", "job_id": job_id, "status": "failed"},
            )
            return update_run(
                settings.run_logs_dir,
                job_id,
                status="failed",
                last_error=llm_halt_error,
                finished_at=utc_now_iso(),
                pages_fetched=pages_fetched,
                suppliers_scraped=suppliers_scraped,
                contacts_saved=contacts_saved,
            )

        if req.run_supplier_connect and connect_items:
            if supplier_connect_fn is None:
                summary = await supplier_connect(
                    connect_items,
                    tb,
                    settings,
                    dry_run=effective_dry_run,
                    limit=req.supplier_connect_limit,
                    on_event=on_progress,
                )
            else:
                summary = await supplier_connect(
                    connect_items,
                    tb,
                    settings,
                    dry_run=effective_dry_run,
                    limit=req.supplier_connect_limit,
                )
            if req.source_job_id and not effective_dry_run and summary.updated_contacts:
                _sync_source_run_contacts(
                    settings.run_logs_dir,
                    req.source_job_id,
                    summary.updated_contacts,
                )
            by_sup: dict[str, list[dict[str, str]]] = defaultdict(list)
            for res in summary.results:
                by_sup[res["sup_id"]].append(res)

            current_run = get_run(settings.run_logs_dir, job_id)
            assert current_run is not None
            if current_run.supplier_traces:
                updated_traces = [
                    trace.model_copy(
                        update={
                            "supplier_connect_results": by_sup.get(
                                trace.sup_id, trace.supplier_connect_results
                            )
                        }
                    )
                    for trace in current_run.supplier_traces
                ]
            else:
                sup_names: dict[str, str] = {}
                sup_contacts: dict[str, list[ContactRecord]] = defaultdict(list)
                for sup, contact in connect_items:
                    sup_names.setdefault(sup.sup_id, sup.name)
                    sup_contacts[sup.sup_id].append(contact)
                updated_traces = [
                    SupplierRunTrace(
                        sup_id=sup_id,
                        supplier_name=sup_names[sup_id],
                        contacts_kept=len(contacts_list),
                        contacts=contacts_list,
                        supplier_connect_results=by_sup.get(sup_id, []),
                    )
                    for sup_id, contacts_list in sup_contacts.items()
                ]
            for trace in updated_traces:
                if (
                    trace.supplier_connect_results
                    and trace.sup_id.isdigit()
                    and int(trace.sup_id) > 0
                ):
                    try:
                        # Omit isProcessed so ClickHouse merges by (supplierId, jobId).
                        await tb.mark_supplier_processed(
                            trace.sup_id,
                            None,
                            scrape_log=_build_scrape_log(current_run, trace),
                        )
                    except Exception as log_exc:
                        logger.warning(
                            "Failed to save connect scrapeLog for supplier %s (job %s): %s",
                            trace.sup_id,
                            job_id,
                            log_exc,
                        )
            final_status = "stopped_rate_limit" if summary.stopped_rate_limit else "completed"
            _emit(
                on_progress,
                {
                    "event": "job_finished",
                    "job_id": job_id,
                    "status": final_status,
                },
            )
            return update_run(
                settings.run_logs_dir,
                job_id,
                status=final_status,
                finished_at=utc_now_iso(),
                pages_fetched=pages_fetched,
                suppliers_scraped=suppliers_scraped,
                contacts_saved=contacts_saved,
                emails_sent=summary.emails_sent,
                linkedin_sent=summary.linkedin_sent,
                skipped_count=summary.skipped_count,
                failed_count=summary.failed_count,
                supplier_traces=updated_traces,
                last_error=summary.last_error,
            )

        _emit(
            on_progress,
            {"event": "job_finished", "job_id": job_id, "status": "completed"},
        )
        return update_run(
            settings.run_logs_dir,
            job_id,
            status="completed",
            finished_at=utc_now_iso(),
            pages_fetched=pages_fetched,
            suppliers_scraped=suppliers_scraped,
            contacts_saved=contacts_saved,
        )
    except asyncio.CancelledError:
        raise
    except Exception as exc:
        _emit(
            on_progress,
            {"event": "job_finished", "job_id": job_id, "status": "failed"},
        )
        return update_run(
            settings.run_logs_dir,
            job_id,
            status="failed",
            last_error=str(exc),
            finished_at=utc_now_iso(),
        )


class PipelineWorker:
    """Single sequential asyncio.Queue consumer ensuring zero parallel LinkedIn invites."""

    def __init__(
        self,
        settings: Settings,
        *,
        tenderbase_factory: TenderBaseFactory | None = None,
        scraper_fn: ScraperFn | None = None,
        supplier_connect_fn: SupplierConnectFn | None = None,
    ) -> None:
        self._settings = settings
        self._tenderbase_factory = (
            create_tenderbase_client if tenderbase_factory is None else tenderbase_factory
        )
        self._scraper_fn = scraper_fn
        self._supplier_connect_fn = supplier_connect_fn
        self._queue: asyncio.Queue[tuple[str, PipelineRequest]] = asyncio.Queue()
        self._task: asyncio.Task[None] | None = None
        self._queued_jobs: list[dict[str, Any]] = []
        self._in_flight_signatures: dict[str, tuple[Any, ...]] = {}
        self._event_seq = 0
        self._live: dict[str, Any] = _initial_live_state()

    @property
    def queue_depth(self) -> int:
        """Return number of jobs currently waiting in the in-process queue."""
        return self._queue.qsize()

    def get_live_status(self) -> dict[str, Any]:
        """Return a PII-free snapshot of the active job, waiting queue, and supplier progress."""
        return {
            **self._live,
            "queue_depth": self._queue.qsize(),
            "queued_jobs": [dict(j) for j in self._queued_jobs],
            "counts": dict(self._live["counts"]),
            "suppliers": [dict(s) for s in self._live["suppliers"]],
            "recent_events": [dict(e) for e in self._live["recent_events"]],
        }

    def _record_event(
        self, method: str, path: str, status_code: int, meaning: str, *, error: bool = False
    ) -> None:
        self._event_seq += 1
        events: list[dict[str, Any]] = self._live["recent_events"]
        events.insert(
            0,
            {
                "seq": self._event_seq,
                "method": method,
                "path": path,
                "status": status_code,
                "error": error,
                "meaning": meaning,
            },
        )
        if len(events) > _MAX_LIVE_EVENTS:
            del events[_MAX_LIVE_EVENTS:]
        self._live["counts"]["api_calls"] = self._event_seq

    def _set_supplier_stage(self, sup_id: str, stage: str) -> dict[str, Any] | None:
        for sup in self._live["suppliers"]:
            if sup["sup_id"] == sup_id:
                sup["stage"] = stage
                return sup
        return None

    def _recount_queued(self) -> None:
        self._live["counts"]["queued_suppliers"] = sum(
            1 for s in self._live["suppliers"] if s["stage"] == "queued"
        )

    def _on_progress(self, payload: dict[str, Any]) -> None:
        # Strict PII-free live state updates: never store emails, phones, LinkedIn URLs, or names.
        ev = payload.get("event")
        now = utc_now_iso()
        self._live["updated_at"] = now

        if ev == "job_started":
            mode = payload["mode"]
            route = (
                "/run-scraper"
                if mode == "scraper"
                else "/run-supplier-connect"
                if mode == "connect"
                else "/run-supplier-pipeline"
            )
            self._event_seq = 0
            self._live = _initial_live_state()
            self._live.update(
                {
                    "state": "running",
                    "active_job_id": payload["job_id"],
                    "mode": mode,
                    "dry_run": bool(payload.get("dry_run", False)),
                    "phase": "queue",
                    "phase_index": 0,
                    "active_station": "api",
                    "bubble_station": "api",
                    "bubble_text": "Job started (202)",
                    "headline": f"Job {payload['job_id'][:8]} started from the sequential queue.",
                    "updated_at": now,
                }
            )
            self._record_event("POST", route, 202, f"Started {mode} job in sequential queue")
        elif ev == "suppliers_loaded":
            sups = [dict(s) for s in payload.get("suppliers", [])]
            count = len(sups)
            self._live["suppliers"] = sups
            self._live["counts"]["total_suppliers"] = count
            self._live["counts"]["queued_suppliers"] = count
            self._live["bubble_text"] = f"Queued {count} supplier(s)"
            self._live["headline"] = (
                f"Loaded {count} supplier(s) into the batch. Processing one by one."
            )
            source_mode = payload.get("mode", "tenderbase")
            if source_mode == "connect":
                self._record_event(
                    "GET", "/api/supplier/{id}", 200, f"Loaded {count} supplier(s) for connect"
                )
            elif source_mode == "input":
                self._record_event(
                    "INPUT", "suppliers[]", 200, f"Received {count} manual supplier(s)"
                )
            else:
                self._record_event(
                    "GET",
                    f"/api/suppliers?perPage={count}",
                    200,
                    f"Fetched {count} pending supplier(s) from TenderBase",
                )
        elif ev == "scrape_start":
            sup_id = payload["sup_id"]
            sup = self._set_supplier_stage(sup_id, "researching")
            idx_label = f"#{sup['index']}" if sup else sup_id
            total = self._live["counts"]["total_suppliers"]
            self._recount_queued()
            self._live.update(
                {
                    "phase": "research",
                    "phase_index": 1,
                    "active_station": "research",
                    "bubble_station": "research",
                    "bubble_text": f"{idx_label} Researching",
                    "headline": f"AI Research ({idx_label} of {total}): {payload['name']}",
                }
            )
            self._record_event(
                "POST", "serper + jina", 200, f"Researching supplier {idx_label}"
            )
        elif ev == "scrape_done":
            sup_id = payload["sup_id"]
            had_error = bool(payload.get("had_error"))
            saved_n = int(payload.get("saved_contacts", 0))
            run_connect = bool(payload.get("run_connect"))
            next_stage = "halted" if had_error else ("saved" if run_connect else "completed")
            sup = self._set_supplier_stage(sup_id, next_stage)
            idx_label = f"#{sup['index']}" if sup else sup_id
            self._recount_queued()
            self._live["counts"]["researched"] += 1
            self._live["counts"]["saved"] += saved_n
            self._live.update(
                {
                    "active_station": "db",
                    "bubble_station": "db",
                    "bubble_text": f"{idx_label} Saved ({saved_n})",
                    "headline": (
                        f"Supplier {idx_label} saved {saved_n} contact record(s) to TenderBase."
                    ),
                }
            )
            if saved_n > 0:
                self._record_event(
                    "POST",
                    "/api/supplier/contacts",
                    201,
                    f"Saved {saved_n} contact record(s) for {idx_label}",
                )
            if not had_error:
                code = 1 if saved_n > 0 else 2
                self._record_event(
                    "PUT",
                    f"/api/supplier/{sup_id}",
                    200,
                    f"Marked supplier {idx_label} isProcessed={code}",
                )
        elif ev == "connect_template":
            sup_id = payload["sup_id"]
            sup = self._set_supplier_stage(sup_id, "connecting")
            idx_label = f"#{sup['index']}" if sup else sup_id
            self._live.update(
                {
                    "phase": "connect",
                    "phase_index": 2,
                    "active_station": "connect",
                    "bubble_station": "connect",
                    "bubble_text": f"{idx_label} Templates",
                    "headline": f"Supplier Connect ({idx_label}): fetching templates (0 AI calls).",
                }
            )
            self._record_event(
                "POST", "/api/templates", 200, f"Fetched message templates for {idx_label}"
            )
        elif ev == "connect_email":
            sup_id = payload["sup_id"]
            sup = self._set_supplier_stage(sup_id, "connecting")
            idx_label = f"#{sup['index']}" if sup else sup_id
            status_val = str(payload.get("status", ""))
            is_err = status_val.startswith("failed")
            if status_val == "sent":
                self._live["counts"]["connected"] += 1
            self._live["bubble_text"] = f"{idx_label} Email: {status_val[:12]}"
            self._record_event(
                "POST",
                "gmail",
                500 if is_err else 200,
                f"Email {status_val} for {idx_label}",
                error=is_err,
            )
        elif ev == "connect_linkedin":
            sup_id = payload["sup_id"]
            status_val = str(payload.get("status", ""))
            rate_limited = bool(payload.get("rate_limited"))
            is_err = rate_limited or status_val.startswith("failed")
            next_stage = "halted" if rate_limited else "completed"
            sup = self._set_supplier_stage(sup_id, next_stage)
            idx_label = f"#{sup['index']}" if sup else sup_id
            if status_val == "sent":
                self._live["counts"]["connected"] += 1
            self._live.update(
                {
                    "active_station": "connect" if rate_limited else "db",
                    "bubble_station": "connect" if rate_limited else "db",
                    "bubble_text": "422 Halt!" if rate_limited else f"{idx_label} LinkedIn",
                }
            )
            self._record_event(
                "POST",
                "unipile /users/invite",
                422 if rate_limited else (500 if is_err else 200),
                f"LinkedIn {status_val} for {idx_label}",
                error=is_err,
            )
        elif ev == "connect_cooldown":
            delay_sec = payload.get("delay_sec", 0)
            self._live.update(
                {
                    "phase": "cooldown",
                    "phase_index": 2,
                    "active_station": "connect",
                    "bubble_station": "connect",
                    "bubble_text": f"Wait {delay_sec}s",
                    "headline": f"Safety pause ({delay_sec}s) before the next LinkedIn invite.",
                }
            )
            self._record_event(
                "WAIT", "safety-jitter", 200, f"Paused {delay_sec}s between LinkedIn invites"
            )
        elif ev == "job_finished":
            final_status = str(payload.get("status", "completed"))
            halted = final_status in {"stopped_rate_limit", "failed"}
            self._live.update(
                {
                    "state": final_status,
                    "active_job_id": None,
                    "phase": "halted" if halted else "completed",
                    "phase_index": 3,
                    "active_station": "connect" if halted else "db",
                    "bubble_station": "connect" if halted else "db",
                    "bubble_text": final_status,
                    "headline": f"Job {payload['job_id'][:8]} finished: {final_status}.",
                }
            )
            final_http = (
                422
                if final_status == "stopped_rate_limit"
                else (500 if final_status == "failed" else 200)
            )
            self._record_event(
                "GET",
                f"/status/{payload['job_id'][:8]}…",
                final_http,
                f"Final status: {final_status}",
                error=halted,
            )

    def find_in_flight_duplicate(self, req: PipelineRequest) -> str | None:
        """Return matching running/queued job_id if an equivalent request is already active."""
        sig = _request_signature(req)
        for active_job_id, active_sig in self._in_flight_signatures.items():
            if active_sig == sig:
                return active_job_id
        return None

    def enqueue(self, job_id: str, req: PipelineRequest) -> None:
        """Push a validated job onto the sequential FIFO queue."""
        self._in_flight_signatures[job_id] = _request_signature(req)
        self._queued_jobs.append(
            {
                "job_id": job_id,
                "mode": _job_mode_label(req),
                "supplier_limit": req.supplier_limit,
                "queued_at": utc_now_iso(),
            }
        )
        self._queue.put_nowait((job_id, req))

    def start(self) -> None:
        """Start the background consumer task inside FastAPI's event loop."""
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._consume_loop())

    async def stop(self) -> None:
        """Cancel and await the background consumer task cleanly on shutdown."""
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    async def _consume_loop(self) -> None:
        while True:
            job_id, req = await self._queue.get()
            self._queued_jobs = [j for j in self._queued_jobs if j["job_id"] != job_id]
            try:
                tb = self._tenderbase_factory(self._settings)
                await execute_pipeline_job(
                    job_id,
                    req,
                    self._settings,
                    tenderbase=tb,
                    scraper_fn=self._scraper_fn,
                    supplier_connect_fn=self._supplier_connect_fn,
                    on_progress=self._on_progress,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                self._on_progress({"event": "job_finished", "job_id": job_id, "status": "failed"})
                # Keep the worker loop alive and mark pre-execution failures as failed.
                update_run(
                    self._settings.run_logs_dir,
                    job_id,
                    status="failed",
                    last_error=str(exc),
                    finished_at=utc_now_iso(),
                )
            finally:
                self._in_flight_signatures.pop(job_id, None)
                self._queue.task_done()

