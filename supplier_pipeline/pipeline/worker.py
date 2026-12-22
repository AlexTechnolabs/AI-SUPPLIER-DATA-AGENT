"""Single-process asyncio.Queue sequential pipeline worker (no threads/locks)."""

import asyncio
import time
from collections import defaultdict
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, Literal

from supplier_pipeline.agent.scraper import scrape_supplier_decision_makers
from supplier_pipeline.clients.tenderbase import (
    LocalTenderBaseClient,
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
from supplier_pipeline.core.observability import get_tracer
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
        req.supplier_limit if req.supplier_limit is not None else req.supplier_connect_limit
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
    if req.source_job_id:
        source_run = get_run(settings.run_logs_dir, req.source_job_id)
        if source_run is None:
            raise FileNotFoundError(f"Source scrape run not found: {req.source_job_id}")
        items: list[tuple[SupplierInput, ContactRecord]] = []
        for trace in source_run.supplier_traces:
            sup = SupplierInput(sup_id=trace.sup_id, name=trace.supplier_name)
            for contact in trace.contacts:
                if req.sup_id and trace.sup_id != req.sup_id and contact.sup_id != req.sup_id:
                    continue
                if req.contact_id is not None and contact.contact_id != req.contact_id:
                    continue
                items.append((sup, contact))
        return items

    if req.sup_id:
        sup, contacts = await tenderbase.fetch_supplier_with_contacts(req.sup_id)
        if req.contact_id is not None:
            contacts = [c for c in contacts if c.contact_id == req.contact_id]
            if not contacts:
                raise ValueError(
                    f"contact_id {req.contact_id} not found on supplier {req.sup_id}"
                )
        return [(sup, c) for c in contacts]

    if req.contact_id is not None:
        resolved_sup = find_sup_id_by_contact_id(settings.run_logs_dir, req.contact_id)
        if resolved_sup:
            sup, contacts = await tenderbase.fetch_supplier_with_contacts(resolved_sup)
            matched = [c for c in contacts if c.contact_id == req.contact_id]
            if not matched:
                raise ValueError(
                    f"contact_id {req.contact_id} not found on supplier {resolved_sup}"
                )
            return [(sup, c) for c in matched]
        if isinstance(tenderbase, LocalTenderBaseClient):
            matched_local = [
                (sup, c)
                for sup, c in tenderbase.list_pending_supplier_connect_contacts()
                if c.contact_id == req.contact_id
            ]
            if not matched_local:
                raise ValueError(f"contact_id {req.contact_id} not found")
            return matched_local
        raise ValueError(
            f"contact_id {req.contact_id} not found in local scrape logs; "
            "pass sup_id alongside contact_id"
        )

    if isinstance(tenderbase, LocalTenderBaseClient):
        return tenderbase.list_pending_supplier_connect_contacts()

    raise ValueError(
        "sup_id, contact_id, or job_id is required for supplier-connect-only mode "
        "with live TenderBase API"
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
) -> JobStatusResponse:
    """Execute Workflow 1 (scrape + save) and/or Workflow 2 (supplier connect) for one job."""
    tb = create_tenderbase_client(settings) if tenderbase is None else tenderbase
    scrape = scrape_supplier_decision_makers if scraper_fn is None else scraper_fn
    supplier_connect = (
        run_supplier_connect_for_contacts if supplier_connect_fn is None else supplier_connect_fn
    )
    effective_dry_run = settings.dry_run if req.dry_run is None else req.dry_run

    update_run(
        settings.run_logs_dir,
        job_id,
        status="running",
        started_at=utc_now_iso(),
    )

    tracer = get_tracer("supplier_pipeline.worker")
    with tracer.start_as_current_span(
        "pipeline.job",
        attributes={
            "job.id": job_id,
            "pipeline.mode": req.resolve_mode(),
            "pipeline.run_scrape": req.run_scrape,
            "pipeline.run_supplier_connect": req.run_supplier_connect,
            "pipeline.dry_run": effective_dry_run,
        },
    ) as job_span:
        try:
            connect_items: list[tuple[SupplierInput, ContactRecord]] = []
            pages_fetched = 0
            suppliers_scraped = 0
            contacts_saved = 0

            if req.run_scrape:
                suppliers, pages_fetched = await _collect_suppliers(req, tb, settings)
                for supplier in suppliers:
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

                        if trace.error is None and (
                            isinstance(tb, LocalTenderBaseClient)
                            or (supplier.sup_id.isdigit() and int(supplier.sup_id) > 0)
                        ):
                            processed_code: Literal[1, 2] = 1 if saved_for_supplier else 2
                            await tb.mark_supplier_processed(supplier.sup_id, processed_code)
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

                    trace = trace.model_copy(update={"contacts": saved_for_supplier})
                    append_supplier_trace(settings.run_logs_dir, job_id, trace)
                    update_run(
                        settings.run_logs_dir,
                        job_id,
                        pages_fetched=pages_fetched,
                        suppliers_scraped=suppliers_scraped,
                        contacts_saved=contacts_saved,
                    )
            elif req.run_supplier_connect:
                connect_items = await _collect_supplier_connect_items(req, tb, settings)

            if req.run_supplier_connect and connect_items:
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
                final_status = "stopped_rate_limit" if summary.stopped_rate_limit else "completed"
                job_span.set_attributes(
                    {
                        "job.status": final_status,
                        "contacts_saved": contacts_saved,
                        "emails_sent": summary.emails_sent,
                        "linkedin_sent": summary.linkedin_sent,
                        "failed_count": summary.failed_count,
                    }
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

            job_span.set_attributes(
                {
                    "job.status": "completed",
                    "contacts_saved": contacts_saved,
                }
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
            job_span.record_exception(exc)
            job_span.set_attribute("job.status", "failed")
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

    @property
    def queue_depth(self) -> int:
        """Return number of jobs currently waiting in the in-process queue."""
        return self._queue.qsize()

    def enqueue(self, job_id: str, req: PipelineRequest) -> None:
        """Push a validated job onto the sequential FIFO queue."""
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
            try:
                tb = self._tenderbase_factory(self._settings)
                await execute_pipeline_job(
                    job_id,
                    req,
                    self._settings,
                    tenderbase=tb,
                    scraper_fn=self._scraper_fn,
                    supplier_connect_fn=self._supplier_connect_fn,
                )
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                # Keep the worker loop alive and mark pre-execution failures as failed.
                update_run(
                    self._settings.run_logs_dir,
                    job_id,
                    status="failed",
                    last_error=str(exc),
                    finished_at=utc_now_iso(),
                )
            finally:
                self._queue.task_done()

