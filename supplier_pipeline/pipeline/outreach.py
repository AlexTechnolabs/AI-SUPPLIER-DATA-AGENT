"""Workflow 2: Pure-Python 1-to-many contact outreach loop (0 LLM calls)."""

import asyncio
import random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Literal

from supplier_pipeline.clients.gmail import send_email_async
from supplier_pipeline.clients.tenderbase import TenderBaseClient
from supplier_pipeline.clients.unipile import (
    LinkedInRateLimitError,
    extract_linkedin_slug,
    send_invite,
)
from supplier_pipeline.core.config import Settings
from supplier_pipeline.core.models import ContactRecord, SupplierInput
from supplier_pipeline.core.observability import get_tracer

_DONE_STATUSES = {"Sent", "Skipped"}

EmailSender = Callable[[str, str, str, Settings], Awaitable[None]]
LinkedInSender = Callable[
    [str | None, str, Settings],
    Awaitable[Literal["sent", "skipped_company", "skipped_missing"]],
]
SleepFn = Callable[[float], Awaitable[None]]


@dataclass
class OutreachSummary:
    """Aggregated counts and per-contact results for one outreach batch."""

    emails_sent: int = 0
    linkedin_sent: int = 0
    skipped_count: int = 0
    failed_count: int = 0
    stopped_rate_limit: bool = False
    results: list[dict[str, str]] = field(default_factory=list)
    updated_contacts: list[ContactRecord] = field(default_factory=list)
    last_error: str | None = None


def _has_pending_personal_linkedin(contact: ContactRecord) -> bool:
    """Return True only when a contact still has an actionable /in/ LinkedIn invite."""
    return (
        bool((contact.linkedin or "").strip())
        and contact.linkedin_connect_status not in _DONE_STATUSES
        and extract_linkedin_slug(contact.linkedin) is not None
    )


async def run_outreach_for_contacts(
    items: list[tuple[SupplierInput, ContactRecord]],
    tenderbase: TenderBaseClient,
    settings: Settings,
    *,
    dry_run: bool = False,
    limit: int | None = None,
    email_sender: EmailSender = send_email_async,
    linkedin_sender: LinkedInSender = send_invite,
    sleep_fn: SleepFn = asyncio.sleep,
) -> OutreachSummary:
    """Send email + LinkedIn outreach sequentially with idempotency, jitter, and 422 halt."""
    max_items = settings.outreach_default_limit if limit is None else limit
    batch = items[:max_items]
    summary = OutreachSummary()
    tracer = get_tracer("supplier_pipeline.outreach")

    with tracer.start_as_current_span(
        "outreach.batch",
        attributes={"outreach.batch_size": len(batch), "outreach.dry_run": dry_run},
    ) as batch_span:
        for idx, (supplier, contact) in enumerate(batch):
            if (
                contact.email_sent_status in _DONE_STATUSES
                and contact.linkedin_connect_status in _DONE_STATUSES
            ):
                continue

            clean_email = (contact.email or "").strip()
            clean_linkedin = (contact.linkedin or "").strip()
            need_email = bool(clean_email) and contact.email_sent_status != "Sent"
            need_linkedin = bool(clean_linkedin) and contact.linkedin_connect_status != "Sent"

            with tracer.start_as_current_span(
                "outreach.contact",
                attributes={
                    "supplier.sup_id": supplier.sup_id,
                    "contact.name": contact.contact_person_name,
                },
            ) as contact_span:
                template = None
                if need_email or need_linkedin:
                    with tracer.start_as_current_span("outreach.template"):
                        template = await tenderbase.fetch_outreach_templates(supplier, contact)
                current = contact
                sent_linkedin_now = False

                # 1. Email channel (skip if already Sent; mark missing Pending addresses as Skipped)
                if need_email:
                    assert template is not None
                    if dry_run:
                        email_result = "dry_run"
                    else:
                        with tracer.start_as_current_span("outreach.gmail") as gmail_span:
                            try:
                                await email_sender(
                                    clean_email,
                                    template.email_subject,
                                    template.email_body,
                                    settings,
                                )
                                current = await tenderbase.upsert_supplier_contact(
                                    current.model_copy(update={"email_sent_status": "Sent"})
                                )
                                summary.emails_sent += 1
                                email_result = "sent"
                            except Exception as exc:
                                gmail_span.record_exception(exc)
                                current = await tenderbase.upsert_supplier_contact(
                                    current.model_copy(update={"email_sent_status": "Failed"})
                                )
                                summary.failed_count += 1
                                summary.last_error = str(exc)
                                email_result = f"failed: {exc}"
                            gmail_span.set_attribute("outreach.status", email_result)
                elif not clean_email and current.email_sent_status == "Pending":
                    if not dry_run:
                        current = await tenderbase.upsert_supplier_contact(
                            current.model_copy(update={"email_sent_status": "Skipped"})
                        )
                    summary.skipped_count += 1
                    email_result = "skipped_missing"
                else:
                    email_result = current.email_sent_status.lower()

                # 2. LinkedIn channel (halt immediately on Unipile 422 rate limit)
                rate_limited = False
                if need_linkedin:
                    assert template is not None
                    if dry_run:
                        linkedin_result = (
                            "skipped_company"
                            if extract_linkedin_slug(clean_linkedin) is None
                            else "dry_run"
                        )
                    else:
                        with tracer.start_as_current_span("outreach.unipile") as unipile_span:
                            try:
                                li_status = await linkedin_sender(
                                    clean_linkedin,
                                    template.linkedin_message[:300],
                                    settings,
                                )
                                if li_status == "sent":
                                    current = await tenderbase.upsert_supplier_contact(
                                        current.model_copy(
                                            update={"linkedin_connect_status": "Sent"}
                                        )
                                    )
                                    summary.linkedin_sent += 1
                                    sent_linkedin_now = True
                                    linkedin_result = "sent"
                                else:
                                    current = await tenderbase.upsert_supplier_contact(
                                        current.model_copy(
                                            update={"linkedin_connect_status": "Skipped"}
                                        )
                                    )
                                    summary.skipped_count += 1
                                    linkedin_result = li_status
                            except LinkedInRateLimitError as exc:
                                unipile_span.record_exception(exc)
                                current = await tenderbase.upsert_supplier_contact(
                                    current.model_copy(
                                        update={"linkedin_connect_status": "Failed"}
                                    )
                                )
                                summary.failed_count += 1
                                summary.stopped_rate_limit = True
                                summary.last_error = str(exc)
                                linkedin_result = f"rate_limited: {exc}"
                                rate_limited = True
                            except Exception as exc:
                                unipile_span.record_exception(exc)
                                current = await tenderbase.upsert_supplier_contact(
                                    current.model_copy(
                                        update={"linkedin_connect_status": "Failed"}
                                    )
                                )
                                summary.failed_count += 1
                                summary.last_error = str(exc)
                                linkedin_result = f"failed: {exc}"
                            unipile_span.set_attribute("outreach.status", linkedin_result)
                elif not clean_linkedin and current.linkedin_connect_status == "Pending":
                    if not dry_run:
                        current = await tenderbase.upsert_supplier_contact(
                            current.model_copy(update={"linkedin_connect_status": "Skipped"})
                        )
                    summary.skipped_count += 1
                    linkedin_result = "skipped_missing"
                else:
                    linkedin_result = current.linkedin_connect_status.lower()

                contact_span.set_attributes(
                    {
                        "outreach.email_status": email_result,
                        "outreach.linkedin_status": linkedin_result,
                    }
                )
                summary.results.append(
                    {
                        "sup_id": supplier.sup_id,
                        "contact_person_name": current.contact_person_name,
                        "email_status": email_result,
                        "linkedin_status": linkedin_result,
                    }
                )
                summary.updated_contacts.append(current)

            if rate_limited:
                break

            # Sleep jitter only after an actual Unipile invite when another personal invite remains.
            has_more_linkedin = any(
                _has_pending_personal_linkedin(next_contact)
                for _, next_contact in batch[idx + 1 :]
            )
            if not dry_run and sent_linkedin_now and has_more_linkedin:
                delay = random.uniform(
                    settings.outreach_min_delay_sec,
                    settings.outreach_max_delay_sec,
                )
                await sleep_fn(delay)

        batch_span.set_attributes(
            {
                "outreach.emails_sent": summary.emails_sent,
                "outreach.linkedin_sent": summary.linkedin_sent,
                "outreach.skipped_count": summary.skipped_count,
                "outreach.failed_count": summary.failed_count,
                "outreach.stopped_rate_limit": summary.stopped_rate_limit,
            }
        )
    return summary
