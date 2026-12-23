"""Read-only benchmark invoking the real FastAPI /run-scraper API and exporting CSV metrics."""

import argparse
import asyncio
import csv
import json
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

import httpx

from supplier_pipeline.clients.tenderbase import HttpTenderBaseClient
from supplier_pipeline.core.config import Settings, get_settings
from supplier_pipeline.core.models import ContactRecord
from supplier_pipeline.main import create_app
from supplier_pipeline.pipeline.worker import ScraperFn, TenderBaseFactory

CSV_HEADERS = [
    "idx",
    "sup_id",
    "supplier_name",
    "duration_sec",
    "contacts_kept",
    "contact_names",
    "designations",
    "emails",
    "linkedins",
    "phones",
    "input_tokens",
    "output_tokens",
    "total_tokens",
    "requests",
    "tool_calls",
    "serper_credits_used",
    "queries_run",
    "urls_scraped",
    "error",
]


class ReadOnlyTenderBaseClient(HttpTenderBaseClient):
    """Live TenderBase reader that blocks all POST/PUT writes for safe benchmarking."""

    async def upsert_supplier_contact(self, contact: ContactRecord) -> ContactRecord:
        return contact

    async def mark_supplier_processed(
        self, sup_id: str, is_processed: Literal[0, 1, 2]
    ) -> None:
        return None


def _join_field(contacts: list[dict[str, Any]], key: str) -> str:
    return " | ".join(str(c.get(key) or "").strip() for c in contacts if c.get(key))


def _trace_to_csv_row(idx: int, trace: dict[str, Any]) -> dict[str, Any]:
    contacts = trace.get("contacts") or []
    usage = trace.get("usage") or {}
    return {
        "idx": idx,
        "sup_id": trace.get("sup_id", ""),
        "supplier_name": trace.get("supplier_name", ""),
        "duration_sec": trace.get("duration_sec", 0.0),
        "contacts_kept": trace.get("contacts_kept", 0),
        "contact_names": _join_field(contacts, "contact_person_name"),
        "designations": _join_field(contacts, "designation"),
        "emails": _join_field(contacts, "email"),
        "linkedins": _join_field(contacts, "linkedin"),
        "phones": _join_field(contacts, "phone_no"),
        "input_tokens": usage.get("input_tokens", 0),
        "output_tokens": usage.get("output_tokens", 0),
        "total_tokens": usage.get("total_tokens", 0),
        "requests": usage.get("requests", 0),
        "tool_calls": usage.get("tool_calls", 0),
        "serper_credits_used": trace.get("serper_credits_used", 0),
        "queries_run": " | ".join(trace.get("queries_run") or []),
        "urls_scraped": " | ".join(trace.get("urls_scraped") or []),
        "error": trace.get("error") or "",
    }


def _load_suppliers_from_trace(trace_path: Path, limit: int) -> list[dict[str, str]]:
    """Load exact frozen suppliers from a saved agent trace JSON to prevent list drift."""
    payload = json.loads(trace_path.read_text(encoding="utf-8"))
    raw = payload.get("suppliers") or []
    suppliers = [
        {
            "sup_id": str(item["sup_id"]),
            "name": str(item["supplier_name"]),
            "address": str(item.get("supplier_address") or ""),
        }
        for item in raw[:limit]
    ]
    if not suppliers:
        raise ValueError(f"No suppliers found in trace file: {trace_path}")
    return suppliers


async def run_benchmark(
    *,
    limit: int = 50,
    output_csv: Path | None = None,
    from_trace: Path | None = None,
    settings: Settings | None = None,
    tenderbase_factory: TenderBaseFactory | None = None,
    scraper_fn: ScraperFn | None = None,
    poll_interval: float = 2.0,
) -> tuple[Path, dict[str, Any]]:
    """Run POST /run-scraper via ASGI in read-only mode and stream results to CSV."""
    cfg = get_settings() if settings is None else settings
    allowed = cfg.parsed_allowed_origins()
    if not allowed:
        origin = "http://benchmark.local"
        cfg = cfg.model_copy(update={"allowed_origins": origin})
    else:
        origin = allowed[0]

    if from_trace is not None:
        frozen_suppliers = _load_suppliers_from_trace(from_trace, limit)
        request_body: dict[str, Any] = {"mode": "input", "suppliers": frozen_suppliers}
        expected_count = len(frozen_suppliers)
    else:
        max_pages = max(
            1, min(50, (limit + cfg.tenderbase_page_size - 1) // cfg.tenderbase_page_size)
        )
        request_body = {"mode": "tenderbase", "max_pages": max_pages, "limit": limit}
        expected_count = limit
    factory = ReadOnlyTenderBaseClient if tenderbase_factory is None else tenderbase_factory
    app = create_app(cfg, tenderbase_factory=factory, scraper_fn=scraper_fn)

    if output_csv is None:
        stamp = datetime.now(UTC).strftime("%Y%m%d_%H%M%S")
        output_csv = cfg.run_logs_dir.parent / f"benchmark_{limit}_{stamp}.csv"
    output_csv.parent.mkdir(parents=True, exist_ok=True)

    with output_csv.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_HEADERS)
        writer.writeheader()
        fh.flush()

        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://benchmark.local",
            ) as client,
        ):
            resp = await client.post(
                "/run-scraper",
                headers={"Origin": origin},
                json=request_body,
            )
            resp.raise_for_status()
            job_id = resp.json()["job_id"]
            source_label = f"trace={from_trace}" if from_trace is not None else "mode=tenderbase"
            print(
                f"Started read-only benchmark job_id={job_id} count={expected_count} "
                f"{source_label} csv={output_csv}"
            )

            wall_t0 = time.perf_counter()
            written_count = 0
            with_contacts = 0
            totals = {
                "contacts_kept": 0,
                "input_tokens": 0,
                "output_tokens": 0,
                "total_tokens": 0,
                "requests": 0,
                "tool_calls": 0,
                "serper_credits_used": 0,
            }

            while True:
                status_resp = await client.get(f"/status/{job_id}", headers={"Origin": origin})
                status_resp.raise_for_status()
                body: dict[str, Any] = status_resp.json()
                traces: list[dict[str, Any]] = body.get("supplier_traces") or []

                while written_count < len(traces):
                    trace = traces[written_count]
                    written_count += 1
                    row = _trace_to_csv_row(written_count, trace)
                    writer.writerow(row)
                    fh.flush()

                    if row["contacts_kept"] > 0:
                        with_contacts += 1
                    for key in totals:
                        totals[key] += int(row[key] or 0)

                    print(
                        f"[{written_count}/{expected_count}] sup_id={row['sup_id']} "
                        f"| {row['supplier_name']} | {row['duration_sec']}s "
                        f"| contacts={row['contacts_kept']} | tokens={row['total_tokens']} "
                        f"| credits={row['serper_credits_used']}"
                        + (f" | ERROR={row['error']}" if row["error"] else ""),
                        flush=True,
                    )

                if body["status"] not in {"queued", "running"}:
                    break
                await asyncio.sleep(poll_interval)

            total_wall_sec = round(time.perf_counter() - wall_t0, 2)
            avg_sec = round(total_wall_sec / written_count, 2) if written_count else 0.0
            writer.writerow(
                {
                    "idx": "SUMMARY",
                    "sup_id": job_id,
                    "supplier_name": (
                        f"TOTAL ({written_count} suppliers; with_contacts={with_contacts}; "
                        f"avg={avg_sec}s)"
                    ),
                    "duration_sec": total_wall_sec,
                    "contacts_kept": totals["contacts_kept"],
                    "contact_names": "",
                    "designations": "",
                    "emails": "",
                    "linkedins": "",
                    "phones": "",
                    "input_tokens": totals["input_tokens"],
                    "output_tokens": totals["output_tokens"],
                    "total_tokens": totals["total_tokens"],
                    "requests": totals["requests"],
                    "tool_calls": totals["tool_calls"],
                    "serper_credits_used": totals["serper_credits_used"],
                    "queries_run": "",
                    "urls_scraped": "",
                    "error": body.get("last_error") or "",
                }
            )
            fh.flush()
            print(
                f"Done status={body['status']} suppliers={written_count} "
                f"contacts={totals['contacts_kept']} tokens={totals['total_tokens']} "
                f"credits={totals['serper_credits_used']} elapsed={total_wall_sec}s "
                f"csv={output_csv}",
                flush=True,
            )
            return output_csv, body


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Read-only benchmark for POST /run-scraper exporting per-supplier CSV metrics."
    )
    parser.add_argument("--limit", type=int, default=50, help="Number of suppliers (1-50).")
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional output CSV path (default: logs/benchmark_<limit>_<timestamp>.csv).",
    )
    parser.add_argument(
        "--from-trace",
        type=Path,
        default=None,
        help="Replay exact suppliers from a saved agent trace JSON (mode='input', read-only).",
    )
    args = parser.parse_args()
    asyncio.run(
        run_benchmark(limit=args.limit, output_csv=args.output, from_trace=args.from_trace)
    )


if __name__ == "__main__":
    main()

