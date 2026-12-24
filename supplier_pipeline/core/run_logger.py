"""Atomic per-run JSON status and agent telemetry persistence (zero local DB)."""

import json
import os
import re
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from supplier_pipeline.core.models import (
    AgentUsageStats,
    JobStatusResponse,
    ResolvedMode,
    SupplierRunTrace,
)

# Restrict job_id to 32 lowercase hex chars so GET /status/{job_id} cannot traverse paths.
_JOB_ID_RE = re.compile(r"^[0-9a-f]{32}$")
_MAX_JOBS_INDEX_ENTRIES = 500


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(UTC).isoformat()


def new_job_id() -> str:
    """Generate a 32-char lowercase hex UUID for a pipeline run."""
    return uuid.uuid4().hex


def _job_path(logs_dir: Path, job_id: str) -> Path:
    if not _JOB_ID_RE.fullmatch(job_id):
        raise ValueError("Invalid job_id: expected 32 lowercase hex characters")
    return logs_dir / f"{job_id}.json"


def _agent_trace_path(logs_dir: Path, job_id: str) -> Path:
    if not _JOB_ID_RE.fullmatch(job_id):
        raise ValueError("Invalid job_id: expected 32 lowercase hex characters")
    return logs_dir.parent / "agent_traces" / f"{job_id}.json"


def _jobs_index_path(logs_dir: Path) -> Path:
    return logs_dir.parent / "jobs_index.json"


def _upsert_jobs_index(logs_dir: Path, run: JobStatusResponse) -> None:
    index_path = _jobs_index_path(logs_dir)
    index_path.parent.mkdir(parents=True, exist_ok=True)
    jobs: list[dict[str, Any]] = []
    if index_path.exists():
        try:
            raw = json.loads(index_path.read_text(encoding="utf-8"))
            if isinstance(raw, dict) and isinstance(raw.get("jobs"), list):
                jobs = [item for item in raw["jobs"] if isinstance(item, dict)]
        except (OSError, json.JSONDecodeError):
            jobs = []

    trace_path = _agent_trace_path(logs_dir, run.job_id)
    entry: dict[str, Any] = {
        "job_id": run.job_id,
        "endpoint": run.endpoint,
        "status": run.status,
        "resolved_mode": run.resolved_mode,
        "dry_run": run.dry_run,
        "created_at": run.created_at,
        "started_at": run.started_at,
        "finished_at": run.finished_at,
        "suppliers_scraped": run.suppliers_scraped,
        "contacts_saved": run.contacts_saved,
        "emails_sent": run.emails_sent,
        "linkedin_sent": run.linkedin_sent,
        "skipped_count": run.skipped_count,
        "failed_count": run.failed_count,
        "total_tokens": run.total_usage.total_tokens,
        "last_error": run.last_error,
        "run_file": f"runs/{run.job_id}.json",
        "trace_file": f"agent_traces/{run.job_id}.json" if trace_path.exists() else None,
    }
    remaining = [item for item in jobs if item.get("job_id") != run.job_id]
    remaining.append(entry)
    remaining.sort(key=lambda item: str(item.get("created_at") or ""), reverse=True)
    doc = {"updated_at": utc_now_iso(), "jobs": remaining[:_MAX_JOBS_INDEX_ENTRIES]}
    tmp_path = index_path.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(doc, indent=2), encoding="utf-8")
    os.replace(tmp_path, index_path)


def _write_run(logs_dir: Path, run: JobStatusResponse) -> None:
    # Write to a sibling temp file then atomically replace so readers never observe partial JSON.
    target = _job_path(logs_dir, run.job_id)
    logs_dir.mkdir(parents=True, exist_ok=True)
    tmp_path = target.with_suffix(".json.tmp")
    tmp_path.write_text(run.model_dump_json(indent=2), encoding="utf-8")
    os.replace(tmp_path, target)
    _upsert_jobs_index(logs_dir, run)


def create_run(
    logs_dir: Path,
    *,
    resolved_mode: ResolvedMode,
    dry_run: bool,
    llm_model: str,
    job_id: str | None = None,
    endpoint: str = "",
) -> JobStatusResponse:
    """Initialize and atomically persist a new queued run log."""
    resolved_id = new_job_id() if job_id is None else job_id
    run = JobStatusResponse(
        job_id=resolved_id,
        endpoint=endpoint,
        status="queued",
        resolved_mode=resolved_mode,
        dry_run=dry_run,
        llm_model=llm_model,
        created_at=utc_now_iso(),
    )
    _write_run(logs_dir, run)
    return run


def get_run(logs_dir: Path, job_id: str) -> JobStatusResponse | None:
    """Load and validate an existing run JSON file, or return None if missing."""
    path = _job_path(logs_dir, job_id)
    if not path.exists():
        return None
    return JobStatusResponse.model_validate_json(path.read_text(encoding="utf-8"))


def update_run(logs_dir: Path, job_id: str, **updates: Any) -> JobStatusResponse:
    """Merge validated field updates into an existing run JSON file atomically."""
    run = get_run(logs_dir, job_id)
    if run is None:
        raise FileNotFoundError(f"Run log not found for job_id={job_id}")
    merged = run.model_dump()
    merged.update(updates)
    updated = JobStatusResponse.model_validate(merged)
    _write_run(logs_dir, updated)
    return updated


def append_supplier_trace(
    logs_dir: Path,
    job_id: str,
    trace: SupplierRunTrace,
) -> JobStatusResponse:
    """Append a per-supplier trace and accumulate its token/tool usage into total_usage."""
    run = get_run(logs_dir, job_id)
    if run is None:
        raise FileNotFoundError(f"Run log not found for job_id={job_id}")

    total = run.total_usage
    next_usage = AgentUsageStats(
        input_tokens=total.input_tokens + trace.usage.input_tokens,
        output_tokens=total.output_tokens + trace.usage.output_tokens,
        total_tokens=total.total_tokens + trace.usage.total_tokens,
        requests=total.requests + trace.usage.requests,
        tool_calls=total.tool_calls + trace.usage.tool_calls,
    )
    updated = run.model_copy(
        update={
            "supplier_traces": [*run.supplier_traces, trace],
            "total_usage": next_usage,
        }
    )
    _write_run(logs_dir, updated)
    return updated


def find_sup_id_by_contact_id(logs_dir: Path, contact_id: int) -> str | None:
    """Resolve supplier sup_id for a TenderBase contact_id from local run logs (newest first)."""
    if not logs_dir.exists():
        return None
    candidates = sorted(
        (p for p in logs_dir.glob("*.json") if _JOB_ID_RE.fullmatch(p.stem)),
        key=lambda p: p.stat().st_mtime,
        reverse=True,
    )
    for path in candidates:
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        for trace in data.get("supplier_traces") or []:
            trace_sup_id = str(trace.get("sup_id") or "").strip()
            for contact in trace.get("contacts") or []:
                if contact.get("contact_id") == contact_id:
                    resolved = str(contact.get("sup_id") or trace_sup_id).strip()
                    if resolved:
                        return resolved
    return None


def append_agent_trace(
    logs_dir: Path,
    job_id: str,
    *,
    llm_model: str,
    entry: dict[str, Any],
) -> Path:
    """Append one supplier's full agent reasoning/tool/output trace atomically."""
    target = _agent_trace_path(logs_dir, job_id)
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        doc: dict[str, Any] = json.loads(target.read_text(encoding="utf-8"))
    else:
        doc = {
            "job_id": job_id,
            "llm_model": llm_model,
            "created_at": utc_now_iso(),
            "suppliers": [],
        }
    doc["suppliers"].append(entry)
    doc["updated_at"] = utc_now_iso()
    tmp_path = target.with_suffix(".json.tmp")
    tmp_path.write_text(json.dumps(doc, indent=2, default=str), encoding="utf-8")
    os.replace(tmp_path, target)
    if _job_path(logs_dir, job_id).exists():
        run = get_run(logs_dir, job_id)
        if run is not None:
            _upsert_jobs_index(logs_dir, run)
    return target

