"""Unipile client for LinkedIn invites and email sending (POST /api/v1/emails)."""

import json
import re
from typing import Literal
from urllib.parse import quote, unquote, urlsplit

import httpx

from supplier_pipeline.core.config import Settings

_IN_SLUG_RE = re.compile(r"^/in/([^/]+)$", re.IGNORECASE)
_SAFE_DECODED_SLUG_RE = re.compile(r"^[\w\-]{1,100}$")
_SKIPPABLE_422_TYPES = frozenset(
    {
        "errors/already_invited_recently",
        "errors/already_invited",
        "errors/already_connected",
    }
)


class LinkedInRateLimitError(RuntimeError):
    """Raised when Unipile returns HTTP 422 (cannot_resend_yet / invite rate limit)."""


def extract_linkedin_slug(linkedin_url: str | None) -> str | None:
    """Return personal LinkedIn /in/<slug> or None for company/invalid URLs."""
    if not linkedin_url or not linkedin_url.strip():
        return None
    raw = linkedin_url.strip()
    if "://" not in raw:
        raw = f"https://{raw.lstrip('/')}"
    parts = urlsplit(raw)
    if parts.scheme not in {"http", "https"}:
        return None
    host = (parts.hostname or "").lower()
    if host != "linkedin.com" and not host.endswith(".linkedin.com"):
        return None
    if "/company/" in parts.path.lower():
        return None
    match = _IN_SLUG_RE.match(parts.path.rstrip("/"))
    if not match:
        return None
    slug = unquote(match.group(1)).strip()
    if not slug or not _SAFE_DECODED_SLUG_RE.fullmatch(slug):
        return None
    return slug


async def send_invite(
    linkedin_url: str | None,
    note: str,
    settings: Settings,
    *,
    http_client: httpx.AsyncClient | None = None,
) -> Literal["sent", "skipped_company", "skipped_missing", "skipped_already_invited"]:
    """Lookup Unipile provider_id for /in/<slug> and send a <=300-char connection invite."""
    if not linkedin_url or not linkedin_url.strip():
        return "skipped_missing"

    slug = extract_linkedin_slug(linkedin_url)
    if slug is None:
        return "skipped_company"

    if not settings.unipile_dsn or not settings.unipile_api_key or not settings.unipile_account_id:
        raise ValueError("UNIPILE_DSN, UNIPILE_API_KEY, and UNIPILE_ACCOUNT_ID are required")

    dsn = settings.unipile_dsn.rstrip("/")
    headers = {
        "X-API-KEY": settings.unipile_api_key,
        "Accept": "application/json",
    }

    own_client = http_client is None
    client = httpx.AsyncClient(timeout=20.0) if own_client else http_client
    try:
        safe_slug = quote(slug, safe="-_")
        lookup = await client.get(
            f"{dsn}/api/v1/users/{safe_slug}",
            params={"account_id": settings.unipile_account_id},
            headers=headers,
        )
        if lookup.status_code == 422:
            raise LinkedInRateLimitError(f"Unipile lookup rate-limited (422): {lookup.text}")
        lookup.raise_for_status()

        provider_id = lookup.json().get("provider_id")
        if not provider_id:
            raise ValueError(f"Unipile lookup response missing provider_id for slug={slug}")

        invite = await client.post(
            f"{dsn}/api/v1/users/invite",
            json={
                "account_id": settings.unipile_account_id,
                "provider_id": provider_id,
                "message": note[:300],
            },
            headers=headers,
        )
        if invite.status_code == 422:
            err_type = ""
            try:
                err_type = str(invite.json().get("type") or "").strip().lower()
            except (ValueError, AttributeError):
                err_type = ""
            if err_type in _SKIPPABLE_422_TYPES:
                return "skipped_already_invited"
            raise LinkedInRateLimitError(f"Unipile invite rate-limited (422): {invite.text}")
        invite.raise_for_status()
        return "sent"
    finally:
        if own_client:
            await client.aclose()


def _unipile_email_request_parts(
    to_email: str,
    subject: str,
    body: str,
    settings: Settings,
) -> tuple[str, dict[str, str], dict[str, tuple[None, str]]]:
    if (
        not settings.unipile_dsn
        or not settings.unipile_api_key
        or not settings.unipile_email_account_id
    ):
        raise ValueError(
            "UNIPILE_DSN, UNIPILE_API_KEY, and UNIPILE_EMAIL_ACCOUNT_ID are required "
            "to send emails"
        )
    url = f"{settings.unipile_dsn.rstrip('/')}/api/v1/emails"
    headers = {
        "X-API-KEY": settings.unipile_api_key,
        "Accept": "application/json",
    }
    # Pass form fields as (None, value) tuples so httpx encodes multipart/form-data.
    files: dict[str, tuple[None, str]] = {
        "account_id": (None, settings.unipile_email_account_id),
        "subject": (None, subject),
        "body": (None, body),
        "to": (None, json.dumps([{"identifier": to_email}])),
    }
    return url, headers, files


def send_email(to_email: str, subject: str, body: str, settings: Settings) -> None:
    """Send a plain-text or HTML email via Unipile."""
    url, headers, files = _unipile_email_request_parts(to_email, subject, body, settings)
    resp = httpx.post(url, headers=headers, files=files, timeout=20.0)
    resp.raise_for_status()


async def send_email_async(
    to_email: str,
    subject: str,
    body: str,
    settings: Settings,
    *,
    http_client: httpx.AsyncClient | None = None,
) -> None:
    """Send a plain-text or HTML email asynchronously via Unipile."""
    url, headers, files = _unipile_email_request_parts(to_email, subject, body, settings)
    own_client = http_client is None
    client = httpx.AsyncClient(timeout=20.0) if own_client else http_client
    try:
        resp = await client.post(url, headers=headers, files=files)
        resp.raise_for_status()
    finally:
        if own_client:
            await client.aclose()

