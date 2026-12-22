"""Deterministic post-scrape filters for decision-maker titles, personal emails, and LinkedIn."""

import re
from urllib.parse import unquote, urlsplit, urlunsplit

from supplier_pipeline.core.models import DecisionMakerContact

EMAIL_RE = re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")

_EXCLUDED_DESIGNATION_RE = re.compile(
    r"\b("
    r"hr|human\s+resources?|recruit(?:er|ing|ment)?|talent\s+acquisition|"
    r"intern(?:ship)?|trainee|receptionist|customer\s+support|helpdesk|office\s+assistant"
    r")\b",
    re.IGNORECASE,
)

_GENERIC_EMAIL_LOCALS = frozenset(
    {
        "info",
        "sales",
        "support",
        "contact",
        "admin",
        "office",
        "hello",
        "team",
        "hr",
        "careers",
        "jobs",
        "help",
        "billing",
        "accounts",
        "finance",
        "marketing",
        "media",
        "press",
        "enquiries",
        "inquiries",
        "general",
        "mail",
        "noreply",
        "no-reply",
        "service",
        "services",
        "orders",
        "procurement",
        "purchasing",
        "vendor",
        "suppliers",
        "bid",
        "bids",
        "tender",
        "tenders",
        "bid.manager",
        "delivery.operations",
        "operations",
    }
)


def is_excluded_designation(designation: str) -> bool:
    """Return True for HR, recruiter, intern, or non-decision-maker support titles."""
    return bool(_EXCLUDED_DESIGNATION_RE.search(designation))


def sanitize_personal_email(email: str | None) -> tuple[str | None, bool]:
    """Keep only valid non-generic personal emails; return (cleaned_email, was_generic)."""
    if not email:
        return None, False
    cleaned = email.strip()
    if cleaned.lower().startswith("mailto:"):
        cleaned = cleaned[7:].strip()
    if not EMAIL_RE.fullmatch(cleaned):
        return None, False
    local_part = cleaned.split("@", 1)[0].split("+", 1)[0].lower()
    if local_part in _GENERIC_EMAIL_LOCALS:
        return None, True
    return cleaned.lower(), False


_SAFE_LINKEDIN_SLUG_RE = re.compile(r"^[\w\-]{1,100}$")


def normalize_linkedin_url(url: str | None) -> str | None:
    """Normalize valid LinkedIn URLs and drop malformed, traversal, or non-LinkedIn URLs."""
    if not url:
        return None
    raw = url.strip()
    if not raw:
        return None
    if "://" not in raw:
        raw = f"https://{raw.lstrip('/')}"
    parts = urlsplit(raw)
    host = (parts.hostname or "").lower()
    if parts.scheme not in {"http", "https"}:
        return None
    if host != "linkedin.com" and not host.endswith(".linkedin.com"):
        return None
    clean_path = parts.path.rstrip("/")
    if not clean_path:
        return None
    decoded_path = unquote(clean_path)
    if any(bad in decoded_path for bad in ("..", "\\", "\x00", "?", "#")):
        return None
    if not clean_path.lower().startswith("/in/"):
        return None
    slug = unquote(clean_path[4:])
    if not _SAFE_LINKEDIN_SLUG_RE.fullmatch(slug):
        return None
    return urlunsplit((parts.scheme, host, clean_path, "", ""))


_EMPTY_VALUE_TOKENS = frozenset(
    {"not found", "n/a", "none", "unknown", "contact", "support", "sales", "admin", "team", "info"}
)


def filter_decision_makers(
    contacts: list[DecisionMakerContact],
) -> tuple[list[DecisionMakerContact], int, int]:
    """Drop HR roles and blank names, strip generic role emails, deduplicate, and cap at 5."""
    kept: list[DecisionMakerContact] = []
    seen_keys: set[tuple[str, str, str]] = set()
    filtered_hr = 0
    filtered_generic_email = 0

    for contact in contacts:
        clean_name = contact.contact_person_name.strip()
        if not clean_name or clean_name.lower() in _EMPTY_VALUE_TOKENS:
            continue
        if is_excluded_designation(contact.designation):
            filtered_hr += 1
            continue

        email, was_generic = sanitize_personal_email(contact.email)
        if was_generic:
            filtered_generic_email += 1

        linkedin = normalize_linkedin_url(contact.linkedin)
        raw_phone = contact.phone_no.strip() if contact.phone_no else ""
        phone = (
            None
            if not raw_phone or raw_phone.lower() in _EMPTY_VALUE_TOKENS
            else raw_phone
        )

        # Keep valid decision-maker name + designation even when no contact channel is found.
        dedup_key = (clean_name.lower(), email or "", linkedin or "")
        if dedup_key in seen_keys:
            continue
        seen_keys.add(dedup_key)

        kept.append(
            DecisionMakerContact(
                contact_person_name=clean_name,
                designation=contact.designation.strip(),
                email=email,
                linkedin=linkedin,
                phone_no=phone,
            )
        )
        if len(kept) >= 5:
            break

    return kept, filtered_hr, filtered_generic_email

