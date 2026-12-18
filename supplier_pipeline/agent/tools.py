"""Agent search/scrape tools, SSRF/LinkedIn URL guards, and contact hint extraction."""

import asyncio
import ipaddress
import re
import socket
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import httpx

from supplier_pipeline.agent.filters import (
    EMAIL_RE,
    normalize_linkedin_url,
    sanitize_personal_email,
)
from supplier_pipeline.core.config import Settings

_SERPER_URL = "https://google.serper.dev/search"
_LINKEDIN_IN_RE = re.compile(
    r"https?://(?:[\w-]+\.)?linkedin\.com/in/[A-Za-z0-9\-_%]+",
    re.IGNORECASE,
)
_URL_RE = re.compile(r"https?://\S+", re.IGNORECASE)
_PHONE_RE = re.compile(r"(?:\+\d{1,3}[\s.-]?)?(?:\(?\d{2,4}\)?[\s.-]?){2,4}\d{3,4}")
_STRIP_HTML_BLOCKS_RE = re.compile(
    r"<(?:script|style|svg|noscript)\b[^>]*>.*?</(?:script|style|svg|noscript)>|<!--.*?-->",
    re.IGNORECASE | re.DOTALL,
)
_HTML_TAG_RE = re.compile(r"<[^>]+>")


@dataclass
class ScrapeDeps:
    """Mutable per-supplier deduplication, budget cap, and evidence state."""

    settings: Settings
    http_client: httpx.AsyncClient
    seen_queries: set[str] = field(default_factory=set)
    seen_urls: set[str] = field(default_factory=set)
    queries_run: list[str] = field(default_factory=list)
    urls_scraped: list[str] = field(default_factory=list)
    evidence: list[str] = field(default_factory=list)


def _is_disallowed_ip(ip_text: str) -> bool:
    addr = ipaddress.ip_address(ip_text)
    return (
        addr.is_private
        or addr.is_loopback
        or addr.is_link_local
        or addr.is_multicast
        or addr.is_reserved
        or addr.is_unspecified
    )


def validate_scrape_url(url: str) -> str:
    """Block LinkedIn URLs, non-HTTP schemes, and private/loopback SSRF targets."""
    parts = urlsplit(url.strip())
    if parts.scheme not in {"http", "https"} or not parts.hostname:
        raise ValueError("BLOCKED_URL: Only valid http:// or https:// URLs are allowed.")

    host = parts.hostname.lower()
    if host == "linkedin.com" or host.endswith(".linkedin.com"):
        raise ValueError(
            "BLOCKED_LINKEDIN: LinkedIn profiles cannot be scraped via Jina. "
            "Use google_search snippets instead."
        )

    is_ip_literal = True
    try:
        ipaddress.ip_address(host)
    except ValueError:
        is_ip_literal = False

    if is_ip_literal:
        if _is_disallowed_ip(host):
            raise ValueError("BLOCKED_SSRF: Private or loopback IP targets are forbidden.")
    else:
        # Resolve host via DNS and reject if any A/AAAA record points to a private network.
        try:
            infos = socket.getaddrinfo(host, None)
        except socket.gaierror as dns_exc:
            raise ValueError(f"UNRESOLVABLE_HOST: Could not resolve {host}.") from dns_exc
        if not infos:
            raise ValueError(f"UNRESOLVABLE_HOST: No addresses returned for {host}.")
        for info in infos:
            resolved_ip = info[4][0].split("%", 1)[0]
            if _is_disallowed_ip(resolved_ip):
                raise ValueError("BLOCKED_SSRF: Host resolves to a private or loopback IP.")

    return urlunsplit((parts.scheme, parts.netloc, parts.path, parts.query, ""))


async def _fetch_raw_html_contact_text(http_client: httpx.AsyncClient, url: str) -> str:
    """Fetch visible raw HTML text (headers/footers) fail-open so regex hints catch nav contacts."""
    try:
        resp = await http_client.get(url, follow_redirects=False, timeout=10.0)
        if resp.status_code != 200:
            return ""
    except httpx.HTTPError:
        return ""
    cleaned = _STRIP_HTML_BLOCKS_RE.sub(" ", resp.text)
    return " ".join(_HTML_TAG_RE.sub(" ", cleaned).split())


def extract_contact_items(
    text: str, extra_text: str = ""
) -> tuple[list[str], list[str], list[str]]:
    """Extract unique personal emails, LinkedIn /in/ URLs, and formatted phone numbers."""
    combined = f"{extra_text}\n{text}" if extra_text else text
    personal_emails: list[str] = []
    for raw_email in EMAIL_RE.findall(combined):
        cleaned, _ = sanitize_personal_email(raw_email)
        if cleaned and cleaned not in personal_emails:
            personal_emails.append(cleaned)

    linkedin_urls: list[str] = []
    for raw_li in _LINKEDIN_IN_RE.findall(combined):
        norm_li = normalize_linkedin_url(raw_li)
        if norm_li and norm_li not in linkedin_urls:
            linkedin_urls.append(norm_li)

    # Strip URLs first and require formatted 10-15 digit numbers so URL slugs/IDs aren't matched.
    phone_source = _URL_RE.sub(" ", combined)
    phones: list[str] = []
    for raw_phone in _PHONE_RE.findall(phone_source):
        cleaned_phone = " ".join(raw_phone.split())
        digits = re.sub(r"\D", "", cleaned_phone)
        has_phone_format = cleaned_phone.startswith("+") or any(
            sep in cleaned_phone for sep in (" ", "-", ".", "(", ")")
        )
        if 10 <= len(digits) <= 15 and has_phone_format and cleaned_phone not in phones:
            phones.append(cleaned_phone)

    return personal_emails, linkedin_urls, phones


def extract_contact_hints(text: str, extra_text: str = "") -> str:
    """Prepend regex-extracted personal emails, LinkedIn /in/ links, and phones before slicing."""
    personal_emails, linkedin_urls, phones = extract_contact_items(text, extra_text=extra_text)

    hints: list[str] = []
    if personal_emails:
        hints.append(f"Emails: {', '.join(personal_emails[:5])}")
    if linkedin_urls:
        hints.append(f"LinkedIn: {', '.join(linkedin_urls[:5])}")
    if phones:
        hints.append(f"Phones: {', '.join(phones[:5])}")
    if not hints:
        return text
    hint_block = "[EXTRACTED_HINTS]\n" + "\n".join(hints) + "\n[/EXTRACTED_HINTS]"
    return f"{hint_block}\n\n{text}" if text else hint_block


async def google_search_serper(deps: ScrapeDeps, query: str) -> str:
    """Search Google via Serper (deduplicated per supplier run) and return top 5 snippets."""
    normalized = " ".join(query.strip().split())
    if not normalized:
        return "EMPTY_QUERY: Provide a non-empty search query."
    key = normalized.lower()
    if key in deps.seen_queries:
        return "ALREADY_SEARCHED: do not repeat this query; use existing results or finish."
    if len(deps.queries_run) >= deps.settings.scraper_max_searches:
        return (
            "SEARCH_BUDGET_REACHED: Do NOT call google_search again. "
            "Return SupplierResearchResult now with the contacts found so far "
            "(or an empty list)."
        )

    deps.seen_queries.add(key)
    deps.queries_run.append(normalized)

    headers: dict[str, str] = {"Content-Type": "application/json"}
    if deps.settings.serper_api_key:
        headers["X-API-KEY"] = deps.settings.serper_api_key

    try:
        resp = await deps.http_client.post(
            _SERPER_URL,
            json={"q": normalized, "num": deps.settings.serper_num_results},
            headers=headers,
        )
        resp.raise_for_status()
    except httpx.HTTPStatusError as exc:
        return (
            f"SEARCH_FAILED (HTTP {exc.response.status_code}): "
            "Try a different query or finish with existing evidence."
        )
    except httpx.TransportError as exc:
        return f"SEARCH_FAILED (network error): {exc}. Finish with existing evidence."
    organic: list[dict[str, Any]] = resp.json().get("organic") or []
    if not organic:
        return "NO_RESULTS"

    lines: list[str] = []
    for item in organic[: deps.settings.serper_num_results]:
        title = item.get("title", "")
        link = item.get("link", "")
        snippet = item.get("snippet", "")
        lines.append(f"- {title}\n  URL: {link}\n  Snippet: {snippet}")
    text = "\n".join(lines)[: deps.settings.serper_max_chars]
    deps.evidence.append(f"[Search: {normalized}]\n{text}")
    return text


async def scrape_website_jina(deps: ScrapeDeps, url: str) -> str:
    """Fetch clean Markdown via Jina Reader for company websites (blocks LinkedIn & SSRF)."""
    try:
        clean_url = validate_scrape_url(url)
    except ValueError as exc:
        return str(exc)

    key = clean_url.rstrip("/").lower()
    if key in deps.seen_urls:
        return "ALREADY_SCRAPED: do not fetch again."
    if len(deps.urls_scraped) >= deps.settings.scraper_max_scrapes:
        return (
            "SCRAPE_BUDGET_REACHED: Do NOT call scrape_website again. "
            "Return SupplierResearchResult now with the contacts found so far."
        )

    deps.seen_urls.add(key)
    deps.urls_scraped.append(clean_url)

    jina_url = f"{deps.settings.jina_reader_base.rstrip('/')}/{clean_url}"
    headers: dict[str, str] = {}
    if deps.settings.jina_api_key:
        headers["Authorization"] = f"Bearer {deps.settings.jina_api_key}"

    raw_html_text = await _fetch_raw_html_contact_text(deps.http_client, clean_url)
    if not raw_html_text and clean_url.startswith("https://"):
        raw_html_text = await _fetch_raw_html_contact_text(
            deps.http_client,
            f"http://{clean_url[len('https://'):]}",
        )
    resp: httpx.Response | None = None
    jina_error: str | None = None
    for attempt in range(1, 3):
        try:
            resp = await deps.http_client.get(jina_url, headers=headers)
            if resp.status_code in {429, 503} and attempt == 1:
                await asyncio.sleep(0.3)
                continue
            resp.raise_for_status()
            break
        except httpx.HTTPStatusError as exc:
            jina_error = f"HTTP {exc.response.status_code}"
            break
        except httpx.TransportError as exc:
            if attempt == 2:
                jina_error = f"network error: {exc}"
                break
            await asyncio.sleep(0.3)

    if jina_error is not None:
        raw_hints = extract_contact_hints("", extra_text=raw_html_text).strip()
        if raw_hints:
            content = (
                f"Jina returned {jina_error}; extracted hints from raw HTML:\n{raw_hints}"
            )[: deps.settings.scrape_max_chars]
            deps.evidence.append(f"[Scraped: {clean_url}]\n{content}")
            return content
        return (
            f"SCRAPE_FAILED ({jina_error}): Could not read {clean_url}. "
            "Try another page or return contacts from your search snippets."
        )

    assert resp is not None
    enriched = extract_contact_hints(resp.text, extra_text=raw_html_text)
    content = enriched[: deps.settings.scrape_max_chars]
    deps.evidence.append(f"[Scraped: {clean_url}]\n{content}")
    return content

