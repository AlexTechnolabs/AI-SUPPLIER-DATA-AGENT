"""Agent search/scrape tools, SSRF/LinkedIn URL guards, and contact hint extraction."""

import asyncio
import ipaddress
import re
import socket
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlsplit, urlunsplit

import httpcore
import httpx

from supplier_pipeline.agent.filters import (
    EMAIL_RE,
    normalize_linkedin_url,
    sanitize_personal_email,
)
from supplier_pipeline.core.config import Settings

_RAW_HTML_MAX_BYTES = 512 * 1024
_ALLOWED_RAW_CONTENT_TYPES = frozenset(
    {"text/html", "text/plain", "application/xhtml+xml"}
)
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


def _resolve_public_ip(host: str) -> str:
    """Validate host resolves exclusively to public IPs and return the first pinned IP."""
    clean_host = host.strip().lower()
    is_ip_literal = True
    try:
        ipaddress.ip_address(clean_host)
    except ValueError:
        is_ip_literal = False

    if is_ip_literal:
        if _is_disallowed_ip(clean_host):
            raise ValueError("BLOCKED_SSRF: Private or loopback IP targets are forbidden.")
        return clean_host

    # Resolve host via DNS (2-arg call keeps test monkeypatches compatible) and reject private IPs.
    try:
        infos = socket.getaddrinfo(clean_host, None)
    except socket.gaierror as dns_exc:
        raise ValueError(f"UNRESOLVABLE_HOST: Could not resolve {clean_host}.") from dns_exc
    if not infos:
        raise ValueError(f"UNRESOLVABLE_HOST: No addresses returned for {clean_host}.")
    for info in infos:
        resolved_ip = info[4][0].split("%", 1)[0]
        if _is_disallowed_ip(resolved_ip):
            raise ValueError("BLOCKED_SSRF: Host resolves to a private or loopback IP.")
    return infos[0][4][0].split("%", 1)[0]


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

    _resolve_public_ip(host)
    return urlunsplit((parts.scheme, parts.netloc, parts.path, parts.query, ""))


class _SSRFSafeNetworkBackend(httpcore.AsyncNetworkBackend):
    """Resolve DNS off-loop and connect directly to the verified public IP (blocks rebinding)."""

    def __init__(self, inner: httpcore.AsyncNetworkBackend) -> None:
        self._inner = inner

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,
        local_address: str | None = None,
        socket_options: Any = None,
    ) -> httpcore.AsyncNetworkStream:
        try:
            pinned_ip = await asyncio.to_thread(_resolve_public_ip, host)
        except ValueError as exc:
            raise httpcore.ConnectError(str(exc)) from exc
        return await self._inner.connect_tcp(
            pinned_ip,
            port,
            timeout=timeout,
            local_address=local_address,
            socket_options=socket_options,
        )

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,
        socket_options: Any = None,
    ) -> httpcore.AsyncNetworkStream:
        raise httpcore.ConnectError("BLOCKED_SSRF: Unix domain sockets are forbidden.")

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)


def _ensure_ssrf_safe_client(http_client: httpx.AsyncClient) -> None:
    """Wrap the real httpcore network backend to pin DNS to validated public IPs."""
    pool = getattr(getattr(http_client, "_transport", None), "_pool", None)
    backend = getattr(pool, "_network_backend", None)
    if (
        pool is not None
        and isinstance(backend, httpcore.AsyncNetworkBackend)
        and not isinstance(backend, _SSRFSafeNetworkBackend)
    ):
        pool._network_backend = _SSRFSafeNetworkBackend(backend)


async def _fetch_raw_html_contact_text(http_client: httpx.AsyncClient, url: str) -> str:
    """Stream visible raw HTML text (headers/footers) fail-open with type and 512 KB byte caps."""
    _ensure_ssrf_safe_client(http_client)
    try:
        async with http_client.stream("GET", url, follow_redirects=False, timeout=10.0) as resp:
            if resp.status_code != 200:
                return ""
            content_type = resp.headers.get("content-type", "").split(";", 1)[0].strip().lower()
            if content_type and content_type not in _ALLOWED_RAW_CONTENT_TYPES:
                return ""
            chunks: list[bytes] = []
            bytes_read = 0
            async for chunk in resp.aiter_bytes():
                remaining = _RAW_HTML_MAX_BYTES - bytes_read
                if remaining <= 0:
                    break
                piece = chunk[:remaining]
                chunks.append(piece)
                bytes_read += len(piece)
                if bytes_read >= _RAW_HTML_MAX_BYTES:
                    break
            raw_bytes = b"".join(chunks)
            encoding = resp.encoding or "utf-8"
            try:
                raw_text = raw_bytes.decode(encoding, errors="replace")
            except LookupError:
                raw_text = raw_bytes.decode("utf-8", errors="replace")
    except httpx.HTTPError:
        return ""
    cleaned = _STRIP_HTML_BLOCKS_RE.sub(" ", raw_text)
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


def _format_serper_response(payload: dict[str, Any], num_results: int) -> str:
    """Format Serper Knowledge Graph, answer box, places, and organic results cleanly."""
    sections: list[str] = []

    kg = payload.get("knowledgeGraph")
    if isinstance(kg, dict) and kg:
        kg_lines = ["[Knowledge Graph]"]
        for key, label in (
            ("title", "Title"),
            ("type", "Type"),
            ("website", "Website"),
            ("phone", "Phone"),
            ("phoneNumber", "Phone"),
            ("address", "Address"),
            ("description", "Description"),
        ):
            val = kg.get(key)
            if isinstance(val, str) and val.strip():
                kg_lines.append(f"{label}: {val.strip()}")
        attrs = kg.get("attributes")
        if isinstance(attrs, dict):
            for attr_k, attr_v in attrs.items():
                if isinstance(attr_v, str) and attr_v.strip():
                    kg_lines.append(f"{attr_k}: {attr_v.strip()}")
        if len(kg_lines) > 1:
            sections.append("\n".join(kg_lines))

    answer_box = payload.get("answerBox")
    if isinstance(answer_box, dict) and answer_box:
        ab_lines = ["[Answer Box]"]
        for key, label in (
            ("title", "Title"),
            ("link", "URL"),
            ("answer", "Answer"),
            ("snippet", "Snippet"),
        ):
            val = answer_box.get(key)
            if isinstance(val, str) and val.strip():
                ab_lines.append(f"{label}: {val.strip()}")
        if len(ab_lines) > 1:
            sections.append("\n".join(ab_lines))

    places = payload.get("places")
    if isinstance(places, list) and places:
        place_lines = ["[Local Places]"]
        for place in places[:3]:
            if not isinstance(place, dict):
                continue
            parts: list[str] = []
            for key, label in (
                ("title", "Title"),
                ("website", "Website"),
                ("phoneNumber", "Phone"),
                ("phone", "Phone"),
                ("address", "Address"),
            ):
                val = place.get(key)
                if isinstance(val, str) and val.strip():
                    parts.append(f"{label}: {val.strip()}")
            if parts:
                place_lines.append("- " + " | ".join(parts))
        if len(place_lines) > 1:
            sections.append("\n".join(place_lines))

    organic: list[dict[str, Any]] = payload.get("organic") or []
    if organic:
        org_lines: list[str] = []
        for item in organic[:num_results]:
            title = item.get("title", "")
            link = item.get("link", "")
            snippet = item.get("snippet", "")
            entry = f"- {title}\n  URL: {link}\n  Snippet: {snippet}"
            sitelinks = item.get("sitelinks")
            if isinstance(sitelinks, list) and sitelinks:
                sl_parts = [
                    f"{sl.get('title', '').strip()} ({sl.get('link', '').strip()})".strip()
                    for sl in sitelinks[:4]
                    if isinstance(sl, dict) and str(sl.get("link", "")).strip()
                ]
                if sl_parts:
                    entry += f"\n  Sitelinks: {', '.join(sl_parts)}"
            org_lines.append(entry)
        sections.append("\n".join(org_lines))

    return "\n\n".join(sections) if sections else "NO_RESULTS"


async def google_search_serper(deps: ScrapeDeps, query: str) -> str:
    """Search Google via Serper and return Knowledge Graph, places, and organic snippets."""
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
    formatted = _format_serper_response(resp.json(), deps.settings.serper_num_results)
    if formatted == "NO_RESULTS":
        return "NO_RESULTS"

    text = formatted[: deps.settings.serper_max_chars]
    deps.evidence.append(f"[Search: {normalized}]\n{text}")
    return text


async def scrape_website_jina(deps: ScrapeDeps, url: str) -> str:
    """Fetch clean Markdown via Jina Reader for company websites (blocks LinkedIn & SSRF)."""
    try:
        clean_url = await asyncio.to_thread(validate_scrape_url, url)
    except ValueError as exc:
        return str(exc)
    _ensure_ssrf_safe_client(deps.http_client)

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

    if jina_error == "HTTP 422" and clean_url.startswith("https://"):
        http_alt_url = f"http://{clean_url[len('https://'):]}"
        deps.seen_urls.add(http_alt_url.rstrip("/").lower())
        http_jina_url = f"{deps.settings.jina_reader_base.rstrip('/')}/{http_alt_url}"
        try:
            alt_resp = await deps.http_client.get(http_jina_url, headers=headers)
            alt_resp.raise_for_status()
            resp = alt_resp
            jina_error = None
        except httpx.HTTPError:
            pass

    if jina_error is not None:
        if raw_html_text:
            enriched_raw = extract_contact_hints(raw_html_text)
            content = (
                f"Jina returned {jina_error}; fallback text from raw HTML:\n{enriched_raw}"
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

