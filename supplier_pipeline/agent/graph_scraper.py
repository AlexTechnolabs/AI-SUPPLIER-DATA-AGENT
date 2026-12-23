"""Hybrid Graph V3.1 scraper engine (SCRAPER_ENGINE=graph).

Stages:
1. Deterministic discovery (Places + Q1 + Q2, 0 LLM tokens).
2. Isolated Mini-ReAct Website Explorer (rich same-host link harvest + sitemap fallback,
   raw HTML discarded immediately after Stage 2).
3. Role-coverage & blocked-site gate (site:<domain>, extra_q, buyer roles).
4. Public -> Private parallel enrichment scaling dynamically to the full Settings budget
   (priority-ranked LinkedIn /in/ lookups + 1-credit unquoted `<domain> email` sweep).
"""

import asyncio
import json
import re
from dataclasses import dataclass, field
from typing import Any

import httpx
from pydantic import BaseModel, Field
from pydantic_ai import Agent, RunContext, UsageLimitExceeded, UsageLimits
from pydantic_ai.exceptions import ModelAPIError, UnexpectedModelBehavior
from pydantic_ai.models import Model
from pydantic_ai.usage import RunUsage

from supplier_pipeline.agent.filters import filter_decision_makers
from supplier_pipeline.agent.prompts import (
    _infer_website_from_email,
    build_brand_clause_and_loc,
    build_starter_queries,
)
from supplier_pipeline.agent.tools import (
    ScrapeDeps,
    extract_official_host,
    google_places_serper,
    google_search_serper,
    is_allowed_official_url,
    scrape_official_page_rich,
    url_dedup_key,
)
from supplier_pipeline.core.config import Settings
from supplier_pipeline.core.models import (
    AgentUsageStats,
    DecisionMakerContact,
    SupplierInput,
    SupplierResearchResult,
    SupplierRunTrace,
)
from supplier_pipeline.llm.model import resolve_llm_model

_BUYER_ROLE_RE = re.compile(
    r"\b(procurement|tender|tendering|bid|commercial|sourcing|contracts|operations|cfo|"
    r"chief financial|supply chain|general manager)\b",
    re.IGNORECASE,
)
_PRIMARY_EXEC_RE = re.compile(
    r"\b(ceo|chief executive|managing director|founder|owner|chair|chairman|partner|bdm|"
    r"business development|head of|sales director)\b",
    re.IGNORECASE,
)
_UNRELATED_GLOBAL_RE = re.compile(
    r"\b(real estate|it vice president|global information)\b",
    re.IGNORECASE,
)
_STALE_OFFICER_RE = re.compile(
    r"\b(?:resigned|retired|former|ex-|201\d|2020|filing)\b",
    re.IGNORECASE,
)
_STANDALONE_ASSOC_RE = re.compile(r"^\s*associate\s*$", re.IGNORECASE)
_BAD_SEARCH_RETURNS = frozenset({"NO_RESULTS", "ALREADY_SEARCHED", "SEARCH_BUDGET_REACHED"})


class Node2DiscoveryResult(BaseModel):
    """Structured output of Stage 1.5 triage (initial contacts + routing hints)."""

    contacts: list[DecisionMakerContact] = Field(default_factory=list)
    official_domain: str | None = Field(
        default=None,
        description=(
            "Clean official company root URL (e.g. https://example.com); never directories "
            "or dev./staging. subdomains."
        ),
    )
    scrape_urls: list[str] = Field(
        default_factory=list,
        description=(
            "Official company URLs to inspect (prefer /team, /leadership, /about, /contact, "
            "or homepage). Never directories, Companies House, LinkedIn, google.com/goto, or "
            "dev./staging. subdomains."
        ),
    )
    extra_discovery_query: str | None = Field(
        default=None,
        description=(
            "Optional 1 search query ONLY if the brand rebranded / trades under another name "
            "or if 0 contacts were found. Otherwise null."
        ),
    )


@dataclass
class ExplorerDeps:
    """Mutable state for the isolated Stage 2 Mini-ReAct Website Explorer."""

    scrape_deps: ScrapeDeps
    allowed_host: str
    max_extra_scrapes: int
    max_links: int
    extra_scrapes: int = 0
    scrape_errors: list[str] = field(default_factory=list)


_NODE2_AGENT = Agent(
    output_type=Node2DiscoveryResult,
    instructions=(
        "You are a B2B Decision-Maker Extraction & Triage node. "
        "Extract ALL verified named human decision-makers strictly from the provided TenderBase "
        "clues, Places, Search 1, and Search 2 evidence matching the requested target roles "
        "(Founder, Owner, CEO/MD, Director, Trustee/Chair, Partner, Leadership, CFO, CTO, "
        "Bid & Tender, Procurement & Sourcing, Contracts & Commercial, Operations Head, BDM). "
        "Rules:\n"
        "- Never guess emails, phones, or URLs. Leave missing fields null.\n"
        "- Never return HR/recruiter/intern titles, standalone 'Associate' (keep 'Associate "
        "Director'), company/department names, /company/ LinkedIn URLs, or generic inboxes "
        "(info@, contact@, sales@, bids@, accounts@, support@, tender@, tenders@, property@, "
        "engineering@).\n"
        "- Skip resigned/historical/retired officers (e.g. '2013 filing', 'resigned').\n"
        "- Keep partial active contacts (verified name + role even if email/LI/phone missing).\n"
        "- Only include official company URLs in `scrape_urls`; never directories, Companies "
        "House, LinkedIn, google.com/goto, or dev./staging./test./beta./demo. subdomains.\n"
        "- Attach Places/company phone to the primary contact if no individual phone is listed.\n"
        "- Set `extra_discovery_query` ONLY if 0 contacts were found or company rebranded."
    ),
)

_WEBSITE_EXPLORER_AGENT = Agent(
    deps_type=ExplorerDeps,
    output_type=SupplierResearchResult,
    instructions=(
        "You are a focused Website Explorer node. You are given the supplier's current contacts "
        "JSON, the scraped entry page, and a numbered list of real same-host site links.\n"
        "1. Inspect the entry page and link list. Pick the pages MOST likely to reveal "
        "verified decision-makers, direct personal emails, and phone numbers (team, leadership, "
        "management, board, contact, news/appointments, about, head-office).\n"
        "2. Call `scrape_page` on the best URLs within the allowed scrape budget. Skip generic "
        "marketing/blog/product pages unless no team/contact/news page exists.\n"
        "3. Return the updated `SupplierResearchResult` combining current contacts with anything "
        "verified on the entry page and crawled pages.\n"
        "Rules:\n"
        "- Keep all valid active existing contacts.\n"
        "- Exclude HR/recruiter/intern, plain standalone 'Associate' (keep 'Associate Director'), "
        "generic inboxes (info@, sales@, contact@, bids@, accounts@, support@), and /company/ "
        "LinkedIn URLs.\n"
        "- Never guess emails, phones, or URLs. Attach the official site's general phone to the "
        "primary contact if no individual phone is listed."
    ),
)

_STAGE3_AGENT = Agent(
    output_type=SupplierResearchResult,
    instructions=(
        "You are a B2B Contact Merge node. Given the current contacts JSON plus newly fetched "
        "fallback/buyer-role search snippets, update the contacts:\n"
        "- Keep all valid active previously found contacts unless disproven.\n"
        "- Add newly discovered verified human decision-makers matching target roles "
        "(Founder, Owner, CEO/MD, Director, Trustee/Chair, Partner, Leadership, CFO, CTO, "
        "Bid & Tender, Procurement & Sourcing, Contracts & Commercial, Operations Head, BDM, "
        "General Manager, Head of Sales/Inventory/Supply Chain).\n"
        "- Skip resigned/historical officers (e.g. '2013 filing', 'resigned') and plain "
        "standalone 'Associate'.\n"
        "- Fill in direct personal emails, /in/ LinkedIn URLs, exact titles, and phones.\n"
        "- Never guess emails/URLs; exclude HR/recruiter/intern, generic inboxes, and /company/ "
        "LinkedIn URLs.\n"
        "- If no individual mobile is listed, attach the official site's general phone to the "
        "primary contact."
    ),
)

_STAGE4_AGENT = Agent(
    output_type=SupplierResearchResult,
    instructions=(
        "You are a Final LinkedIn, Email & Rescue Merge node. Given the current contacts JSON "
        "and compact LinkedIn/email/rescue search snippets, update the contacts strictly from "
        "the snippets:\n"
        "- Keep all valid existing contacts.\n"
        "- Match raw `linkedin.com/in/...` URLs and direct personal emails ONLY when the person "
        "and company clearly match.\n"
        "- Add newly verified active decision-makers if rescue snippets surfaced them.\n"
        "- Update job titles if LinkedIn gives a clearer current role.\n"
        "- Never guess URLs or emails, never return /company/ LinkedIn URLs, and never return "
        "generic inboxes."
    ),
)


@_WEBSITE_EXPLORER_AGENT.tool
async def scrape_page(ctx: RunContext[ExplorerDeps], url: str) -> str:
    """Scrape one additional same-host company page chosen from the site link list."""
    exp = ctx.deps
    if exp.extra_scrapes >= exp.max_extra_scrapes:
        return "EXPLORER_BUDGET_REACHED: Return SupplierResearchResult now."
    host = extract_official_host(url)
    if exp.allowed_host and host != exp.allowed_host:
        return f"BLOCKED_OFF_HOST: Stay on {exp.allowed_host}."
    exp.extra_scrapes += 1
    content, _, s_err = await scrape_official_page_rich(
        exp.scrape_deps, url, max_links=exp.max_links
    )
    if s_err:
        exp.scrape_errors.append(s_err)
    return content or f"SCRAPE_EMPTY: {s_err}"


def _drop_stale_and_soft_roles(
    contacts: list[DecisionMakerContact],
) -> tuple[list[DecisionMakerContact], int]:
    """Drop stale historical officers (unless founder) and standalone plain 'Associate'."""
    kept: list[DecisionMakerContact] = []
    dropped = 0
    for c in contacts:
        desig = (c.designation or "").strip()
        if _STALE_OFFICER_RE.search(desig) and "founder" not in desig.lower():
            dropped += 1
            continue
        if _STANDALONE_ASSOC_RE.match(desig):
            dropped += 1
            continue
        kept.append(c)
    return kept, dropped


def _contact_priority_score(contact: DecisionMakerContact) -> int:
    """Rank buyers/commercial/ops ahead of generic/global execs before LinkedIn lookup."""
    desig = (contact.designation or "").strip()
    if _UNRELATED_GLOBAL_RE.search(desig):
        return 3
    if _BUYER_ROLE_RE.search(desig):
        return 0
    if _PRIMARY_EXEC_RE.search(desig):
        return 1
    return 2


def _contacts_to_json(contacts: list[DecisionMakerContact]) -> str:
    return json.dumps([c.model_dump() for c in contacts], ensure_ascii=False, indent=2)


def _usage_to_stats(usage: RunUsage) -> AgentUsageStats:
    input_tokens = int(getattr(usage, "input_tokens", 0) or 0)
    output_tokens = int(getattr(usage, "output_tokens", 0) or 0)
    total_tokens = int(
        getattr(usage, "total_tokens", input_tokens + output_tokens)
        or (input_tokens + output_tokens)
    )
    return AgentUsageStats(
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        total_tokens=total_tokens,
        requests=int(getattr(usage, "requests", 0) or 0),
        tool_calls=int(getattr(usage, "tool_calls", 0) or 0),
    )


def _build_li_queries(
    missing_li: list[DecisionMakerContact], brand: str, li_slots: int
) -> list[tuple[str, str]]:
    """Fill all available li_slots with plain-linkedin queries, OR-batching the overflow."""
    if li_slots <= 0 or not missing_li:
        return []
    if len(missing_li) <= li_slots:
        return [("Enrich LI", f'"{c.contact_person_name}" {brand} linkedin') for c in missing_li]
    if li_slots == 1:
        names = " OR ".join(f'"{c.contact_person_name}"' for c in missing_li[:2])
        return [("Enrich LI", f"({names}) {brand} linkedin")]
    out = [
        ("Enrich LI", f'"{c.contact_person_name}" {brand} linkedin')
        for c in missing_li[: li_slots - 1]
    ]
    overflow = " OR ".join(
        f'"{c.contact_person_name}"' for c in missing_li[li_slots - 1 : li_slots + 1]
    )
    out.append(("Enrich LI", f"({overflow}) {brand} linkedin"))
    return out


async def run_graph_scraper(
    supplier: SupplierInput,
    settings: Settings,
    *,
    model: Model | str | None = None,
    http_client: httpx.AsyncClient | None = None,
    agent_trace_out: list[dict[str, Any]] | None = None,
) -> tuple[list[DecisionMakerContact], SupplierRunTrace]:
    """Run Hybrid Graph V3.1 for one supplier scaling dynamically to Settings limits."""
    resolved_model = resolve_llm_model(settings) if model is None else model
    own_client = http_client is None
    client = httpx.AsyncClient(timeout=25.0) if own_client else http_client
    deps = ScrapeDeps(settings=settings, http_client=client)
    run_usage = RunUsage()

    max_searches = settings.scraper_max_searches
    max_scrapes = settings.scraper_max_scrapes
    max_links = min(50, max(15, max_scrapes * 8))
    stage3_ceiling = max_searches if max_searches <= 4 else max(3, int(max_searches * 0.65))

    brand, brand_clause, loc = build_brand_clause_and_loc(supplier)
    places_summary = ""
    node2_prompt = ""
    branch_notes: list[str] = []
    scrape_errors: list[str] = []
    raw_contacts: list[DecisionMakerContact] = []
    kept: list[DecisionMakerContact] = []
    filtered_hr = 0
    filtered_generic_email = 0
    error_text: str | None = None

    try:
        # --- Stage 1: Deterministic Discovery (0 LLM tokens) ---
        q1, q2 = build_starter_queries(supplier)
        has_site_and_phone = bool(supplier.supplier_website and supplier.supplier_telephone)
        run_places = (
            settings.serper_api_key and max_searches >= 2 and not has_site_and_phone
        )
        if run_places:
            places_query = f"{supplier.name} {supplier.address}".strip()
            places_summary = await google_places_serper(
                deps, places_query, supplier_name=supplier.name
            )
        rem_after_places = max(0, max_searches - deps.serper_credits_used)
        starter_tasks = []
        if rem_after_places >= 1:
            starter_tasks.append(google_search_serper(deps, q1))
        if rem_after_places >= 2:
            starter_tasks.append(google_search_serper(deps, q2))
        starter_results = await asyncio.gather(*starter_tasks) if starter_tasks else []
        q1_res = starter_results[0] if len(starter_results) >= 1 else "SEARCH_BUDGET_REACHED"
        q2_res = starter_results[1] if len(starter_results) >= 2 else "SEARCH_BUDGET_REACHED"
        branch_notes.append(f"S1:cr={deps.serper_credits_used}/{max_searches}")

        # --- Stage 1.5: Node 2 Triage & Initial Extraction ---
        inferred_site = (
            _infer_website_from_email(supplier.supplier_email)
            if not supplier.supplier_website and supplier.supplier_email
            else ""
        )
        clue_lines = [
            f"Supplier Name: {supplier.name}",
            f"Brand: {brand}",
            f"Address: {supplier.address}",
        ]
        if supplier.supplier_website:
            clue_lines.append(f"Known Supplier Website: {supplier.supplier_website}")
        elif inferred_site:
            clue_lines.append(f"Inferred Company Website (from email domain): {inferred_site}")
        if supplier.supplier_email:
            clue_lines.append(
                f"Known Supplier Email (clue only; never save generic): {supplier.supplier_email}"
            )
        if supplier.supplier_telephone:
            clue_lines.append(f"Known Supplier Phone (clue only): {supplier.supplier_telephone}")
        node2_prompt = "\n\n".join(
            [
                "\n".join(clue_lines),
                f"[Places Result]\n{places_summary or 'NONE'}",
                f"[Search 1: {q1}]\n{q1_res}",
                f"[Search 2: {q2}]\n{q2_res}",
            ]
        )

        n2_run = await _NODE2_AGENT.run(node2_prompt, model=resolved_model)
        run_usage.incr(n2_run.usage)
        n2 = n2_run.output
        contacts, _ = _drop_stale_and_soft_roles(list(n2.contacts))
        branch_notes.append(
            f"N2:c={len(contacts)},urls={len(n2.scrape_urls)},xq={bool(n2.extra_discovery_query)}"
        )

        # --- Stage 2: Isolated Mini-ReAct Website Explorer ---
        entry_candidates = [
            supplier.supplier_website,
            n2.scrape_urls[0] if n2.scrape_urls else "",
            n2.official_domain or "",
            inferred_site,
            *(n2.scrape_urls[1:] if len(n2.scrape_urls) > 1 else []),
        ]
        entry_url = next(
            (u for u in entry_candidates if u and is_allowed_official_url(u)[0]), ""
        )
        domain_host = (
            extract_official_host(supplier.supplier_website)
            or extract_official_host(entry_url)
            or extract_official_host(n2.official_domain)
            or extract_official_host(inferred_site)
        )
        site_blocked = True
        if entry_url and max_scrapes >= 1:
            entry_content, site_links, entry_err = await scrape_official_page_rich(
                deps, entry_url, max_links=max_links
            )
            if entry_err:
                scrape_errors.append(entry_err)
            if entry_content:
                site_blocked = False
                seen_lkeys = {url_dedup_key(entry_url)}
                merged_links: list[str] = []
                for candidate in [*site_links, *n2.scrape_urls]:
                    raw_u = candidate.split(" (", 1)[0].strip()
                    if extract_official_host(raw_u) != domain_host:
                        continue
                    lk = url_dedup_key(raw_u)
                    if lk in seen_lkeys:
                        continue
                    seen_lkeys.add(lk)
                    merged_links.append(candidate)
                    if len(merged_links) >= max_links:
                        break
                extra_budget = max(0, max_scrapes - len(deps.urls_scraped))
                links_text = (
                    "\n".join(f"{i}. {lnk}" for i, lnk in enumerate(merged_links, 1))
                    or "(no additional same-host links discovered)"
                )
                exp_prompt = (
                    f"Supplier Name: {supplier.name}\nBrand: {brand}\nEntry URL: {entry_url}\n"
                    f"Remaining page scrapes allowed: {extra_budget}\n\n"
                    f"[Current Contacts JSON]\n{_contacts_to_json(contacts)}\n\n"
                    f"[Entry Page Content]\n{entry_content}\n\n"
                    f"[Same-Host Site Links]\n{links_text}"
                )
                exp_deps = ExplorerDeps(
                    scrape_deps=deps,
                    allowed_host=domain_host,
                    max_extra_scrapes=extra_budget,
                    max_links=max_links,
                )
                try:
                    exp_run = await _WEBSITE_EXPLORER_AGENT.run(
                        exp_prompt,
                        deps=exp_deps,
                        model=resolved_model,
                        usage_limits=UsageLimits(
                            request_limit=min(
                                settings.scraper_request_limit, max(2, extra_budget + 2)
                            ),
                            tool_calls_limit=min(
                                settings.scraper_tool_calls_limit, max(1, extra_budget)
                            ),
                        ),
                    )
                    run_usage.incr(exp_run.usage)
                    contacts, _ = _drop_stale_and_soft_roles(list(exp_run.output.contacts))
                    branch_notes.append(
                        f"S2:explored={exp_deps.extra_scrapes}/{extra_budget},"
                        f"links={len(merged_links)},c={len(contacts)}"
                    )
                except (UsageLimitExceeded, ModelAPIError, UnexpectedModelBehavior):
                    branch_notes.append(f"S2:limit_hit(extra={exp_deps.extra_scrapes})")
                scrape_errors.extend(exp_deps.scrape_errors)
            else:
                branch_notes.append("S2:site_blocked")
        else:
            branch_notes.append("S2:no_entry_url")

        # --- Stage 3: Role-Coverage & Blocked-Site Gate ---
        b_tasks: list[tuple[str, str]] = []
        if site_blocked and domain_host and deps.serper_credits_used < stage3_ceiling:
            b_tasks.append(
                (
                    "Site Fallback",
                    f"site:{domain_host} (team OR leadership OR director OR contact OR email)",
                )
            )
        if n2.extra_discovery_query and deps.serper_credits_used + len(b_tasks) < stage3_ceiling:
            b_tasks.append(("Extra Discovery", n2.extra_discovery_query))

        has_buyer = any(_BUYER_ROLE_RE.search(c.designation or "") for c in contacts)
        if (
            (not has_buyer or (site_blocked and len(contacts) <= 2))
            and deps.serper_credits_used + len(b_tasks) < stage3_ceiling
        ):
            buyer_q = " ".join(
                p
                for p in (
                    brand_clause,
                    "(procurement OR tender OR bid OR operations OR commercial OR CFO)",
                    "linkedin",
                    loc,
                )
                if p
            )
            b_tasks.append(("Buyer Roles", buyer_q))

        stage3_blocks: list[str] = []
        if b_tasks:
            b_results = await asyncio.gather(
                *[google_search_serper(deps, q) for _, q in b_tasks]
            )
            for (label, q), res in zip(b_tasks, b_results, strict=True):
                if res and res not in _BAD_SEARCH_RETURNS and not res.startswith("SEARCH_FAILED"):
                    stage3_blocks.append(f"[{label}: {q}]\n{res}")

        if stage3_blocks:
            s3_prompt = "\n\n".join(
                [
                    f"Supplier Name: {supplier.name}\nBrand: {brand}\nAddress: {supplier.address}",
                    f"[Current Contacts JSON]\n{_contacts_to_json(contacts)}",
                    *stage3_blocks,
                ]
            )
            s3_run = await _STAGE3_AGENT.run(s3_prompt, model=resolved_model)
            run_usage.incr(s3_run.usage)
            contacts, _ = _drop_stale_and_soft_roles(list(s3_run.output.contacts))
        branch_notes.append(f"S3:bq={len(b_tasks)},c={len(contacts)},cr={deps.serper_credits_used}")

        # --- Stage 4: Public -> Private Enrichment (scales to full Settings budget) ---
        filtered_mid, _, _ = filter_decision_makers(contacts)
        active_mid, _ = _drop_stale_and_soft_roles(filtered_mid)
        remaining = max(0, max_searches - deps.serper_credits_used)

        enrich_queries: list[tuple[str, str]] = []
        if (len(active_mid) == 0 or (len(active_mid) <= 1 and site_blocked)) and remaining >= 1:
            rescue_q = " ".join(
                p for p in (brand_clause, "(director OR partner OR manager OR team)", loc) if p
            )
            enrich_queries.append(("Rescue", rescue_q))

        missing_li = sorted(
            [c for c in active_mid if not c.linkedin],
            key=_contact_priority_score,
        )
        missing_email = any(not c.email for c in active_mid)
        after_rescue = max(0, remaining - len(enrich_queries))
        reserve_email = 1 if (missing_email and active_mid and after_rescue >= 1) else 0
        li_slots = max(0, after_rescue - reserve_email)

        enrich_queries.extend(_build_li_queries(missing_li, brand, li_slots))
        if reserve_email and deps.serper_credits_used + len(enrich_queries) < max_searches:
            if domain_host:
                enrich_queries.append(("Domain Email Sweep", f"{domain_host} email"))
            else:
                ranked_all = sorted(active_mid, key=_contact_priority_score)
                enrich_queries.append(
                    ("Enrich Email", f'"{ranked_all[0].contact_person_name}" "{brand}" email')
                )

        stage4_blocks: list[str] = []
        if enrich_queries:
            e_results = await asyncio.gather(
                *[google_search_serper(deps, q) for _, q in enrich_queries]
            )
            for (label, q), res in zip(enrich_queries, e_results, strict=True):
                if res and res not in _BAD_SEARCH_RETURNS and not res.startswith("SEARCH_FAILED"):
                    stage4_blocks.append(f"[{label}: {q}]\n{res}")

        if stage4_blocks:
            s4_prompt = "\n\n".join(
                [
                    f"Supplier Name: {supplier.name}\nBrand: {brand}",
                    f"[Current Contacts JSON]\n{_contacts_to_json(active_mid)}",
                    *stage4_blocks,
                ]
            )
            s4_run = await _STAGE4_AGENT.run(s4_prompt, model=resolved_model)
            run_usage.incr(s4_run.usage)
            contacts, _ = _drop_stale_and_soft_roles(list(s4_run.output.contacts))
        branch_notes.append(
            f"S4:miss_li={len(missing_li)},eq={len(enrich_queries)},cr={deps.serper_credits_used}"
        )

        raw_contacts = contacts
        cleaned_raw, _ = _drop_stale_and_soft_roles(raw_contacts)
        kept, filtered_hr, filtered_generic_email = filter_decision_makers(cleaned_raw)
    except Exception as exc:
        error_text = str(exc)
        if agent_trace_out is not None:
            agent_trace_out.append(
                {
                    "engine": "graph",
                    "sup_id": supplier.sup_id,
                    "supplier_name": supplier.name,
                    "supplier_address": supplier.address,
                    "instructions": "graph_v3.1",
                    "user_prompt": node2_prompt,
                    "places_precheck": places_summary,
                    "serper_credits_used": deps.serper_credits_used,
                    "branch_notes": branch_notes,
                    "scrape_errors": scrape_errors,
                    "steps": [],
                    "fallback_used": False,
                    "fallback_steps": [],
                    "raw_answer": [],
                    "filtered_answer": [],
                    "contacts_filtered_hr": 0,
                    "contacts_filtered_generic_email": 0,
                    "usage": _usage_to_stats(run_usage).model_dump(),
                    "error": error_text,
                }
            )
        raise
    finally:
        if own_client:
            await client.aclose()

    if agent_trace_out is not None:
        agent_trace_out.append(
            {
                "engine": "graph",
                "sup_id": supplier.sup_id,
                "supplier_name": supplier.name,
                "supplier_address": supplier.address,
                "instructions": "graph_v3.1",
                "user_prompt": node2_prompt,
                "places_precheck": places_summary,
                "serper_credits_used": deps.serper_credits_used,
                "branch_notes": branch_notes,
                "scrape_errors": scrape_errors,
                "steps": [],
                "fallback_used": False,
                "fallback_steps": [],
                "raw_answer": [c.model_dump() for c in raw_contacts],
                "filtered_answer": [c.model_dump() for c in kept],
                "contacts_filtered_hr": filtered_hr,
                "contacts_filtered_generic_email": filtered_generic_email,
                "usage": _usage_to_stats(run_usage).model_dump(),
                "error": error_text,
            }
        )

    trace = SupplierRunTrace(
        sup_id=supplier.sup_id,
        supplier_name=supplier.name,
        queries_run=deps.queries_run,
        urls_scraped=deps.urls_scraped,
        serper_credits_used=deps.serper_credits_used,
        contacts_kept=len(kept),
        contacts_filtered_hr=filtered_hr,
        contacts_filtered_generic_email=filtered_generic_email,
        usage=_usage_to_stats(run_usage),
        error=error_text,
    )
    return kept, trace

