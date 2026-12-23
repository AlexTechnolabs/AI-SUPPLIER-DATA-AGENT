"""System instructions and user-prompt builder aligned with the live n8n scraper."""

import re

from supplier_pipeline.core.models import SupplierInput

_LEGAL_SUFFIX_RE = re.compile(
    r"(?:[\s,]+(?:pvt|private|ltd|limited|llp|inc|incorporated|plc|llc|co|corp|corporation)\.?)+$",
    re.IGNORECASE,
)


def _extract_brand_name(name: str) -> str:
    """Strip trailing legal entity suffixes to produce a clean search brand name."""
    cleaned = " ".join(name.strip().split())
    brand = _LEGAL_SUFFIX_RE.sub("", cleaned).strip(" ,.-")
    return brand or cleaned

_FREE_EMAIL_DOMAINS = frozenset(
    {
        "gmail.com",
        "googlemail.com",
        "yahoo.com",
        "outlook.com",
        "hotmail.com",
        "live.com",
        "icloud.com",
        "aol.com",
        "proton.me",
        "protonmail.com",
        "legalmail.it",
    }
)


def _infer_website_from_email(email: str) -> str:
    """Return https://<domain> for corporate emails; skip free/webmail providers."""
    cleaned = email.strip().lower()
    if "@" not in cleaned:
        return ""
    domain = cleaned.rsplit("@", 1)[1].strip(".")
    if not domain or "." not in domain or domain in _FREE_EMAIL_DOMAINS:
        return ""
    return f"https://{domain}"


DECISION_MAKER_INSTRUCTIONS = (
    "You are a B2B Research and Tendering Lead Enrichment Agent. "
    "Find all verified decision-makers matching the target roles requested in the user prompt "
    "— do not skip any verified role holder.\n"
    "Method:\n"
    '1. `google_search`: Search "<Brand>" (CEO OR director OR owner OR founder) '
    "(add city if helpful; drop city if no results). Registry/company snippets often list "
    "directors and the official domain. Never scrape directory/social domains "
    "(tracxn, zaubacorp, tofler, falconebiz, thecompanycheck, companycheck, linkedin, facebook) "
    "— use their snippets only.\n"
    '2. For each name found, start with "<Person Name>" <Brand> linkedin '
    "(keep <Brand> unquoted); use site:linkedin.com/in only if plain results are noisy. "
    'If step 1 gave no names, search: "<Brand>" (founder OR director OR CEO OR MD OR CTO) '
    "linkedin (or site:linkedin.com/in if noisy).\n"
    "3. `scrape_website`: Check the official homepage, /team, /about, or /contact only if the "
    "domain is known and email/phone is still missing. Don't re-search emails/phones already "
    "found on the official site or Places.\n"
    "4. You may make up to 2 independent tool calls in one step. Never repeat a query or URL.\n"
    "Rules:\n"
    "- Quote only <Brand> or <Person Name>, never street addresses, bare domains, or legal "
    "suffixes.\n"
    "- Keep any person whose evidence ties them to this company even with partial info "
    "(missing email/phone/LinkedIn is fine; use null — never return [] if a verified lead "
    "exists).\n"
    "- Never guess URLs or emails. Exclude HR/recruiter/intern titles, company/department names, "
    "/company/ LinkedIn URLs, and generic inboxes (info@, contact@, sales@, bids@, accounts@, "
    "support@).\n"
    "- If no individual mobile is listed, attach the official site's general phone to the "
    "primary contact.\n"
    "- Respect the Budget line in the prompt; stop once the key target roles are covered, and "
    "return all verified leads before budget runs out."
)


def build_supplier_prompt(
    supplier: SupplierInput,
    places_summary: str = "",
    *,
    max_searches: int | None = None,
    max_scrapes: int | None = None,
) -> str:
    """Format supplier metadata, known TenderBase clues, Places lead, and live budget."""
    lines = [
        "Target Roles: Founder, Owner, CEO/MD, Director, Leadership Roles, CFO, CTO, "
        "Bid & Tender Roles, Procurement & Sourcing Roles, Contracts & Commercial Roles, "
        "Operations Head, BDM (return every verified person found across these roles).",
        f"Supplier Name: {supplier.name}",
        f"Brand: {_extract_brand_name(supplier.name)}",
    ]
    if supplier.address:
        lines.append(f"Supplier Address: {supplier.address}")
    if supplier.supplier_website:
        lines.append(f"Known Supplier Website: {supplier.supplier_website}")
    else:
        inferred_site = _infer_website_from_email(supplier.supplier_email)
        if inferred_site:
            lines.append(f"Inferred Company Website (from supplier email domain): {inferred_site}")
    if supplier.supplier_email:
        lines.append(
            "Known Supplier Email (clue only — keep if it belongs to a real decision-maker; "
            f"never save generic inboxes): {supplier.supplier_email}"
        )
    if supplier.supplier_telephone:
        lines.append(f"Known Supplier Phone (clue only): {supplier.supplier_telephone}")
    if places_summary:
        lines.append(
            "Google Business Profile candidates (use if brand/region fits; if unclear, do at most "
            "1 quick check or ignore and search normally):\n" + places_summary
        )
    budget_parts: list[str] = []
    if max_searches is not None:
        budget_parts.append(f"{max_searches} searches")
    if max_scrapes is not None:
        budget_parts.append(f"{max_scrapes} website scrapes")
    if budget_parts:
        lines.append(f"Budget: up to {' and '.join(budget_parts)}.")
    return "\n".join(lines)
