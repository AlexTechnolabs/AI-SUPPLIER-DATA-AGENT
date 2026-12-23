"""System instructions and user-prompt builder aligned with the live n8n scraper."""

import re

from supplier_pipeline.core.models import SupplierInput

_LEGAL_SUFFIX_RE = re.compile(
    r"(?:[\s,]+(?:pvt|private|ltd|limited|llp|inc|incorporated|plc|llc|cio|cic|co|corp|corporation)\.?)+$",
    re.IGNORECASE,
)
_POSTCODE_RE = re.compile(r"\b([A-Z]{1,2}\d[A-Z\d]?\s?\d[A-Z]{2})\b", re.IGNORECASE)
_STREET_HINT_RE = re.compile(
    r"province|state|suite|floor|road|street|avenue|boulevard|park|house|close|lane|drive|way|court|estate|quay|yard",
    re.IGNORECASE,
)
_GENERIC_BRAND_TOKENS = frozenset(
    {
        "the", "and", "of", "for", "in", "on", "to", "a", "an",
        "ltd", "limited", "inc", "llc", "llp", "plc", "cio", "cic",
        "uk", "co", "group", "holdings", "services", "solutions",
        "international", "technologies", "technology", "engineering",
        "environmental", "management", "consulting", "consultants",
        "company", "partners", "maintenance", "resource", "resources",
        "controls", "systems", "power", "energy", "water", "tech", "bus",
    }
)
_CHARITY_NAME_RE = re.compile(r"\b(?:cio|charity|foodbank|trust|foundation)\b", re.IGNORECASE)
_PARTNERSHIP_NAME_RE = re.compile(r"\b(?:llp|partners|partnership)\b", re.IGNORECASE)


def _nice_brand_case(text: str) -> str:
    """Title-case ALL-CAPS supplier names while keeping short acronyms (ROV, USR, UK) upper."""
    if not text.isupper():
        return text
    out_words: list[str] = []
    for word in text.split():
        if len(word) <= 3 and word.isalpha() and word not in {"AND", "THE", "FOR", "GAS", "SON"}:
            out_words.append(word)
        elif word in {"AND", "THE", "OF", "FOR"}:
            out_words.append(word.lower())
        else:
            out_words.append(word.capitalize())
    return " ".join(out_words)


def _extract_brand_name(name: str) -> str:
    """Strip trailing legal entity suffixes and normalize ALL-CAPS names for cleaner search."""
    cleaned = " ".join(name.strip().split())
    brand = cleaned
    for _ in range(3):
        next_brand = _LEGAL_SUFFIX_RE.sub("", brand).strip(" ,.-")
        if next_brand == brand:
            break
        brand = next_brand
    return _nice_brand_case(brand or cleaned)


def extract_core_brand(name: str) -> str:
    """Strip trailing standalone UK only when a non-generic multi-word brand remains."""
    brand = _extract_brand_name(name)
    stripped = re.sub(r"\s+\bUK\b$", "", brand, flags=re.IGNORECASE).strip()
    if stripped and stripped != brand:
        rem_tokens = [t for t in re.findall(r"[a-z0-9]+", stripped.lower()) if len(t) >= 2]
        if len(rem_tokens) >= 2 and any(t not in _GENERIC_BRAND_TOKENS for t in rem_tokens):
            return stripped
    return brand


def extract_city_and_country(address: str) -> tuple[str, str]:
    """Best-effort city and short country parser skipping postal codes and street lines."""
    parts = [p.strip() for p in (address or "").split(",") if p.strip()]
    if not parts:
        return "", ""
    country = parts[-1]
    country_short = "UK" if country.lower() == "united kingdom" else country
    city = ""
    for part in reversed(parts[:-1]):
        if part.lower() == country.lower():
            continue
        if re.fullmatch(r"[\d\s-]+", part) or any(ch.isdigit() for ch in part):
            continue
        if _POSTCODE_RE.fullmatch(part) or _STREET_HINT_RE.search(part):
            continue
        city = part
        break
    return city, country_short


def build_brand_clause_and_loc(supplier: SupplierInput) -> tuple[str, str, str]:
    """Return (brand, brand_clause_with_acronym_or, disambiguating_location)."""
    raw_name = " ".join(supplier.name.strip().split())
    brand = extract_core_brand(raw_name)
    words = [w for w in re.findall(r"[A-Za-z]+", brand) if w.lower() not in {"and", "the", "of"}]
    # Acronym OR only when >=4 substantive words of >=3 letters (e.g. WERM, not V A Henderson).
    acronym = (
        "".join(w[0].upper() for w in words)
        if len(words) >= 4 and all(len(w) >= 3 for w in words)
        else ""
    )
    brand_clause = f'("{brand}" OR "{acronym}")' if acronym else f'"{brand}"'
    all_toks = [t for t in re.findall(r"[a-z0-9]+", brand.lower()) if len(t) >= 2]
    is_generic_or_short = len(brand) <= 8 or not any(
        t not in _GENERIC_BRAND_TOKENS for t in all_toks
    )
    city, country_short = extract_city_and_country(supplier.address)
    loc = city if (is_generic_or_short and city) else country_short
    return brand, brand_clause, loc


def build_starter_queries(supplier: SupplierInput) -> tuple[str, str]:
    """Build lab-validated Call 1 (Discovery) and Call 2 (LinkedIn) starter queries."""
    raw_name = " ".join(supplier.name.strip().split())
    _, brand_clause, loc = build_brand_clause_and_loc(supplier)
    if _CHARITY_NAME_RE.search(raw_name):
        roles = "(trustee OR chair OR CEO OR director)"
    elif _PARTNERSHIP_NAME_RE.search(raw_name):
        roles = "(partner OR director OR managing)"
    else:
        roles = '(director OR founder OR CEO OR "managing director")'
    q1 = " ".join(p for p in (brand_clause, roles, loc) if p)
    q2 = " ".join(p for p in (brand_clause, roles, "linkedin", loc) if p)
    return q1, q2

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
    "1. `google_search`: Start with `Suggested Search 1` from the user prompt (discovery with "
    "entity-aware roles + country/city). Registry/company snippets often list directors and the "
    "official domain. Never scrape directory/social domains "
    "(tracxn, zaubacorp, tofler, falconebiz, thecompanycheck, companycheck, companyshark, "
    "endole, pomanda, linkedin, facebook) "
    "— use their snippets only. Only scrape Companies House "
    "(find-and-update.company-information.service.gov.uk) as a last resort if search snippets "
    "and the official site gave no decision-makers — never spend all scrapes on registry pages.\n"
    '2. For each person found without a raw linkedin.com/in/ URL, search "<Person Name>" '
    "<Brand> linkedin (keep <Brand> unquoted). If step 1 gave no names or no raw LinkedIn URLs, "
    "run `Suggested Search 2` (plain linkedin; use site:linkedin.com/in only if noisy).\n"
    "3. `scrape_website`: Reserve at least 1 scrape for the official company website "
    "(/team, /about, or /contact, from Places, URL, or Source Root) whenever email or phone is "
    "still missing. If email is still missing after scraping the official site, you may run 1-2 "
    "targeted email searches for key decision-makers; never re-search a phone already in "
    "Places/site.\n"
    "4. You may make up to 2 independent tool calls in one step. Never repeat a query or URL, "
    "and never scrape `google.com/goto` redirect URLs.\n"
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
    q1, q2 = build_starter_queries(supplier)
    lines = [
        "Target Roles: Founder, Owner, CEO/MD, Director, Leadership Roles, CFO, CTO, "
        "Bid & Tender Roles, Procurement & Sourcing Roles, Contracts & Commercial Roles, "
        "Operations Head, BDM (return every verified person found across these roles).",
        f"Supplier Name: {supplier.name}",
        f"Brand: {extract_core_brand(supplier.name)}",
        f"Suggested Search 1: {q1}",
        f"Suggested Search 2: {q2}",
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
