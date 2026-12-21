"""System instructions and user-prompt builder aligned with the live n8n scraper."""

from supplier_pipeline.core.models import SupplierInput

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
    "You are a B2B Research and Tendering Lead Enrichment Agent. When given a company name, "
    "address, country, city, pin-code or target role:\n"
    "1. Use the `google_search` tool to find the company's official website and key "
    'decision-makers on LinkedIn using queries like: site:linkedin.com "Founder" OR "CEO" '
    '"<Company Name>" OR "TENDERING MANAGER" OR "Bid & Tender Roles" OR '
    '"Procurement & Sourcing Roles" OR "Contracts & Commercial Roles" OR "Leadership Roles".\n'
    "2. Use the `scrape_website` tool on the company's official homepage or /about or /contact "
    "page to understand their product, value proposition, and contact details (email and "
    "mobile/phone number).\n"
    "3. Combine the LinkedIn search snippet data and website details, then return up to 3 "
    "verified named human decision-makers discovered (Founder, Director, CTO, BDM, Operations, "
    "Bid/Procurement) — never company/department names or /company/ LinkedIn URLs, and do not "
    "drop a valid second contact. Never return generic emails like info@, contact@, sales@, "
    "bids@, accounts@, or support@: if a known supplier email looks like a person, verify their "
    "full name, senior role, and /in/ LinkedIn before saving; if it is generic, use its domain "
    "only to find decision-makers and run 1 targeted search "
    '("<Person Name>" "<Company>" email or "@<domain>") for a direct personal email/mobile '
    'before leaving email as "Not Found". If the official website lists a general contact '
    "mobile/phone number and no individual mobile is listed, attach it to the primary "
    "decision-maker.\n"
    'Never guess URLs or emails. If a field is not found, leave it as "Not Found". '
    "Do not scrape linkedin.com or CAPTCHA registry sites (use search snippets for those), "
    "and stop calling tools once verified contacts and personal email checks are complete "
    "or 2 search turns find no web presence."
)


def build_supplier_prompt(supplier: SupplierInput, places_summary: str = "") -> str:
    """Format supplier metadata, known TenderBase clues, and Places lead into the prompt."""
    lines = [
        "Find the founder OR Bid & Tender Roles OR Procurement & Sourcing Roles OR "
        "Contracts & Commercial Roles OR Leadership Roles OR CFO for the supplier below, "
        "get their LinkedIn profile URL, title, direct personal email "
        "(not generic info@/contact@), and mobile/phone number, and return "
        "the structured contact details.",
        f"Supplier Name: {supplier.name}",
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
            "Known Supplier Email (clue only — verify person & role on LinkedIn/website; "
            f"never save generic inboxes): {supplier.supplier_email}"
        )
    if supplier.supplier_telephone:
        lines.append(f"Known Supplier Phone (clue only): {supplier.supplier_telephone}")
    if places_summary:
        lines.append(
            "Google Business Profile candidates (verify name and address match before using):\n"
            + places_summary
        )
    return "\n".join(lines)
