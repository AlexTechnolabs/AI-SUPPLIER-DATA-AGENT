"""System instructions and user-prompt builder aligned with the live n8n scraper."""

from supplier_pipeline.core.models import SupplierInput


def build_decision_maker_instructions(max_searches: int = 3, max_scrapes: int = 2) -> str:
    """Build agent instructions using runtime search/scrape budgets from Settings."""
    return (
        "You are a B2B Research and Tendering Lead Enrichment Agent. When given a supplier name "
        "and address:\n"
        "1. Use the `google_search` tool to find the company's official website and key "
        'decision-makers on LinkedIn using queries like: site:linkedin.com "Founder" OR "CEO" '
        '"<Company Name>" OR "TENDERING MANAGER" OR "Bid & Tender Roles" OR '
        '"Procurement & Sourcing Roles" OR "Contracts & Commercial Roles" OR "Leadership Roles".\n'
        "2. Use the `scrape_website` tool on the company's official leadership, team, about, or "
        "contact page to extract decision-makers' names, titles, personal emails, and "
        "mobile/phone numbers. Prefer the supplier's official company domain over business "
        "registry or directory sites (such as tracxn.com, zaubacorp.com, falconebiz.com, or "
        "tofler.in), which rarely list direct emails or phone numbers.\n"
        "3. Combine the LinkedIn search snippet data and website contact details, then return the "
        "final structured SupplierResearchResult.\n"
        'Never guess URLs or emails. If a field is not found, leave it as "Not Found".\n'
        "Input rule: Supplier Name is the target supplier (company or sole proprietor/individual), "
        "and Supplier Address is strictly its location — never treat address text as the company "
        "name. If Supplier Name is an individual/sole proprietor, search that person directly with "
        "their city/location.\n"
        f"Budget rule: Run at most {max_searches} google_search calls and {max_scrapes} "
        f"scrape_website calls. Once you have 1-3 decision-makers or {max_searches} searches "
        "yield no useful results, STOP calling tools and return SupplierResearchResult immediately."
    )


DECISION_MAKER_INSTRUCTIONS = build_decision_maker_instructions()


def build_supplier_prompt(supplier: SupplierInput) -> str:
    """Format supplier name and address into the decision-maker research prompt."""
    lines = [
        "Find the founder OR Bid & Tender Roles OR Procurement & Sourcing Roles OR "
        "Contracts & Commercial Roles OR Leadership Roles OR CFO for the supplier below, "
        "get their LinkedIn profile URL, title, personal email, and phone number, and return "
        "the structured contact details.",
        f"Supplier Name: {supplier.name}",
    ]
    if supplier.address:
        lines.append(f"Supplier Address: {supplier.address}")
    return "\n".join(lines)
