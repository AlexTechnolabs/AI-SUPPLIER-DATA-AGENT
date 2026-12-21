"""System instructions and user-prompt builder aligned with the live n8n scraper."""

from supplier_pipeline.core.models import SupplierInput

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
    "3. Combine the LinkedIn search snippet data and website details, then return the final "
    "structured contact record (if the official website lists a general contact mobile/phone "
    "number and no individual phone is listed, attach it to the primary decision-maker).\n"
    'Never guess URLs or emails. If a field is not found, leave it as "Not Found".'
)


def build_supplier_prompt(supplier: SupplierInput) -> str:
    """Format supplier name and address into the decision-maker research prompt."""
    lines = [
        "Find the founder OR Bid & Tender Roles OR Procurement & Sourcing Roles OR "
        "Contracts & Commercial Roles OR Leadership Roles OR CFO for the supplier below, "
        "get their LinkedIn profile URL, title, contact email, and mobile/phone number, and return "
        "the structured contact details.",
        f"Supplier Name: {supplier.name}",
    ]
    if supplier.address:
        lines.append(f"Supplier Address: {supplier.address}")
    return "\n".join(lines)
