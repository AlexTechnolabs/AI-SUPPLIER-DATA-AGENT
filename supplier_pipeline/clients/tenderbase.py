"""TenderBase REST API protocol and live HTTP adapter."""

import asyncio
from typing import Any, Literal, Protocol
from urllib.parse import urlsplit, urlunsplit

import httpx

from supplier_pipeline.core.config import Settings
from supplier_pipeline.core.models import (
    ContactRecord,
    SupplierConnectStatus,
    SupplierConnectTemplate,
    SupplierInput,
)

_STATUS_TO_CODE: dict[SupplierConnectStatus, int] = {
    "Pending": 0,
    "Sent": 1,
    "Skipped": 2,
    "Failed": 3,
}
_CODE_TO_STATUS: dict[int, SupplierConnectStatus] = {
    0: "Pending",
    1: "Sent",
    2: "Skipped",
    3: "Failed",
}


class TenderBaseClient(Protocol):
    """Contract for TenderBase's REST APIs."""

    async def fetch_pending_suppliers(
        self, page: int, page_size: int
    ) -> tuple[list[SupplierInput], bool]:
        """Return a page of suppliers awaiting contact discovery/supplier connect and has_more."""
        ...

    async def fetch_supplier_with_contacts(
        self, sup_id: str
    ) -> tuple[SupplierInput, list[ContactRecord]]:
        """Return one supplier and all saved contacts for that supplier."""
        ...

    async def upsert_supplier_contact(self, contact: ContactRecord) -> ContactRecord:
        """Create or update one 1-to-many contact row for a supplier and return stored state."""
        ...

    async def fetch_supplier_connect_templates(
        self, supplier: SupplierInput, contact: ContactRecord
    ) -> SupplierConnectTemplate:
        """Return personalized email and LinkedIn copy for the supplier/contact pair."""
        ...

    async def mark_supplier_processed(
        self,
        sup_id: str,
        is_processed: Literal[0, 1, 2] | None = None,
        *,
        scrape_log: dict[str, Any] | None = None,
    ) -> None:
        """Set supplier isProcessed flag (0=No, 1=Yes, 2=Not Found) and/or save scrapeLog."""
        ...


def _normalize_supplier_website(raw_url: str) -> str:
    """Normalize TenderBase supplierWebsite values and drop broken TLD-less hostnames."""
    cleaned = raw_url.strip()
    if not cleaned:
        return ""
    candidate = cleaned if "://" in cleaned else f"https://{cleaned}"
    parts = urlsplit(candidate)
    host = (parts.hostname or "").lower()
    labels = host.split(".")
    has_tld = len(labels) >= 2 and len(labels[-1]) >= 2 and not (
        labels[0] == "www" and len(labels) < 3
    )
    if parts.scheme not in {"http", "https"} or not has_tld:
        return ""
    netloc = host if parts.port is None else f"{host}:{parts.port}"
    return urlunsplit((parts.scheme, netloc, parts.path, parts.query, ""))


class HttpTenderBaseClient:
    """Live HTTP client for TenderBase's REST endpoints."""

    def __init__(
        self,
        settings: Settings,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._base_url = settings.tenderbase_base_url.rstrip("/")
        self._origin = settings.tenderbase_origin.strip()
        self._supplier_list_path = settings.tenderbase_supplier_list_path
        self._supplier_update_path = settings.tenderbase_supplier_update_path
        self._contact_upsert_path = settings.tenderbase_contact_upsert_path
        self._template_path = settings.tenderbase_template_path
        self._transport = transport

    def _headers(self) -> dict[str, str]:
        headers = {
            # Include */* so Apache MultiViews (api.php -> text/html) does not return HTTP 406.
            "Accept": "application/json, */*;q=0.8",
            "Content-Type": "application/json",
        }
        if self._origin:
            headers["Origin"] = self._origin
        return headers

    async def _request_with_retry(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        json_body: dict[str, Any] | None = None,
    ) -> httpx.Response:
        last_exc: Exception | None = None
        async with httpx.AsyncClient(
            base_url=self._base_url,
            timeout=20.0,
            headers=self._headers(),
            transport=self._transport,
        ) as client:
            for attempt in range(1, 4):
                try:
                    resp = await client.request(method, path, params=params, json=json_body)
                    if resp.status_code >= 500 and attempt < 3:
                        await asyncio.sleep(0.2 * attempt)
                        continue
                    resp.raise_for_status()
                    return resp
                except httpx.TransportError as exc:
                    last_exc = exc
                    if attempt == 3:
                        raise
                    await asyncio.sleep(0.2 * attempt)
        assert last_exc is not None
        raise last_exc

    def _parse_supplier(self, raw: dict[str, Any]) -> SupplierInput | None:
        name = str(raw.get("supplierName") or "").strip()
        if not name:
            return None
        address_parts = [
            str(raw.get(field) or "").strip(" ,")
            for field in (
                "supplierAddress",
                "supplierCity",
                "supplierPostcode",
                "supplierCountry",
            )
        ]
        return SupplierInput(
            sup_id=str(raw["supplierId"]),
            name=name,
            address=", ".join(part for part in address_parts if part),
            supplier_email=str(raw.get("supplierEmail") or "").strip(),
            supplier_telephone=str(raw.get("supplierTelephone") or "").strip(),
            supplier_website=_normalize_supplier_website(str(raw.get("supplierWebsite") or "")),
            is_processed=int(raw.get("isProcessed") or 0),
        )

    def _require_positive_int_id(self, raw_id: str) -> int:
        try:
            sup_int = int(raw_id)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"TenderBase requires a positive integer supplierId, got {raw_id!r}"
            ) from exc
        if sup_int <= 0:
            raise ValueError(
                f"TenderBase requires a positive integer supplierId, got {raw_id!r}"
            )
        return sup_int

    def _serialize_contact(
        self, contact: ContactRecord, *, include_supplier_id: bool
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {}
        if include_supplier_id:
            payload["supplierId"] = self._require_positive_int_id(contact.sup_id)

        if (contact.contact_person_name or "").strip():
            payload["personName"] = contact.contact_person_name.strip()
        if (contact.designation or "").strip():
            payload["designation"] = contact.designation.strip()
        if (contact.email or "").strip():
            payload["email"] = contact.email.strip()
        if (contact.phone_no or "").strip():
            payload["phone"] = contact.phone_no.strip()
        if (contact.linkedin or "").strip():
            payload["linkedIn"] = contact.linkedin.strip()

        payload["emailSend"] = _STATUS_TO_CODE[contact.email_sent_status]
        payload["linkedInSend"] = _STATUS_TO_CODE[contact.linkedin_connect_status]
        return payload

    def _parse_contact(self, payload: Any, fallback_contact: ContactRecord) -> ContactRecord:
        raw = (
            payload["data"]
            if isinstance(payload, dict) and isinstance(payload.get("data"), dict)
            else payload
        )
        email_sent_status = _CODE_TO_STATUS.get(
            int(raw.get("emailSend") if raw.get("emailSend") is not None else 0),
            "Pending",
        )
        linkedin_connect_status = _CODE_TO_STATUS.get(
            int(raw.get("linkedInSend") if raw.get("linkedInSend") is not None else 0),
            "Pending",
        )
        return ContactRecord(
            contact_id=(
                int(raw["contactId"])
                if raw.get("contactId") is not None
                else fallback_contact.contact_id
            ),
            sup_id=str(raw.get("supplierId") or fallback_contact.sup_id),
            contact_person_name=str(
                raw.get("personName")
                or raw.get("contactPerson")
                or fallback_contact.contact_person_name
            ),
            designation=(
                raw.get("designation")
                if raw.get("designation") is not None
                else fallback_contact.designation
            ),
            email=raw.get("email") if raw.get("email") is not None else fallback_contact.email,
            linkedin=(
                raw.get("linkedIn")
                if raw.get("linkedIn") is not None
                else fallback_contact.linkedin
            ),
            phone_no=(
                raw.get("phone") if raw.get("phone") is not None else fallback_contact.phone_no
            ),
            email_sent_status=email_sent_status,
            linkedin_connect_status=linkedin_connect_status,
            created_date=raw.get("createdAt") or fallback_contact.created_date,
            updated_date=raw.get("updatedAt") or fallback_contact.updated_date,
        )

    def _parse_template(self, payload: Any) -> SupplierConnectTemplate:
        data = (
            payload["data"]
            if isinstance(payload, dict) and isinstance(payload.get("data"), dict)
            else payload
        )
        return SupplierConnectTemplate(
            email_subject=str(data["email"]["subject"]),
            email_body=str(data["email"]["body"]),
            linkedin_message=str(data["linkedIn"]["message"]),
        )

    async def fetch_pending_suppliers(
        self, page: int, page_size: int
    ) -> tuple[list[SupplierInput], bool]:
        resp = await self._request_with_retry(
            "GET",
            self._supplier_list_path,
            params={"page": page, "perPage": min(page_size, 500)},
        )
        payload = resp.json()
        items = payload.get("data") or []
        pagination = payload.get("pagination") or {}
        parsed = [sup for item in items if (sup := self._parse_supplier(item)) is not None]
        has_more = bool(items) and int(pagination.get("page", page)) < int(
            pagination.get("total_pages", page)
        )
        return parsed, has_more

    async def fetch_supplier_with_contacts(
        self, sup_id: str
    ) -> tuple[SupplierInput, list[ContactRecord]]:
        sup_int = self._require_positive_int_id(sup_id)
        resp = await self._request_with_retry(
            "GET",
            f"{self._supplier_update_path.rstrip('/')}/{sup_int}",
        )
        payload = resp.json()
        raw_sup = (
            payload["data"]
            if isinstance(payload, dict) and isinstance(payload.get("data"), dict)
            else payload
        )
        sup = self._parse_supplier(raw_sup) or SupplierInput(
            sup_id=str(sup_int),
            name=f"Supplier {sup_int}",
            is_processed=int(raw_sup.get("isProcessed") or 0),
        )
        raw_contacts = raw_sup.get("contacts") or []
        contacts = [
            self._parse_contact(
                item,
                ContactRecord(
                    sup_id=sup.sup_id,
                    contact_person_name=str(
                        item.get("personName") or item.get("contactPerson") or sup.name
                    ),
                ),
            )
            for item in raw_contacts
            if isinstance(item, dict)
        ]
        return sup, contacts

    async def upsert_supplier_contact(self, contact: ContactRecord) -> ContactRecord:
        if contact.contact_id is None:
            resp = await self._request_with_retry(
                "POST",
                self._contact_upsert_path,
                json_body=self._serialize_contact(contact, include_supplier_id=True),
            )
        else:
            resp = await self._request_with_retry(
                "PUT",
                f"{self._contact_upsert_path.rstrip('/')}/{contact.contact_id}",
                json_body=self._serialize_contact(contact, include_supplier_id=False),
            )
        return self._parse_contact(resp.json(), contact)

    async def fetch_supplier_connect_templates(
        self, supplier: SupplierInput, contact: ContactRecord
    ) -> SupplierConnectTemplate:
        raw_name = (contact.contact_person_name or "").strip()
        contact_name = (
            raw_name if raw_name and raw_name.lower() != "not found" else supplier.name.strip()
        )[:100]
        resp = await self._request_with_retry(
            "POST",
            self._template_path,
            json_body={"contactName": contact_name},
        )
        return self._parse_template(resp.json())

    async def mark_supplier_processed(
        self,
        sup_id: str,
        is_processed: Literal[0, 1, 2] | None = None,
        *,
        scrape_log: dict[str, Any] | None = None,
    ) -> None:
        if is_processed is None and scrape_log is None:
            raise ValueError("At least one of is_processed or scrape_log must be provided")
        sup_int = self._require_positive_int_id(sup_id)
        json_body: dict[str, Any] = {}
        if is_processed is not None:
            json_body["isProcessed"] = is_processed
        if scrape_log is not None:
            json_body["scrapeLog"] = scrape_log
        await self._request_with_retry(
            "PUT",
            f"{self._supplier_update_path.rstrip('/')}/{sup_int}",
            json_body=json_body,
        )


def create_tenderbase_client(settings: Settings) -> TenderBaseClient:
    """Return the live TenderBase HTTP client."""
    return HttpTenderBaseClient(settings)
