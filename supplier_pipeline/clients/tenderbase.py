"""TenderBase 3-API protocol, temporary SQLite testing store, and live HTTP adapter."""

import asyncio
import json
import sqlite3
from collections import defaultdict
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path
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
from supplier_pipeline.core.run_logger import utc_now_iso

_DONE_STATUSES = {"Sent", "Skipped"}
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

_DEFAULT_SUPPLIERS = [
    SupplierInput(
        sup_id="SUP-1001",
        name="Apex Industrial Components",
        address="Austin, TX",
    ),
    SupplierInput(
        sup_id="SUP-1002",
        name="Nordic Precision Manufacturing",
        address="Chicago, IL",
    ),
]


class TenderBaseClient(Protocol):
    """Contract for TenderBase's 3 backend APIs (mocked locally or over HTTP)."""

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
        self, sup_id: str, is_processed: Literal[0, 1, 2]
    ) -> None:
        """Set supplier isProcessed flag (0=No, 1=Yes, 2=Not Found)."""
        ...


def _row_to_contact(row: sqlite3.Row) -> ContactRecord:
    return ContactRecord(
        contact_id=int(row["id"]),
        sup_id=row["supID"],
        contact_person_name=row["contact_person_name"],
        designation=row["designation"],
        email=row["email"],
        linkedin=row["linkedin"],
        phone_no=row["phone_no"],
        email_sent_status=row["email_sent_status"],
        linkedin_connect_status=row["linkedin_connect_status"],
        created_date=row["created_date"],
        updated_date=row["updated_date"],
    )


# shortcut: temporary SQLite store for local testing only; delete once live TenderBase APIs arrive
class LocalTenderBaseClient:
    """Temporary SQLite-backed store in data_dir for inspecting scraper & supplier connect runs."""

    def __init__(
        self,
        data_dir: Path,
        initial_suppliers: list[SupplierInput] | None = None,
    ) -> None:
        self.data_dir = data_dir
        self._db_path = data_dir / "local_testing.db"
        self._templates_path = data_dir / "templates.json"
        self._init_db(initial_suppliers)

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        # Fail fast if an external SQLite viewer holds a write lock; local DB is visualization-only.
        with closing(sqlite3.connect(self._db_path, timeout=2.0)) as conn:
            conn.execute("PRAGMA busy_timeout = 2000")
            conn.row_factory = sqlite3.Row
            with conn:
                yield conn

    def _init_db(self, initial_suppliers: list[SupplierInput] | None) -> None:
        try:
            with self._connect() as conn:
                try:
                    conn.execute("PRAGMA journal_mode = WAL")
                except sqlite3.OperationalError:
                    # Best-effort: external reader lock must not block existing DB init.
                    pass
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS suppliers (
                        sup_id TEXT PRIMARY KEY,
                        name TEXT NOT NULL,
                        address TEXT NOT NULL DEFAULT '',
                        is_processed INTEGER NOT NULL DEFAULT 0
                    )
                    """
                )
                cols = {
                    row["name"]
                    for row in conn.execute("PRAGMA table_info(suppliers)").fetchall()
                }
                if "is_processed" not in cols:
                    conn.execute(
                        "ALTER TABLE suppliers ADD COLUMN is_processed INTEGER NOT NULL DEFAULT 0"
                    )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS supplier_contacts (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        supID TEXT NOT NULL,
                        contact_person_name TEXT NOT NULL,
                        designation TEXT,
                        email TEXT,
                        linkedin TEXT,
                        phone_no TEXT,
                        email_sent_status TEXT NOT NULL DEFAULT 'Pending',
                        linkedin_connect_status TEXT NOT NULL DEFAULT 'Pending',
                        created_date TEXT NOT NULL,
                        updated_date TEXT NOT NULL
                    )
                    """
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_local_contacts_supid "
                    "ON supplier_contacts (supID)"
                )
                count = conn.execute("SELECT COUNT(*) FROM suppliers").fetchone()[0]
                if count == 0:
                    seed = _DEFAULT_SUPPLIERS if initial_suppliers is None else initial_suppliers
                    if seed:
                        conn.executemany(
                            "INSERT INTO suppliers (sup_id, name, address) VALUES (?, ?, ?)",
                            [(s.sup_id, s.name, s.address) for s in seed],
                        )
        except sqlite3.OperationalError:
            if not self._db_path.exists():
                raise

    def _load_suppliers(self, *, only_unprocessed: bool = False) -> list[SupplierInput]:
        query = "SELECT sup_id, name, address, is_processed FROM suppliers"
        if only_unprocessed:
            query += " WHERE is_processed = 0"
        query += " ORDER BY rowid ASC"
        with self._connect() as conn:
            rows = conn.execute(query).fetchall()
        return [
            SupplierInput(
                sup_id=r["sup_id"],
                name=r["name"],
                address=r["address"],
                is_processed=int(r["is_processed"]),
            )
            for r in rows
        ]

    def _load_contacts(self) -> list[ContactRecord]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM supplier_contacts ORDER BY id ASC").fetchall()
        return [_row_to_contact(r) for r in rows]

    async def mark_supplier_processed(
        self, sup_id: str, is_processed: Literal[0, 1, 2]
    ) -> None:
        try:
            with self._connect() as conn:
                conn.execute(
                    "UPDATE suppliers SET is_processed = ? WHERE sup_id = ?",
                    (is_processed, sup_id),
                )
        except sqlite3.OperationalError:
            pass

    async def fetch_pending_suppliers(
        self, page: int, page_size: int
    ) -> tuple[list[SupplierInput], bool]:
        suppliers = self._load_suppliers(only_unprocessed=True)
        contacts_by_sup: dict[str, list[ContactRecord]] = defaultdict(list)
        for row in self._load_contacts():
            contacts_by_sup[row.sup_id].append(row)

        pending: list[SupplierInput] = []
        for sup in suppliers:
            rows = contacts_by_sup.get(sup.sup_id, [])
            # Exclude suppliers only once every saved contact finished both connect channels.
            all_done = bool(rows) and all(
                r.email_sent_status in _DONE_STATUSES
                and r.linkedin_connect_status in _DONE_STATUSES
                for r in rows
            )
            if not all_done:
                pending.append(sup)

        start = max(page - 1, 0) * page_size
        end = start + page_size
        return pending[start:end], end < len(pending)

    def list_pending_supplier_connect_contacts(
        self,
    ) -> list[tuple[SupplierInput, ContactRecord]]:
        """Return saved contacts still awaiting email or LinkedIn supplier connect."""
        suppliers_by_id = {sup.sup_id: sup for sup in self._load_suppliers()}
        pending: list[tuple[SupplierInput, ContactRecord]] = []
        for row in self._load_contacts():
            if (
                row.email_sent_status in _DONE_STATUSES
                and row.linkedin_connect_status in _DONE_STATUSES
            ):
                continue
            sup = suppliers_by_id.get(
                row.sup_id,
                SupplierInput(sup_id=row.sup_id, name=row.sup_id),
            )
            pending.append((sup, row))
        return pending

    async def fetch_supplier_with_contacts(
        self, sup_id: str
    ) -> tuple[SupplierInput, list[ContactRecord]]:
        suppliers_by_id = {sup.sup_id: sup for sup in self._load_suppliers()}
        contacts = [c for c in self._load_contacts() if c.sup_id == sup_id]
        if sup_id not in suppliers_by_id and not contacts:
            raise KeyError(f"Supplier not found: {sup_id}")
        sup = suppliers_by_id.get(sup_id, SupplierInput(sup_id=sup_id, name=sup_id))
        return sup, contacts

    async def upsert_supplier_contact(self, contact: ContactRecord) -> ContactRecord:
        email_key = (contact.email or "").strip().lower()
        linkedin_key = (contact.linkedin or "").strip().lower()
        name_key = contact.contact_person_name.strip().lower()
        now = utc_now_iso()

        try:
            with self._connect() as conn:
                if not email_key and not linkedin_key:
                    # Keep distinct channel-less decision-makers separate under the same sup_id.
                    existing = conn.execute(
                        """
                        SELECT * FROM supplier_contacts
                        WHERE supID = ?
                          AND LOWER(COALESCE(email, '')) = ''
                          AND LOWER(COALESCE(linkedin, '')) = ''
                          AND LOWER(TRIM(contact_person_name)) = ?
                        LIMIT 1
                        """,
                        (contact.sup_id, name_key),
                    ).fetchone()
                else:
                    existing = conn.execute(
                        """
                        SELECT * FROM supplier_contacts
                        WHERE supID = ?
                          AND LOWER(COALESCE(email, '')) = ?
                          AND LOWER(COALESCE(linkedin, '')) = ?
                        LIMIT 1
                        """,
                        (contact.sup_id, email_key, linkedin_key),
                    ).fetchone()

                if existing is not None:
                    merged = ContactRecord(
                        contact_id=int(existing["id"]),
                        sup_id=contact.sup_id,
                        contact_person_name=contact.contact_person_name,
                        designation=contact.designation or existing["designation"],
                        email=contact.email if contact.email is not None else existing["email"],
                        linkedin=(
                            contact.linkedin
                            if contact.linkedin is not None
                            else existing["linkedin"]
                        ),
                        phone_no=(
                            contact.phone_no
                            if contact.phone_no is not None
                            else existing["phone_no"]
                        ),
                        # Never regress Sent (or Skipped when channel is still absent).
                        email_sent_status=(
                            "Sent"
                            if existing["email_sent_status"] == "Sent"
                            else (
                                "Skipped"
                                if existing["email_sent_status"] == "Skipped"
                                and not email_key
                                and contact.email_sent_status == "Pending"
                                else contact.email_sent_status
                            )
                        ),
                        linkedin_connect_status=(
                            "Sent"
                            if existing["linkedin_connect_status"] == "Sent"
                            else (
                                "Skipped"
                                if existing["linkedin_connect_status"] == "Skipped"
                                and not linkedin_key
                                and contact.linkedin_connect_status == "Pending"
                                else contact.linkedin_connect_status
                            )
                        ),
                        created_date=existing["created_date"] or now,
                        updated_date=now,
                    )
                    conn.execute(
                        """
                        UPDATE supplier_contacts
                        SET contact_person_name = ?,
                            designation = ?,
                            email = ?,
                            linkedin = ?,
                            phone_no = ?,
                            email_sent_status = ?,
                            linkedin_connect_status = ?,
                            created_date = ?,
                            updated_date = ?
                        WHERE id = ?
                        """,
                        (
                            merged.contact_person_name,
                            merged.designation,
                            merged.email,
                            merged.linkedin,
                            merged.phone_no,
                            merged.email_sent_status,
                            merged.linkedin_connect_status,
                            merged.created_date,
                            merged.updated_date,
                            existing["id"],
                        ),
                    )
                    return merged

                created = contact.model_copy(
                    update={
                        "created_date": contact.created_date or now,
                        "updated_date": now,
                    }
                )
                cursor = conn.execute(
                    """
                    INSERT INTO supplier_contacts (
                        supID, contact_person_name, designation, email, linkedin, phone_no,
                        email_sent_status, linkedin_connect_status, created_date, updated_date
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        created.sup_id,
                        created.contact_person_name,
                        created.designation,
                        created.email,
                        created.linkedin,
                        created.phone_no,
                        created.email_sent_status,
                        created.linkedin_connect_status,
                        created.created_date,
                        created.updated_date,
                    ),
                )
                if cursor.lastrowid is not None:
                    return created.model_copy(update={"contact_id": int(cursor.lastrowid)})
                return created
        except sqlite3.OperationalError:
            # Local SQLite is visualization-only; never fail pipeline runs if locked externally.
            return contact.model_copy(
                update={
                    "created_date": contact.created_date or now,
                    "updated_date": now,
                }
            )

    async def fetch_supplier_connect_templates(
        self, supplier: SupplierInput, contact: ContactRecord
    ) -> SupplierConnectTemplate:
        raw_name = contact.contact_person_name.strip()
        recipient_name = (
            raw_name if raw_name and raw_name.lower() != "not found" else supplier.name
        )
        context = defaultdict(
            str,
            {
                "sup_id": supplier.sup_id,
                "supplier_name": supplier.name,
                "contact_person_name": recipient_name,
                "designation": contact.designation or "Decision Maker",
            },
        )
        if self._templates_path.exists():
            raw = json.loads(self._templates_path.read_text(encoding="utf-8"))
            return SupplierConnectTemplate(
                email_subject=(
                    str(raw["email_subject"])
                    .replace("[name]", recipient_name)
                    .format_map(context)
                ),
                email_body=(
                    str(raw["email_body"])
                    .replace("[name]", recipient_name)
                    .format_map(context)
                ),
                linkedin_message=(
                    str(raw["linkedin_message"])
                    .replace("[name]", recipient_name)
                    .format_map(context)
                ),
            )

        return SupplierConnectTemplate(
            email_subject="Simplify Your Public Sector Tendering with Tenderbase",
            email_body=(
                f"<p>Dear {recipient_name},</p>\n\n"
                "<p>Discover relevant public sector tender opportunities and manage your "
                "bidding process efficiently with <strong>Tenderbase</strong>.</p>\n\n"
                "<p>Find opportunities, track tenders, and manage all your bids in one "
                "place.</p>\n\n"
                "<p>\n"
                '  <a href="https://tenderbase.co.uk/">Explore Tenderbase</a> |\n'
                '  <a href="https://tenderbase.co.uk/services/book-a-service">'
                "Book a Free Demo</a>\n"
                "</p>\n\n"
                "<p>Best regards,<br>Tenderbase Business Team</p>"
            ),
            linkedin_message=(
                f"Hi {recipient_name}, Tenderbase helps you find relevant public sector "
                "tenders, track opportunities and manage all your bids in one place. "
                "I'd love to connect. Book a free demo: "
                "https://tenderbase.co.uk/services/book-a-service"
            ),
        )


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
        self._api_key = settings.tenderbase_api_key
        self._transport = transport

    def _headers(self) -> dict[str, str]:
        headers = {
            # Include */* so Apache MultiViews (api.php -> text/html) does not return HTTP 406.
            "Accept": "application/json, */*;q=0.8",
            "Content-Type": "application/json",
        }
        if self._origin:
            headers["Origin"] = self._origin
        if self._api_key:
            headers["X-API-Key"] = self._api_key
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
        self, sup_id: str, is_processed: Literal[0, 1, 2]
    ) -> None:
        sup_int = self._require_positive_int_id(sup_id)
        await self._request_with_retry(
            "PUT",
            f"{self._supplier_update_path.rstrip('/')}/{sup_int}",
            json_body={"isProcessed": is_processed},
        )


def create_tenderbase_client(settings: Settings) -> TenderBaseClient:
    """Return temporary SQLite store when TENDERBASE_USE_MOCK=true, else live HTTP client."""
    if settings.tenderbase_use_mock:
        return LocalTenderBaseClient(settings.tenderbase_local_dir)
    return HttpTenderBaseClient(settings)
