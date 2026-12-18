"""TenderBase 3-API protocol, temporary SQLite testing store, and live HTTP adapter."""

import asyncio
import json
import sqlite3
from collections import defaultdict
from collections.abc import Iterator
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Any, Protocol

import httpx

from supplier_pipeline.core.config import Settings
from supplier_pipeline.core.models import (
    ContactRecord,
    OutreachTemplate,
    SupplierInput,
)
from supplier_pipeline.core.run_logger import utc_now_iso

_DONE_STATUSES = {"Sent", "Skipped"}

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
        """Return a page of suppliers awaiting contact discovery/outreach and has_more flag."""
        ...

    async def upsert_supplier_contact(self, contact: ContactRecord) -> ContactRecord:
        """Create or update one 1-to-many contact row for a supplier and return stored state."""
        ...

    async def fetch_outreach_templates(
        self, supplier: SupplierInput, contact: ContactRecord
    ) -> OutreachTemplate:
        """Return personalized email and LinkedIn copy for the supplier/contact pair."""
        ...


def _row_to_contact(row: sqlite3.Row) -> ContactRecord:
    return ContactRecord(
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
    """Temporary SQLite-backed store in data_dir for inspecting scraper & outreach runs."""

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
                        address TEXT NOT NULL DEFAULT ''
                    )
                    """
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

    def _load_suppliers(self) -> list[SupplierInput]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT sup_id, name, address FROM suppliers ORDER BY rowid ASC"
            ).fetchall()
        return [
            SupplierInput(sup_id=r["sup_id"], name=r["name"], address=r["address"])
            for r in rows
        ]

    def _load_contacts(self) -> list[ContactRecord]:
        with self._connect() as conn:
            rows = conn.execute("SELECT * FROM supplier_contacts ORDER BY id ASC").fetchall()
        return [_row_to_contact(r) for r in rows]

    async def fetch_pending_suppliers(
        self, page: int, page_size: int
    ) -> tuple[list[SupplierInput], bool]:
        suppliers = self._load_suppliers()
        contacts_by_sup: dict[str, list[ContactRecord]] = defaultdict(list)
        for row in self._load_contacts():
            contacts_by_sup[row.sup_id].append(row)

        pending: list[SupplierInput] = []
        for sup in suppliers:
            rows = contacts_by_sup.get(sup.sup_id, [])
            # Exclude suppliers only once every saved contact finished both outreach channels.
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

    def list_pending_outreach_contacts(self) -> list[tuple[SupplierInput, ContactRecord]]:
        """Return saved contacts still awaiting email or LinkedIn outreach."""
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
                conn.execute(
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
                return created
        except sqlite3.OperationalError:
            # Local SQLite is visualization-only; never fail pipeline runs if locked externally.
            return contact.model_copy(
                update={
                    "created_date": contact.created_date or now,
                    "updated_date": now,
                }
            )

    async def fetch_outreach_templates(
        self, supplier: SupplierInput, contact: ContactRecord
    ) -> OutreachTemplate:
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
            return OutreachTemplate(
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

        return OutreachTemplate(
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


class HttpTenderBaseClient:
    """Live HTTP client for TenderBase's 3 REST endpoints."""

    def __init__(
        self,
        settings: Settings,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self._base_url = settings.tenderbase_base_url.rstrip("/")
        self._supplier_list_path = settings.tenderbase_supplier_list_path
        self._contact_upsert_path = settings.tenderbase_contact_upsert_path
        self._template_path = settings.tenderbase_template_path
        self._api_key = settings.tenderbase_api_key
        self._transport = transport

    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json"}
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

    # shortcut: placeholder TenderBase field mapping, update once live client API spec arrives
    def _parse_supplier(self, raw: dict[str, Any]) -> SupplierInput:
        return SupplierInput(
            sup_id=str(raw.get("supID") or raw.get("sup_id") or ""),
            name=str(raw["name"]),
            address=str(raw.get("address") or ""),
        )

    def _serialize_contact(self, contact: ContactRecord) -> dict[str, Any]:
        return {
            "supID": contact.sup_id,
            "contact_person_name": contact.contact_person_name,
            "designation": contact.designation,
            "email": contact.email,
            "linkedin": contact.linkedin,
            "phone_no": contact.phone_no,
            "email_sent_status": contact.email_sent_status,
            "linkedin_connect_status": contact.linkedin_connect_status,
            "created_date": contact.created_date,
            "updated_date": contact.updated_date,
        }

    def _parse_contact(self, raw: dict[str, Any]) -> ContactRecord:
        normalized = dict(raw)
        if "supID" in normalized and "sup_id" not in normalized:
            normalized["sup_id"] = normalized.pop("supID")
        return ContactRecord.model_validate(normalized)

    def _parse_template(self, raw: dict[str, Any]) -> OutreachTemplate:
        return OutreachTemplate(
            email_subject=str(raw["email_subject"]),
            email_body=str(raw["email_body"]),
            linkedin_message=str(raw["linkedin_message"]),
        )

    async def fetch_pending_suppliers(
        self, page: int, page_size: int
    ) -> tuple[list[SupplierInput], bool]:
        resp = await self._request_with_retry(
            "GET",
            self._supplier_list_path,
            params={"page": page, "page_size": page_size},
        )
        data = resp.json()
        if isinstance(data, list):
            return [self._parse_supplier(item) for item in data], False
        items = data.get("suppliers") or data.get("items") or data.get("data") or []
        has_more = bool(data.get("has_more", False))
        return [self._parse_supplier(item) for item in items], has_more

    async def upsert_supplier_contact(self, contact: ContactRecord) -> ContactRecord:
        resp = await self._request_with_retry(
            "POST",
            self._contact_upsert_path,
            json_body=self._serialize_contact(contact),
        )
        return self._parse_contact(resp.json())

    async def fetch_outreach_templates(
        self, supplier: SupplierInput, contact: ContactRecord
    ) -> OutreachTemplate:
        resp = await self._request_with_retry(
            "POST",
            self._template_path,
            json_body={
                "supID": supplier.sup_id,
                "supplier_name": supplier.name,
                "contact_person_name": contact.contact_person_name,
                "designation": contact.designation or "",
            },
        )
        return self._parse_template(resp.json())


def create_tenderbase_client(settings: Settings) -> TenderBaseClient:
    """Return temporary SQLite store when TENDERBASE_USE_MOCK=true, else live HTTP client."""
    if settings.tenderbase_use_mock:
        return LocalTenderBaseClient(settings.tenderbase_local_dir)
    return HttpTenderBaseClient(settings)
