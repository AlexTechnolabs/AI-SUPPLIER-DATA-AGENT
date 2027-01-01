"""Pydantic schemas shared across API, TenderBase client, scraper, and supplier connect."""

from typing import Literal

from pydantic import AliasChoices, BaseModel, ConfigDict, Field, field_validator, model_validator

SupplierConnectStatus = Literal["Pending", "Sent", "Failed", "Skipped"]
JobStatus = Literal["queued", "running", "completed", "stopped_rate_limit", "failed"]
ResolvedMode = Literal["tenderbase", "input"]


def _coerce_optional_sup_id(value: object) -> object:
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    return value


def _coerce_optional_sup_ids(value: object) -> object:
    if value is None or not isinstance(value, list):
        return value
    cleaned: list[str] = []
    seen: set[str] = set()
    for item in value:
        coerced = _coerce_optional_sup_id(item)
        if not isinstance(coerced, str):
            return value
        text = coerced.strip()
        if text and text not in seen:
            seen.add(text)
            cleaned.append(text)
    return cleaned or None


def _dedup_positive_int_ids(value: object) -> object:
    if value is None or not isinstance(value, list):
        return value
    cleaned: list[int] = []
    seen: set[int] = set()
    for item in value:
        if isinstance(item, bool) or not isinstance(item, int) or item < 1:
            raise ValueError("contact_id entries must be positive integers")
        if item not in seen:
            seen.add(item)
            cleaned.append(item)
    return cleaned or None


def _merge_str_ids(single: str | None, many: list[str] | None) -> list[str]:
    merged: list[str] = []
    seen: set[str] = set()
    for raw in [*([] if single is None else [single]), *(many or [])]:
        text = raw.strip()
        if text and text not in seen:
            seen.add(text)
            merged.append(text)
    return merged


def _coerce_sup_id_or_list(value: object) -> object:
    if value is None:
        return None
    if isinstance(value, list):
        return _coerce_optional_sup_ids(value)
    coerced = _coerce_optional_sup_id(value)
    if isinstance(coerced, str):
        return coerced.strip() or None
    return value


def _coerce_contact_id_or_list(value: object) -> object:
    if value is None:
        return None
    if isinstance(value, list):
        return _dedup_positive_int_ids(value)
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        raise ValueError("contact_id must be a positive integer or list of positive integers")
    return value


class SupplierInput(BaseModel):
    """Supplier metadata from TenderBase Supplier List API or direct JSON request."""

    model_config = ConfigDict(populate_by_name=True)

    sup_id: str = Field(
        default="",
        validation_alias=AliasChoices("sup_id", "supplierId"),
        description=(
            "TenderBase positive integer supplierId (e.g. '347287' or 347287) in live mode; "
            "optional in local mock mode."
        ),
    )

    @field_validator("sup_id", mode="before")
    @classmethod
    def _coerce_sup_id(cls, value: object) -> object:
        return _coerce_optional_sup_id(value)
    name: str = Field(
        min_length=1,
        description="Official company or supplier name to research.",
    )
    address: str = Field(
        default="",
        description="Supplier address/city/postcode/country to disambiguate search results.",
    )
    supplier_email: str = Field(
        default="",
        description=(
            "Optional known supplier email clue from TenderBase (may be generic or personal)."
        ),
    )
    supplier_telephone: str = Field(
        default="",
        description="Optional known supplier telephone clue from TenderBase.",
    )
    supplier_website: str = Field(
        default="",
        description="Optional known supplier website URL clue from TenderBase.",
    )
    is_processed: int = Field(
        default=0,
        description=(
            "TenderBase isProcessed flag (0=Not processed, 1=Processed with contacts, 2=Not found)."
        ),
    )


class DecisionMakerContact(BaseModel):
    """Senior decision-maker contact record extracted from LinkedIn and the company website."""

    contact_person_name: str = Field(
        min_length=1,
        description="Full name of the decision-maker.",
    )
    designation: str = Field(
        min_length=1,
        description="Job title or role at the company.",
    )
    email: str | None = Field(
        default=None,
        description=(
            "Decision-maker's direct personal/work email (e.g. firstname@domain; never generic "
            "inboxes like info@, contact@, sales@, support@), or 'Not Found'."
        ),
    )
    linkedin: str | None = Field(
        default=None,
        description="LinkedIn profile URL (/in/...), or 'Not Found'.",
    )
    phone_no: str | None = Field(
        default=None,
        description=(
            "Direct mobile or official company contact mobile/phone number (with country code "
            "when available) from LinkedIn or the company website, or 'Not Found'."
        ),
    )


class SupplierResearchResult(BaseModel):
    """Structured output returned by the PydanticAI decision-maker agent."""

    contacts: list[DecisionMakerContact] = Field(default_factory=list)


class ContactRecord(BaseModel):
    """Row contract matching TenderBase `supplier_contacts` (1-to-many per `sup_id`)."""

    contact_id: int | None = None
    sup_id: str
    contact_person_name: str
    designation: str | None = None
    email: str | None = None
    linkedin: str | None = None
    phone_no: str | None = None
    email_sent_status: SupplierConnectStatus = "Pending"
    linkedin_connect_status: SupplierConnectStatus = "Pending"
    created_date: str | None = None
    updated_date: str | None = None


class SupplierConnectTemplate(BaseModel):
    """Dynamic email and LinkedIn copy returned by TenderBase Template API."""

    email_subject: str
    email_body: str
    linkedin_message: str


def _validate_input_mode_targets(
    mode: str,
    suppliers: list[SupplierInput] | None,
    sup_id: str | list[str] | None = None,
) -> None:
    if mode == "input" and not suppliers and not sup_id:
        raise ValueError("suppliers or sup_id must be provided when mode='input'")


class PipelineRequest(BaseModel):
    """Internal job payload consumed by PipelineWorker across all pipeline routes."""

    mode: Literal["auto", "tenderbase", "input"] = "auto"
    suppliers: list[SupplierInput] | None = None
    max_pages: int = Field(default=5, ge=1, le=50)
    supplier_limit: int | None = Field(default=None, ge=1, le=50)
    run_scrape: bool = True
    run_supplier_connect: bool = True
    supplier_connect_limit: int | None = Field(default=None, ge=1)
    dry_run: bool | None = None
    source_job_id: str | None = None
    sup_id: str | None = None
    sup_ids: list[str] | None = None
    contact_id: int | None = Field(default=None, ge=1)
    contact_ids: list[int] | None = None

    def effective_sup_ids(self) -> list[str]:
        """Return deduplicated supplier IDs combining sup_id and sup_ids in order."""
        return _merge_str_ids(self.sup_id, self.sup_ids)

    def effective_contact_ids(self) -> list[int]:
        """Return deduplicated contact IDs combining contact_id and contact_ids in order."""
        single = [] if self.contact_id is None else [self.contact_id]
        return list(dict.fromkeys([*single, *(self.contact_ids or [])]))

    @model_validator(mode="after")
    def _validate_input_mode(self) -> "PipelineRequest":
        # Explicit "input" mode has no TenderBase fallback, so require at least one target.
        _validate_input_mode_targets(
            self.mode, self.suppliers, self.effective_sup_ids() or None
        )
        return self

    def resolve_mode(self) -> ResolvedMode:
        """Resolve effective pipeline mode from explicit mode and provided inputs."""
        if self.mode == "tenderbase":
            return "tenderbase"
        if (
            self.mode == "input"
            or self.suppliers
            or self.source_job_id
            or self.sup_id
            or self.sup_ids
            or self.contact_id
            or self.contact_ids
        ):
            return "input"
        return "tenderbase"


class FullPipelineRequest(BaseModel):
    """Public request body for `POST /run-supplier-pipeline` (batch or direct list)."""

    model_config = ConfigDict(
        populate_by_name=True,
        json_schema_extra={
            "examples": [
                {
                    "mode": "tenderbase",
                    "max_pages": 1,
                    "supplier_limit": 10,
                },
                {"sup_id": "347287"},
                {
                    "mode": "input",
                    "suppliers": [
                        {
                            "sup_id": "347287",
                            "name": "PDL MARINE LIMITED",
                            "address": "42 Flathouse Road, Portsmouth, PO1 4QJ, United Kingdom",
                        }
                    ],
                },
            ]
        },
    )

    mode: Literal["auto", "tenderbase", "input"] = Field(
        default="auto",
        description=(
            "Supplier source: 'tenderbase' pulls pending suppliers from TenderBase API; "
            "'input' uses manual 'suppliers' list; 'auto' (default) uses 'tenderbase' "
            "unless 'suppliers' is provided."
        ),
    )
    sup_id: str | list[str] | None = Field(
        default=None,
        validation_alias=AliasChoices("sup_id", "supplierId"),
        description=(
            "Optional TenderBase supplierId as a single ID (e.g. '347287' or 347287) or a list "
            "of up to 50 IDs (e.g. ['347287', '347288']): fetches each via "
            "GET /api/supplier/{supplierId}; scrapes only when isProcessed=0 and contacts=[], "
            "then runs supplier connect."
        ),
    )
    suppliers: list[SupplierInput] | None = Field(
        default=None,
        description=(
            "Manual supplier list (required when mode='input'; omit or null for "
            "TenderBase batch mode)."
        ),
    )
    max_pages: int = Field(
        default=5,
        ge=1,
        le=50,
        description=(
            "Max pages (1-50) to fetch from TenderBase GET /api/suppliers in 'tenderbase' mode."
        ),
    )
    supplier_limit: int = Field(
        default=25,
        ge=1,
        le=50,
        description=(
            "Max suppliers (1-50) to fetch & scrape from TenderBase in this job "
            "(controls GET /api/suppliers perPage)."
        ),
    )
    supplier_connect_limit: int | None = Field(
        default=None,
        ge=1,
        description=(
            "Optional max contacts to message in this job; omit or null (default) to connect "
            "ALL discovered contacts, stopping immediately on Unipile 422."
        ),
    )
    dry_run: bool | None = Field(
        default=None,
        description=(
            "Test flag (default: false). Set true to scrape & save contacts "
            "without sending real emails or LinkedIn invites."
        ),
    )

    @field_validator("sup_id", mode="before")
    @classmethod
    def _coerce_sup_id(cls, value: object) -> object:
        return _coerce_sup_id_or_list(value)

    def effective_sup_ids(self) -> list[str]:
        """Return deduplicated supplier IDs from scalar or list sup_id in order."""
        if isinstance(self.sup_id, list):
            return _merge_str_ids(None, self.sup_id)
        return _merge_str_ids(self.sup_id, None)

    @model_validator(mode="after")
    def _validate_input_mode(self) -> "FullPipelineRequest":
        if isinstance(self.sup_id, str):
            self.sup_id = self.sup_id.strip() or None
        sups = self.effective_sup_ids()
        if len(sups) > 50:
            raise ValueError("sup_id list cannot exceed 50 suppliers per job")
        _validate_input_mode_targets(self.mode, self.suppliers, sups or None)
        return self

    def to_pipeline_request(self) -> PipelineRequest:
        """Convert to a full scrape+supplier connect PipelineRequest."""
        sups = self.effective_sup_ids()
        return PipelineRequest(
            mode=self.mode,
            suppliers=self.suppliers,
            max_pages=self.max_pages,
            supplier_limit=self.supplier_limit,
            run_scrape=True,
            run_supplier_connect=True,
            supplier_connect_limit=self.supplier_connect_limit,
            dry_run=self.dry_run,
            sup_id=sups[0] if len(sups) == 1 else None,
            sup_ids=sups or None,
        )


class ScraperRequest(BaseModel):
    """Request body for `POST /run-scraper` (Workflow 1 discovery & save only)."""

    model_config = ConfigDict(
        populate_by_name=True,
        json_schema_extra={
            "examples": [
                {"mode": "tenderbase", "max_pages": 1, "supplier_limit": 25},
                {"sup_id": "347287"},
                {
                    "mode": "input",
                    "suppliers": [
                        {
                            "sup_id": "347287",
                            "name": "PDL MARINE LIMITED",
                            "address": "42 Flathouse Road, Portsmouth, PO1 4QJ, United Kingdom",
                        }
                    ],
                },
            ]
        },
    )

    mode: Literal["auto", "tenderbase", "input"] = Field(
        default="auto",
        description=(
            "Supplier source: 'tenderbase' pulls pending suppliers from TenderBase API; "
            "'input' uses manual 'suppliers' list; 'auto' (default) uses 'tenderbase' "
            "unless 'suppliers' is provided."
        ),
    )
    sup_id: str | list[str] | None = Field(
        default=None,
        validation_alias=AliasChoices("sup_id", "supplierId"),
        description=(
            "Optional TenderBase supplierId as a single ID (e.g. '347287' or 347287) or a list "
            "of up to 50 IDs (e.g. ['347287', '347288']): fetches each via "
            "GET /api/supplier/{supplierId}; scrapes only when isProcessed=0 and contacts=[]."
        ),
    )
    suppliers: list[SupplierInput] | None = Field(
        default=None,
        description=(
            "Manual supplier list (required when mode='input'; omit or null for "
            "TenderBase batch mode)."
        ),
    )
    max_pages: int = Field(
        default=5,
        ge=1,
        le=50,
        description=(
            "Max pages (1-50) to fetch from TenderBase GET /api/suppliers in 'tenderbase' mode."
        ),
    )
    supplier_limit: int = Field(
        default=25,
        ge=1,
        le=50,
        validation_alias=AliasChoices("supplier_limit", "limit"),
        description=(
            "Max suppliers (1-50) to fetch & scrape from TenderBase "
            "(controls GET /api/suppliers perPage)."
        ),
    )

    @field_validator("sup_id", mode="before")
    @classmethod
    def _coerce_sup_id(cls, value: object) -> object:
        return _coerce_sup_id_or_list(value)

    def effective_sup_ids(self) -> list[str]:
        """Return deduplicated supplier IDs from scalar or list sup_id in order."""
        if isinstance(self.sup_id, list):
            return _merge_str_ids(None, self.sup_id)
        return _merge_str_ids(self.sup_id, None)

    @model_validator(mode="after")
    def _validate_input_mode(self) -> "ScraperRequest":
        if isinstance(self.sup_id, str):
            self.sup_id = self.sup_id.strip() or None
        sups = self.effective_sup_ids()
        if len(sups) > 50:
            raise ValueError("sup_id list cannot exceed 50 suppliers per job")
        _validate_input_mode_targets(self.mode, self.suppliers, sups or None)
        return self

    def to_pipeline_request(self) -> PipelineRequest:
        """Convert to a scrape-only PipelineRequest."""
        sups = self.effective_sup_ids()
        return PipelineRequest(
            mode=self.mode,
            suppliers=self.suppliers,
            max_pages=self.max_pages,
            supplier_limit=self.supplier_limit,
            run_scrape=True,
            run_supplier_connect=False,
            supplier_connect_limit=self.supplier_limit,
            sup_id=sups[0] if len(sups) == 1 else None,
            sup_ids=sups or None,
        )


class SupplierConnectRequest(BaseModel):
    """Request body for `POST /run-supplier-connect` (Workflow 2 email + LinkedIn only)."""

    model_config = ConfigDict(
        populate_by_name=True,
        json_schema_extra={
            "examples": [
                {"sup_id": "347287"},
                {"sup_id": "347287", "contact_id": 42},
                {"contact_id": 42},
                {"job_id": "82fbc95c93da4e16bd89b5f9d8aecfa9"},
            ]
        },
    )

    sup_id: str | list[str] | None = Field(
        default=None,
        validation_alias=AliasChoices("sup_id", "supplierId"),
        description=(
            "TenderBase supplierId as a single ID (e.g. '347287' or 347287) or a list of IDs "
            "(e.g. ['347287', '347288']): fetches live contacts via "
            "GET /api/supplier/{supplierId} and sends supplier connect messages sequentially."
        ),
    )
    contact_id: int | list[int] | None = Field(
        default=None,
        validation_alias=AliasChoices("contact_id", "contactId"),
        description=(
            "Optional TenderBase contactId as a single ID (e.g. 42) or a list of IDs "
            "(e.g. [1, 2]). Best paired with sup_id; if sent alone, sup_id is resolved from "
            "local scrape logs when available."
        ),
    )
    job_id: str | None = Field(
        default=None,
        validation_alias=AliasChoices("job_id", "source_job_id"),
        description=(
            "Optional 32-char hex job_id from POST /run-scraper "
            "(for local testing or job-scoped supplier connect)."
        ),
    )
    supplier_connect_limit: int | None = Field(
        default=None,
        ge=1,
        description=(
            "Optional max contacts to message in this run; omit or null (default) to connect "
            "ALL pending contacts, stopping immediately on Unipile 422."
        ),
    )
    dry_run: bool | None = Field(
        default=None,
        description=(
            "Test flag (default: false). Set true to simulate supplier connect "
            "without sending real emails or LinkedIn invites."
        ),
    )

    @field_validator("sup_id", mode="before")
    @classmethod
    def _coerce_sup_id(cls, value: object) -> object:
        return _coerce_sup_id_or_list(value)

    @field_validator("contact_id", mode="before")
    @classmethod
    def _coerce_contact_id(cls, value: object) -> object:
        return _coerce_contact_id_or_list(value)

    def effective_sup_ids(self) -> list[str]:
        """Return deduplicated supplier IDs from scalar or list sup_id in order."""
        if isinstance(self.sup_id, list):
            return _merge_str_ids(None, self.sup_id)
        return _merge_str_ids(self.sup_id, None)

    def effective_contact_ids(self) -> list[int]:
        """Return deduplicated contact IDs from scalar or list contact_id in order."""
        if isinstance(self.contact_id, list):
            return list(dict.fromkeys(self.contact_id))
        return [] if self.contact_id is None else [self.contact_id]

    @model_validator(mode="after")
    def _normalize_ids(self) -> "SupplierConnectRequest":
        if self.job_id is not None:
            self.job_id = self.job_id.strip() or None
        if isinstance(self.sup_id, str):
            self.sup_id = self.sup_id.strip() or None
        return self

    def to_pipeline_request(self) -> PipelineRequest:
        """Convert to a supplier-connect-only PipelineRequest."""
        sups = self.effective_sup_ids()
        contacts = self.effective_contact_ids()
        return PipelineRequest(
            mode="auto",
            run_scrape=False,
            run_supplier_connect=True,
            supplier_connect_limit=self.supplier_connect_limit,
            dry_run=self.dry_run,
            source_job_id=self.job_id,
            sup_id=sups[0] if len(sups) == 1 else None,
            sup_ids=sups or None,
            contact_id=contacts[0] if len(contacts) == 1 else None,
            contact_ids=contacts or None,
        )


class JobAcceptedResponse(BaseModel):
    """Immediate 202 response returned after enqueuing a pipeline run."""

    job_id: str
    status: Literal["queued"] = "queued"
    resolved_mode: ResolvedMode
    queued_at: str


class AgentUsageStats(BaseModel):
    """Token and tool-call counters captured from PydanticAI `result.usage`."""

    input_tokens: int = 0
    output_tokens: int = 0
    total_tokens: int = 0
    requests: int = 0
    tool_calls: int = 0


class SupplierRunTrace(BaseModel):
    """Per-supplier execution trace stored inside `logs/runs/{job_id}.json`."""

    sup_id: str
    supplier_name: str
    queries_run: list[str] = Field(default_factory=list)
    urls_scraped: list[str] = Field(default_factory=list)
    serper_credits_used: int = 0
    contacts_kept: int = 0
    contacts_filtered_hr: int = 0
    contacts_filtered_generic_email: int = 0
    contacts: list[ContactRecord] = Field(default_factory=list)
    usage: AgentUsageStats = Field(default_factory=AgentUsageStats)
    duration_sec: float = 0.0
    supplier_connect_results: list[dict[str, str]] = Field(default_factory=list)
    error: str | None = None


class JobStatusResponse(BaseModel):
    """Full per-run status and telemetry document served by `GET /status/{job_id}`."""

    job_id: str
    endpoint: str = ""
    status: JobStatus
    resolved_mode: ResolvedMode
    dry_run: bool = False
    llm_model: str = ""
    created_at: str
    started_at: str | None = None
    finished_at: str | None = None
    pages_fetched: int = 0
    suppliers_scraped: int = 0
    contacts_saved: int = 0
    emails_sent: int = 0
    linkedin_sent: int = 0
    skipped_count: int = 0
    failed_count: int = 0
    total_usage: AgentUsageStats = Field(default_factory=AgentUsageStats)
    supplier_traces: list[SupplierRunTrace] = Field(default_factory=list)
    last_error: str | None = None

