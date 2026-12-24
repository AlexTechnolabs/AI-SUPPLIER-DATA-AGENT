"""Application configuration loaded from environment variables and `.env`."""

from functools import lru_cache
from pathlib import Path
from typing import Literal

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Typed runtime settings for API, scraper agent, TenderBase, and supplier connect."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # API access & run telemetry
    allowed_origins: str = ""
    run_logs_dir: Path = Path("logs/runs")
    dry_run: bool = False
    max_queued_jobs: int = Field(default=5, ge=1)

    # LLM (Workflow 1 only; provider-agnostic for PydanticAI)
    llm_model: str = "openai:gpt-4o-mini"
    openrouter_api_key: str = ""
    openai_api_key: str = ""
    groq_api_key: str = ""
    gemini_api_key: str = ""

    # Search & scraping (Workflow 1)
    scraper_engine: Literal["react", "graph"] = "react"
    serper_api_key: str = ""
    serper_num_results: int = Field(default=10, ge=1)
    serper_max_chars: int = Field(default=8000, ge=1)
    jina_reader_base: str = "https://r.jina.ai/"
    jina_api_key: str = ""
    scrape_max_chars: int = Field(default=4000, ge=1)
    scraper_max_searches: int = Field(default=3, ge=1)
    scraper_max_scrapes: int = Field(default=2, ge=1)
    scraper_request_limit: int = Field(default=10, ge=1)
    scraper_tool_calls_limit: int = Field(default=25, ge=1)
    scraper_fallback_request_limit: int = Field(default=2, ge=1)
    scraper_evidence_max_chars: int = Field(default=12000, ge=1)

    # TenderBase client APIs (3 endpoints)
    tenderbase_use_mock: bool = True
    tenderbase_local_dir: Path = Path("data/local_tenderbase")
    tenderbase_base_url: str = "https://tenderbase.co.uk"
    tenderbase_origin: str = ""
    tenderbase_api_key: str = ""
    tenderbase_supplier_list_path: str = "/api/suppliers"
    tenderbase_supplier_update_path: str = "/api/supplier"
    tenderbase_contact_upsert_path: str = "/api/supplier/contacts"
    tenderbase_template_path: str = "/api/templates"
    tenderbase_page_size: int = Field(default=50, ge=1)

    # Gmail mode: "smtp", "oauth2", or "unipile"
    gmail_mode: Literal["smtp", "oauth2", "unipile"] = "smtp"
    gmail_user: str = ""
    gmail_app_password: str = ""
    gmail_oauth_credentials_file: Path = Path("secrets/credentials.json")
    gmail_oauth_token_file: Path = Path("secrets/token.json")

    # Unipile LinkedIn & Email (Workflow 2)
    unipile_dsn: str = "https://api44.unipile.com:13443"
    unipile_api_key: str = ""
    unipile_account_id: str = ""
    unipile_email_account_id: str = ""

    # Supplier Connect pacing & safety
    supplier_connect_min_delay_sec: int = Field(default=180, ge=0)
    supplier_connect_max_delay_sec: int = Field(default=480, ge=0)
    supplier_connect_default_limit: int = Field(default=25, ge=1)

    # Observability (Langfuse via OpenTelemetry)
    langfuse_enabled: bool = False
    langfuse_host: str = "https://cloud.langfuse.com"
    langfuse_public_key: str = ""
    langfuse_secret_key: str = ""

    def parsed_allowed_origins(self) -> list[str]:
        """Return normalized lowercase allowed origin strings without trailing slashes."""
        return [
            item.strip().rstrip("/").lower()
            for item in self.allowed_origins.split(",")
            if item.strip()
        ]

    @model_validator(mode="after")
    def _validate_delay_range(self) -> "Settings":
        # random.uniform(min, max) and pacing invariants require min <= max.
        if self.supplier_connect_min_delay_sec > self.supplier_connect_max_delay_sec:
            raise ValueError(
                "supplier_connect_min_delay_sec must be <= supplier_connect_max_delay_sec"
            )
        return self


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return cached application settings (call cache_clear() in tests after env edits)."""
    return Settings()

