"""Fail-closed Origin-based access control dependency."""

from collections.abc import Callable
from typing import Annotated
from urllib.parse import urlsplit

from fastapi import Header, HTTPException, status

from supplier_pipeline.core.config import Settings


def make_origin_dependency(cfg: Settings) -> Callable[..., None]:
    """Return a FastAPI dependency validating request Origin (or Referer) against allowlist."""
    allowed = set(cfg.parsed_allowed_origins())

    def require_origin(
        origin: Annotated[
            str | None, Header(alias="Origin", include_in_schema=False)
        ] = None,
        referer: Annotated[
            str | None, Header(alias="Referer", include_in_schema=False)
        ] = None,
    ) -> None:
        # Fail closed when ALLOWED_ORIGINS is not configured in the environment.
        if not allowed:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="ALLOWED_ORIGINS is not configured",
            )

        candidate = ""
        if origin:
            candidate = origin.strip().rstrip("/").lower()
        elif referer:
            parts = urlsplit(referer.strip())
            if parts.scheme and parts.netloc:
                candidate = f"{parts.scheme}://{parts.netloc}".lower()

        if not candidate or candidate not in allowed:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail="Access Denied: Your origin is not allowed.",
            )

    return require_origin

