"""Fail-closed X-API-Key FastAPI dependency."""

import hmac
from collections.abc import Callable
from typing import Annotated

from fastapi import Header, HTTPException, status

from supplier_pipeline.core.config import Settings


def make_api_key_dependency(cfg: Settings) -> Callable[..., None]:
    """Return a FastAPI dependency validating X-API-Key with constant-time compare."""

    def require_api_key(
        x_api_key: Annotated[str | None, Header(alias="X-API-Key")] = None,
    ) -> None:
        # Fail closed when API_SECRET_KEY is not configured in the environment.
        if not cfg.api_secret_key:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="API_SECRET_KEY is not configured",
            )
        if not x_api_key or not hmac.compare_digest(x_api_key, cfg.api_secret_key):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid or missing X-API-Key",
            )

    return require_api_key

