"""One-time interactive CLI helper to authorize Gmail OAuth2 and write token.json."""

import os

from google_auth_oauthlib.flow import InstalledAppFlow

from supplier_pipeline.clients.gmail import GMAIL_SEND_SCOPE
from supplier_pipeline.core.config import get_settings


def main() -> None:
    """Run local OAuth2 consent flow and atomically persist token.json."""
    settings = get_settings()
    creds_path = settings.gmail_oauth_credentials_file
    if not creds_path.exists():
        raise FileNotFoundError(f"OAuth2 client credentials not found: {creds_path}")

    flow = InstalledAppFlow.from_client_secrets_file(str(creds_path), [GMAIL_SEND_SCOPE])
    creds = flow.run_local_server(port=0)

    token_path = settings.gmail_oauth_token_file
    token_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = token_path.with_suffix(f"{token_path.suffix}.tmp")
    tmp_path.write_text(creds.to_json(), encoding="utf-8")
    os.replace(tmp_path, token_path)
    print(f"Saved Gmail OAuth2 token to {token_path}")


if __name__ == "__main__":
    main()

