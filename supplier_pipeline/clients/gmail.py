"""Dual-mode Gmail sender supporting SMTP App Password and Google OAuth2."""

import asyncio
import base64
import os
import re
import smtplib
from email.message import EmailMessage
from pathlib import Path

from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from googleapiclient.discovery import build

from supplier_pipeline.core.config import Settings

GMAIL_SEND_SCOPE = "https://www.googleapis.com/auth/gmail.send"


def _write_token_atomic(token_path: Path, creds: Credentials) -> None:
    token_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = token_path.with_suffix(f"{token_path.suffix}.tmp")
    tmp_path.write_text(creds.to_json(), encoding="utf-8")
    os.replace(tmp_path, token_path)


def _send_via_smtp(msg: EmailMessage, settings: Settings) -> None:
    if not settings.gmail_user or not settings.gmail_app_password:
        raise ValueError("GMAIL_USER and GMAIL_APP_PASSWORD are required when GMAIL_MODE=smtp")
    with smtplib.SMTP_SSL("smtp.gmail.com", 465, timeout=20) as server:
        server.login(settings.gmail_user, settings.gmail_app_password)
        server.send_message(msg)


def _send_via_oauth2(msg: EmailMessage, settings: Settings) -> None:
    token_path = settings.gmail_oauth_token_file
    if not token_path.exists():
        raise FileNotFoundError(
            f"OAuth2 token file not found at {token_path}. "
            "Run `python scripts/gmail_oauth_setup.py` first."
        )

    creds = Credentials.from_authorized_user_file(str(token_path), [GMAIL_SEND_SCOPE])
    if creds.expired and creds.refresh_token:
        creds.refresh(Request())
        _write_token_atomic(token_path, creds)
    if not creds.valid:
        raise ValueError("Gmail OAuth2 credentials are invalid; re-run gmail_oauth_setup.py")

    raw = base64.urlsafe_b64encode(msg.as_bytes()).decode("ascii")
    service = build("gmail", "v1", credentials=creds, cache_discovery=False)
    service.users().messages().send(userId="me", body={"raw": raw}).execute()


_HTML_TAG_RE = re.compile(r"<[a-zA-Z][^>]*>")
_BREAK_TAG_RE = re.compile(r"<(?:br|/p)\s*/?>", re.IGNORECASE)
_ANY_TAG_RE = re.compile(r"<[^>]+>")


def send_email(to_email: str, subject: str, body: str, settings: Settings) -> None:
    """Send a plain-text or HTML email via SMTP or Gmail OAuth2."""
    msg = EmailMessage()
    if settings.gmail_user:
        msg["From"] = settings.gmail_user
    msg["To"] = to_email
    msg["Subject"] = subject
    if _HTML_TAG_RE.search(body):
        plain_fallback = _ANY_TAG_RE.sub("", _BREAK_TAG_RE.sub("\n", body)).strip()
        msg.set_content(plain_fallback or body)
        msg.add_alternative(body, subtype="html")
    else:
        msg.set_content(body)

    if settings.gmail_mode == "smtp":
        _send_via_smtp(msg, settings)
        return
    if settings.gmail_mode == "oauth2":
        _send_via_oauth2(msg, settings)
        return
    raise ValueError(f"Unsupported gmail_mode: {settings.gmail_mode}")


async def send_email_async(to_email: str, subject: str, body: str, settings: Settings) -> None:
    """Run blocking SMTP/Gmail API send on a worker thread so FastAPI remains non-blocking."""
    await asyncio.to_thread(send_email, to_email, subject, body, settings)

