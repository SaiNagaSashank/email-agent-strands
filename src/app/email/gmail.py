"""Read-only Gmail OAuth2 connector (Step 1B).

Implements OAuth2 authorization initiation, callback state validation,
encrypted token storage/refresh, profile identity verification, listing with
pagination, search, thread/attachment retrieval, and incremental historyId sync.

Strictly read-only (`gmail.readonly`): never sends, deletes, or modifies emails.
"""

from __future__ import annotations

import asyncio
import base64
import re
import secrets
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import urlencode

import httpx
from sqlalchemy import select

from app.auth.security import TokenCipher
from app.db.base import DatabaseManager
from app.db.orm import OAuthStateORM, OAuthTokenORM
from app.email.base import (
    ConnectorAttachmentPayload,
    ConnectorEmailPayload,
    ConnectorSyncBatch,
    ConnectorThreadPayload,
    EmailConnector,
)
from app.errors import AuthenticationError, ProviderUnavailableError, ScopeIsolationError
from app.logging import get_logger
from app.models.account import new_id, utc_now
from app.models.email import EmailConnectorCapabilities

logger = get_logger(__name__)

GOOGLE_AUTH_URL = "https://accounts.google.com/o/oauth2/v2/auth"
GOOGLE_TOKEN_URL = "https://oauth2.googleapis.com/token"
GMAIL_API_BASE = "https://gmail.googleapis.com/gmail/v1"
GMAIL_READONLY_SCOPE = "https://www.googleapis.com/auth/gmail.readonly"


def _as_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


_RATE_LIMIT_REASONS = {
    "ratelimitexceeded",
    "userratelimitexceeded",
    "quotaexceeded",
    "dailylimitexceeded",
    "toomanyrequests",
    "backenderror",
    "internalerror",
}


def _classify_gmail_error_response(resp: httpx.Response) -> tuple[bool, bool, float | None, str]:
    """Return ``(is_rate_limit_or_transient, is_auth_revoked, retry_after, reason)``."""
    retry_after: float | None = None
    ra_hdr = resp.headers.get("Retry-After")
    if ra_hdr:
        try:
            retry_after = max(0.5, float(ra_hdr))
        except ValueError:
            retry_after = None

    reasons: list[str] = []
    message = ""
    try:
        body = resp.json()
        err = body.get("error") if isinstance(body, dict) else None
        if isinstance(err, dict):
            message = str(err.get("message") or "")
            for item in err.get("errors") or []:
                if isinstance(item, dict) and item.get("reason"):
                    reasons.append(str(item["reason"]).lower())
            if err.get("status"):
                reasons.append(str(err["status"]).lower())
        elif isinstance(err, str):
            message = err
            reasons.append(err.lower())
    except Exception:
        message = (resp.text or "")[:200]

    reason_text = ", ".join(reasons) if reasons else message[:120]
    msg_lower = message.lower()

    if resp.status_code == 429:
        return True, False, retry_after, reason_text or "rateLimitExceeded"

    if resp.status_code == 403:
        if (
            any(r in _RATE_LIMIT_REASONS for r in reasons)
            or "resource_exhausted" in reasons
            or "rate limit" in msg_lower
            or "quota" in msg_lower
            or "too many" in msg_lower
            or "concurrent" in msg_lower
        ):
            return True, False, retry_after, reason_text or "rateLimitExceeded"
        revoked = any(reason in {
            "autherror", "invalidcredentials", "insufficientpermissions",
            "access_token_scope_insufficient",
        } for reason in reasons)
        return False, revoked, None, reason_text or "forbidden"

    if resp.status_code == 401:
        return False, True, None, reason_text or "unauthorized"

    if resp.status_code >= 500:
        return True, False, retry_after, reason_text or f"http_{resp.status_code}"

    return False, False, None, reason_text


def _b64url_decode(data: str) -> bytes:
    padded = data + "=" * (-len(data) % 4)
    return base64.urlsafe_b64decode(padded.encode("ascii"))


def _header_map(headers: list[dict[str, Any]]) -> dict[str, str]:
    return {
        str(h.get("name", "")).lower(): str(h.get("value", ""))
        for h in headers
        if h.get("name")
    }


def _tidy_tracking_urls(text: str) -> str:
    """Shorten huge raw tracking URLs (>120 chars) in plain-text display without losing domain."""
    def _repl(match: re.Match[str]) -> str:
        url = match.group(0)
        if len(url) <= 120:
            return url
        domain = url.split("://", 1)[-1].split("/", 1)[0]
        return f"[{domain} link]"

    return re.sub(r"https?://[^\s<>()\"']+", _repl, text)


def _html_to_readable_text(raw_html: str) -> str:
    """Convert MIME HTML into clean, readable plain text when text/plain is absent or flattened."""
    import html as _html

    cleaned = re.sub(r"(?is)<(script|style)\b[^>]*>.*?</\1>", " ", raw_html)
    cleaned = re.sub(r"(?i)<br\s*/?>", "\n", cleaned)
    cleaned = re.sub(r"(?i)</?(?:p|div|li|tr|h[1-6]|blockquote|section|article)\b[^>]*>", "\n", cleaned)
    cleaned = re.sub(r"<[^>]+>", " ", cleaned)
    cleaned = _html.unescape(cleaned)
    cleaned = re.sub(r"[ \t\r\f\v]+", " ", cleaned)
    cleaned = re.sub(r" *\n *", "\n", cleaned)
    cleaned = re.sub(r"\n{3,}", "\n\n", cleaned).strip()
    return _tidy_tracking_urls(cleaned)


def _extract_body_and_attachments(
    payload: dict[str, Any],
) -> tuple[str, str | None, list[ConnectorAttachmentPayload]]:
    text_parts: list[str] = []
    html_parts: list[str] = []
    attachments: list[ConnectorAttachmentPayload] = []

    def _walk(part: dict[str, Any]) -> None:
        filename = str(part.get("filename") or "")
        body = part.get("body") or {}
        mime_type = str(part.get("mimeType") or "application/octet-stream").lower()
        if filename and body.get("attachmentId"):
            attachments.append(
                ConnectorAttachmentPayload(
                    external_attachment_id=str(body["attachmentId"]),
                    filename=filename,
                    content_type=mime_type,
                    size_bytes=int(body.get("size") or 0),
                )
            )
        elif mime_type == "text/plain" and body.get("data"):
            try:
                text_parts.append(_b64url_decode(str(body["data"])).decode("utf-8", errors="replace"))
            except Exception:
                pass
        elif mime_type == "text/html" and body.get("data"):
            try:
                html_parts.append(_b64url_decode(str(body["data"])).decode("utf-8", errors="replace"))
            except Exception:
                pass
        for sub in part.get("parts") or []:
            _walk(sub)

    _walk(payload)
    body_html = "\n".join(html_parts).strip() or None
    raw_plain = "\n".join(text_parts).strip()
    if raw_plain:
        body_text = _tidy_tracking_urls(raw_plain)
    elif body_html:
        body_text = _html_to_readable_text(body_html)
    else:
        body_text = ""
    return (body_text, body_html, attachments)


def _parse_gmail_message(raw: dict[str, Any]) -> ConnectorEmailPayload:
    payload = raw.get("payload") or {}
    headers = _header_map(payload.get("headers") or [])
    body_text, body_html, attachments = _extract_body_and_attachments(payload)
    sent_at = utc_now()
    if raw.get("internalDate"):
        try:
            sent_at = datetime.fromtimestamp(int(raw["internalDate"]) / 1000.0, tz=timezone.utc)
        except Exception:
            pass
    elif headers.get("date"):
        try:
            sent_at = parsedate_to_datetime(headers["date"])
            if sent_at.tzinfo is None:
                sent_at = sent_at.replace(tzinfo=timezone.utc)
        except Exception:
            pass

    recipients = [
        item.strip()
        for item in headers.get("to", "").split(",")
        if item.strip()
    ]
    labels = [str(lbl) for lbl in (raw.get("labelIds") or [])]
    return ConnectorEmailPayload(
        external_message_id=str(raw["id"]),
        external_thread_id=str(raw.get("threadId") or raw["id"]),
        sender=headers.get("from", "unknown@unknown"),
        recipients=recipients,
        subject=(headers.get("subject") or "").strip() or "(No Subject)",
        body_text=body_text or str(raw.get("snippet") or ""),
        body_html=body_html,
        snippet=str(raw.get("snippet") or "")[:900],
        sent_at=sent_at,
        labels=labels,
        is_unread="UNREAD" in labels,
        attachments=attachments,
    )


class GmailOAuthConnector(EmailConnector):
    """Functional read-only Gmail OAuth2 connector."""

    def __init__(
        self,
        *,
        db: DatabaseManager,
        cipher: TokenCipher,
        client_id: str | None = None,
        client_secret: str | None = None,
        redirect_uri: str = "http://127.0.0.1:5173/oauth/gmail/callback",
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._db = db
        self._cipher = cipher
        self._client_id = client_id.strip() if client_id and client_id.strip() else None
        self._client_secret = (
            client_secret.strip() if client_secret and client_secret.strip() else None
        )
        self._redirect_uri = redirect_uri
        self._http_client = http_client
        self._owned_client: httpx.AsyncClient | None = None
        self._refresh_locks: dict[tuple[str, str], asyncio.Lock] = {}
        self._capabilities = EmailConnectorCapabilities(
            provider="gmail",
            is_mock=False,
            read_only=True,
            supports_incremental_sync=True,
            supports_attachments=True,
            required_scopes=[GMAIL_READONLY_SCOPE],
            notes=(
                "Read-only Gmail OAuth2 connector. Requires GMAIL_CLIENT_ID, "
                "GMAIL_CLIENT_SECRET, and GMAIL_REDIRECT_URI for live Google OAuth."
            ),
        )

    @property
    def provider_name(self) -> str:
        return "gmail"

    @property
    def capabilities(self) -> EmailConnectorCapabilities:
        return self._capabilities

    def is_configured(self) -> bool:
        return bool(self._client_id and self._client_secret and self._redirect_uri)

    def _get_http_client(self) -> httpx.AsyncClient:
        if self._http_client is not None:
            return self._http_client
        if self._owned_client is None or self._owned_client.is_closed:
            self._owned_client = httpx.AsyncClient(timeout=30.0)
        return self._owned_client

    async def aclose(self) -> None:
        if self._owned_client is not None and not self._owned_client.is_closed:
            await self._owned_client.aclose()
            self._owned_client = None

    def _require_oauth_config(self) -> tuple[str, str, str]:
        if not self._client_id or not self._client_secret:
            raise ProviderUnavailableError(
                "Gmail OAuth credentials are not configured "
                "(set GMAIL_CLIENT_ID and GMAIL_CLIENT_SECRET)."
            )
        return self._client_id, self._client_secret, self._redirect_uri

    def initiate_authorization(
        self,
        *,
        user_id: str,
        account_id: str | None = None,
        redirect_uri: str | None = None,
    ) -> dict[str, object]:
        """Generate a server-tracked OAuth2 state and Google authorization URL."""
        client_id, _, default_redirect = self._require_oauth_config()
        chosen_redirect = (redirect_uri or default_redirect).strip()
        state_token = f"gst_{secrets.token_urlsafe(32)}"
        now = utc_now()
        expires_at = now + timedelta(minutes=10)

        with self._db.session() as db:
            db.add(
                OAuthStateORM(
                    state_token=state_token,
                    user_id=user_id,
                    account_id=account_id,
                    provider=self.provider_name,
                    redirect_uri=chosen_redirect,
                    expires_at=expires_at,
                    created_at=now,
                )
            )

        query = urlencode(
            {
                "client_id": client_id,
                "redirect_uri": chosen_redirect,
                "response_type": "code",
                "scope": GMAIL_READONLY_SCOPE,
                "access_type": "offline",
                "prompt": "consent select_account",
                "include_granted_scopes": "true",
                "state": state_token,
            }
        )
        return {
            "provider": self.provider_name,
            "authorization_url": f"{GOOGLE_AUTH_URL}?{query}",
            "state": state_token,
            "scope": GMAIL_READONLY_SCOPE,
            "expires_at": expires_at.isoformat(),
        }

    async def _post_token_endpoint(self, data: dict[str, str]) -> dict[str, Any]:
        client = self._get_http_client()
        try:
            resp = await client.post(GOOGLE_TOKEN_URL, data=data, timeout=30.0)
        except httpx.HTTPError as exc:
            raise ProviderUnavailableError(
                f"Gmail OAuth network error ({type(exc).__name__}); please retry."
            ) from exc

        if resp.status_code >= 400:
            err_code = ""
            try:
                err_code = str(resp.json().get("error") or "")
            except Exception:
                pass
            if err_code == "invalid_grant":
                raise AuthenticationError("Gmail authorization expired or revoked; reconnect required")
            raise ProviderUnavailableError(f"Gmail OAuth token request failed ({resp.status_code})")
        return dict(resp.json())

    async def _gmail_get(
        self,
        *,
        user_id: str,
        account_id: str,
        path: str,
        params: dict[str, Any] | None = None,
    ) -> tuple[int, dict[str, Any]]:
        access_token = await self._get_valid_access_token(user_id=user_id, account_id=account_id)
        url = f"{GMAIL_API_BASE}{path}"
        headers = {"Authorization": f"Bearer {access_token}"}
        client = self._get_http_client()

        async def _do_get(hdrs: dict[str, str]) -> httpx.Response:
            last_exc: Exception | None = None
            for attempt in range(3):
                try:
                    return await client.get(url, headers=hdrs, params=params, timeout=30.0)
                except (httpx.TransportError, httpx.TimeoutException) as exc:
                    last_exc = exc
                    if attempt < 2:
                        await asyncio.sleep(0.25 * (attempt + 1))
            raise ProviderUnavailableError(
                f"Gmail API network error ({type(last_exc).__name__}) while fetching {path}; please retry."
            ) from last_exc

        resp = await _do_get(headers)
        if resp.status_code == 401:
            access_token = await self._refresh_access_token(
                user_id=user_id,
                account_id=account_id,
                rejected_access_token=access_token,
            )
            resp = await _do_get({"Authorization": f"Bearer {access_token}"})

        # Retry transient 429 / 403 rate-limit responses with bounded backoff.
        is_transient, is_auth_revoked, retry_after, reason = _classify_gmail_error_response(resp)
        for backoff_attempt in range(2):
            if not is_transient or resp.status_code < 400 or resp.status_code == 404:
                break
            wait_s = min(5.0, retry_after if retry_after is not None else 0.75 * (2 ** backoff_attempt))
            await asyncio.sleep(wait_s)
            resp = await _do_get({"Authorization": f"Bearer {access_token}"})
            if resp.status_code == 401:
                access_token = await self._refresh_access_token(
                    user_id=user_id,
                    account_id=account_id,
                    rejected_access_token=access_token,
                )
                resp = await _do_get({"Authorization": f"Bearer {access_token}"})
            is_transient, is_auth_revoked, retry_after, reason = _classify_gmail_error_response(resp)

        if resp.status_code == 404:
            return 404, {}
        if is_transient and resp.status_code >= 400:
            err = ProviderUnavailableError(
                f"Gmail API temporarily unavailable ({resp.status_code}: {reason}); will retry automatically."
            )
            err.retry_after = retry_after or 30.0  # type: ignore[attr-defined]
            logger.warning(
                "gmail_api_rate_limited",
                user_id=user_id,
                account_id=account_id,
                status_code=resp.status_code,
                reason=reason[:120],
            )
            raise err
        if is_auth_revoked:
            self._mark_token_reauth_required(user_id=user_id, account_id=account_id)
            logger.warning(
                "gmail_api_reauth_required",
                user_id=user_id,
                account_id=account_id,
                status_code=resp.status_code,
                reason=reason[:120],
            )
            raise AuthenticationError("Gmail access unauthorized or revoked; reconnect required")
        if resp.status_code >= 400:
            raise ProviderUnavailableError(f"Gmail API error ({resp.status_code}: {reason})")
        return resp.status_code, await asyncio.to_thread(resp.json)

    async def complete_oauth_callback(
        self,
        *,
        user_id: str,
        code: str,
        state: str,
    ) -> dict[str, Any]:
        """Validate state, exchange code for tokens, and verify Gmail profile identity."""
        client_id, client_secret, _ = self._require_oauth_config()
        now = utc_now()
        with self._db.session() as db:
            state_row = db.get(OAuthStateORM, state)
            if state_row is None:
                raise AuthenticationError("Invalid OAuth state parameter")
            if state_row.user_id != user_id:
                raise ScopeIsolationError("OAuth state does not belong to the authenticated user")
            if state_row.used_at is not None:
                raise AuthenticationError("OAuth state has already been used")
            if _as_utc(state_row.expires_at) <= now:
                raise AuthenticationError("OAuth state has expired")
            redirect_uri = state_row.redirect_uri
            target_account_id = state_row.account_id
            state_row.used_at = now

        token_payload = await self._post_token_endpoint(
            {
                "client_id": client_id,
                "client_secret": client_secret,
                "code": code,
                "redirect_uri": redirect_uri,
                "grant_type": "authorization_code",
            }
        )
        access_token = str(token_payload.get("access_token") or "")
        if not access_token:
            raise AuthenticationError("Gmail OAuth response missing access_token")

        # Verify actual Gmail account identity via /users/me/profile
        profile_url = f"{GMAIL_API_BASE}/users/me/profile"
        headers = {"Authorization": f"Bearer {access_token}"}
        client = self._get_http_client()
        try:
            prof_resp = await client.get(profile_url, headers=headers, timeout=30.0)
        except httpx.HTTPError as exc:
            raise ProviderUnavailableError(
                f"Failed to contact Gmail profile endpoint ({type(exc).__name__}); please retry."
            ) from exc
        if prof_resp.status_code >= 400:
            raise AuthenticationError("Failed to verify Gmail account identity")

        profile = dict(prof_resp.json())
        email_address = str(profile.get("emailAddress") or "").strip()
        if not email_address:
            raise AuthenticationError("Gmail profile did not return an emailAddress")

        expires_in = int(token_payload.get("expires_in") or 3600)
        return {
            "email_address": email_address,
            "history_id": str(profile.get("historyId") or ""),
            "target_account_id": target_account_id,
            "access_token": access_token,
            "refresh_token": token_payload.get("refresh_token"),
            "scope": str(token_payload.get("scope") or GMAIL_READONLY_SCOPE),
            "token_type": str(token_payload.get("token_type") or "Bearer"),
            "expires_at": utc_now() + timedelta(seconds=expires_in),
        }

    def save_account_tokens(
        self,
        *,
        user_id: str,
        account_id: str,
        external_account_id: str,
        access_token: str,
        refresh_token: str | None,
        scope: str,
        expires_at: datetime | None,
    ) -> None:
        """Encrypt and persist OAuth tokens strictly for ``(user_id, account_id)``."""
        now = utc_now()
        enc_access = self._cipher.encrypt(access_token)
        enc_refresh = self._cipher.encrypt(refresh_token) if refresh_token else None
        with self._db.session() as db:
            row = db.execute(
                select(OAuthTokenORM).where(
                    OAuthTokenORM.user_id == user_id,
                    OAuthTokenORM.account_id == account_id,
                    OAuthTokenORM.provider == self.provider_name,
                )
            ).scalar_one_or_none()
            if row is None:
                db.add(
                    OAuthTokenORM(
                        token_id=new_id("otk"),
                        user_id=user_id,
                        account_id=account_id,
                        provider=self.provider_name,
                        external_account_id=external_account_id,
                        encrypted_access_token=enc_access,
                        encrypted_refresh_token=enc_refresh,
                        scope=scope,
                        status="active",
                        expires_at=expires_at,
                        created_at=now,
                        updated_at=now,
                    )
                )
            else:
                row.external_account_id = external_account_id
                row.encrypted_access_token = enc_access
                if enc_refresh is not None:
                    row.encrypted_refresh_token = enc_refresh
                row.scope = scope
                row.status = "active"
                row.expires_at = expires_at
                row.updated_at = now
        logger.info("gmail_tokens_saved", user_id=user_id, account_id=account_id)

    def get_token_status(self, *, user_id: str, account_id: str) -> str:
        with self._db.session() as db:
            row = db.execute(
                select(OAuthTokenORM).where(
                    OAuthTokenORM.user_id == user_id,
                    OAuthTokenORM.account_id == account_id,
                    OAuthTokenORM.provider == self.provider_name,
                )
            ).scalar_one_or_none()
            return row.status if row else "missing"

    def _mark_token_reauth_required(self, *, user_id: str, account_id: str) -> None:
        with self._db.session() as db:
            row = db.execute(
                select(OAuthTokenORM).where(
                    OAuthTokenORM.user_id == user_id,
                    OAuthTokenORM.account_id == account_id,
                    OAuthTokenORM.provider == self.provider_name,
                )
            ).scalar_one_or_none()
            if row is not None:
                row.status = "reauth_required"
                row.updated_at = utc_now()

    async def _get_valid_access_token(self, *, user_id: str, account_id: str) -> str:
        with self._db.session() as db:
            row = db.execute(
                select(OAuthTokenORM).where(
                    OAuthTokenORM.user_id == user_id,
                    OAuthTokenORM.account_id == account_id,
                    OAuthTokenORM.provider == self.provider_name,
                )
            ).scalar_one_or_none()
            if row is None:
                raise AuthenticationError("Gmail account is not authorized")
            if row.status != "active":
                raise AuthenticationError("Gmail authorization requires reconnection")
            needs_refresh = row.expires_at is not None and _as_utc(row.expires_at) <= (
                utc_now() + timedelta(seconds=60)
            )
            enc_access = row.encrypted_access_token

        if needs_refresh:
            return await self._refresh_access_token(
                user_id=user_id,
                account_id=account_id,
                only_if_expired=True,
            )
        return self._cipher.decrypt(enc_access)

    def _get_refresh_lock(self, *, user_id: str, account_id: str) -> asyncio.Lock:
        key = (user_id, account_id)
        lock = self._refresh_locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._refresh_locks[key] = lock
        return lock

    async def _refresh_access_token(
        self,
        *,
        user_id: str,
        account_id: str,
        only_if_expired: bool = False,
        rejected_access_token: str | None = None,
    ) -> str:
        client_id, client_secret, _ = self._require_oauth_config()
        lock = self._get_refresh_lock(user_id=user_id, account_id=account_id)
        async with lock:
            with self._db.session() as db:
                row = db.execute(
                    select(OAuthTokenORM).where(
                        OAuthTokenORM.user_id == user_id,
                        OAuthTokenORM.account_id == account_id,
                        OAuthTokenORM.provider == self.provider_name,
                    )
                ).scalar_one_or_none()
                if row is None or not row.encrypted_refresh_token:
                    if row is not None:
                        row.status = "reauth_required"
                    raise AuthenticationError("Gmail refresh token missing; reconnect required")
                # If another concurrent caller already refreshed while we waited on the lock, reuse it.
                current_access = self._cipher.decrypt(row.encrypted_access_token)
                is_still_valid = (
                    row.status == "active"
                    and row.expires_at is not None
                    and _as_utc(row.expires_at) > (utc_now() + timedelta(seconds=60))
                )
                if only_if_expired and is_still_valid:
                    return current_access
                if rejected_access_token is not None and is_still_valid and current_access != rejected_access_token:
                    return current_access
                refresh_token = self._cipher.decrypt(row.encrypted_refresh_token)

            try:
                payload = await self._post_token_endpoint(
                    {
                        "client_id": client_id,
                        "client_secret": client_secret,
                        "refresh_token": refresh_token,
                        "grant_type": "refresh_token",
                    }
                )
            except AuthenticationError:
                self._mark_token_reauth_required(user_id=user_id, account_id=account_id)
                raise

            new_access = str(payload.get("access_token") or "")
            if not new_access:
                raise ProviderUnavailableError("Gmail returned no access token during refresh; retry later")

            rotated_refresh = payload.get("refresh_token")
            expires_in = int(payload.get("expires_in") or 3600)
            with self._db.session() as db:
                row = db.execute(
                    select(OAuthTokenORM).where(
                        OAuthTokenORM.user_id == user_id,
                        OAuthTokenORM.account_id == account_id,
                        OAuthTokenORM.provider == self.provider_name,
                    )
                ).scalar_one_or_none()
                if row is None or row.status != "active":
                    raise ScopeIsolationError("Gmail credential changed while refresh was running")
                if self._cipher.decrypt(row.encrypted_access_token) != current_access:
                    return self._cipher.decrypt(row.encrypted_access_token)
                row.encrypted_access_token = self._cipher.encrypt(new_access)
                if rotated_refresh:
                    row.encrypted_refresh_token = self._cipher.encrypt(str(rotated_refresh))
                row.expires_at = utc_now() + timedelta(seconds=expires_in)
                row.status = "active"
                row.updated_at = utc_now()
            logger.info("gmail_token_refreshed", user_id=user_id, account_id=account_id)
            return new_access

    async def authorize_account(
        self,
        *,
        user_id: str,
        account_id: str,
        auth_code: str | None = None,
    ) -> dict[str, object]:
        return self.initiate_authorization(user_id=user_id, account_id=account_id)

    async def disconnect_account(self, *, user_id: str, account_id: str) -> None:
        self._mark_token_reauth_required(user_id=user_id, account_id=account_id)

    async def list_emails_paginated(
        self,
        *,
        user_id: str,
        account_id: str,
        limit: int = 50,
        page_token: str | None = None,
        query: str | None = None,
    ) -> tuple[list[ConnectorEmailPayload], str | None]:
        params: dict[str, Any] = {"maxResults": limit}
        if page_token:
            params["pageToken"] = page_token
        if query:
            params["q"] = query
        _, data = await self._gmail_get(
            user_id=user_id,
            account_id=account_id,
            path="/users/me/messages",
            params=params,
        )
        items: list[ConnectorEmailPayload] = []
        for stub in data.get("messages") or []:
            items.append(
                await self.get_email(
                    user_id=user_id,
                    account_id=account_id,
                    external_message_id=str(stub["id"]),
                )
            )
        next_token = str(data["nextPageToken"]) if data.get("nextPageToken") else None
        return items, next_token

    async def list_emails(
        self,
        *,
        user_id: str,
        account_id: str,
        limit: int = 50,
    ) -> list[ConnectorEmailPayload]:
        items, _ = await self.list_emails_paginated(
            user_id=user_id, account_id=account_id, limit=limit
        )
        return items

    async def get_email(
        self,
        *,
        user_id: str,
        account_id: str,
        external_message_id: str,
    ) -> ConnectorEmailPayload:
        status_code, raw = await self._gmail_get(
            user_id=user_id,
            account_id=account_id,
            path=f"/users/me/messages/{external_message_id}",
            params={"format": "full"},
        )
        if status_code == 404 or not raw:
            raise ProviderUnavailableError(f"Gmail message not found: {external_message_id}")
        return await asyncio.to_thread(_parse_gmail_message, raw)

    async def get_thread(
        self,
        *,
        user_id: str,
        account_id: str,
        external_thread_id: str,
    ) -> ConnectorThreadPayload:
        status_code, raw = await self._gmail_get(
            user_id=user_id,
            account_id=account_id,
            path=f"/users/me/threads/{external_thread_id}",
            params={"format": "full"},
        )
        if status_code == 404 or not raw:
            raise ProviderUnavailableError(f"Gmail thread not found: {external_thread_id}")
        msgs = await asyncio.to_thread(lambda: [_parse_gmail_message(m) for m in (raw.get("messages") or [])])
        msgs.sort(key=lambda m: m.sent_at)
        participants = sorted({m.sender for m in msgs} | {r for m in msgs for r in m.recipients})
        first = msgs[0] if msgs else None
        last = msgs[-1] if msgs else None
        return ConnectorThreadPayload(
            external_thread_id=str(raw.get("id") or external_thread_id),
            subject=((first.subject or "").strip() or "(No Subject)") if first else "(No Subject)",
            snippet=last.snippet if last else "",
            participants=participants,
            last_message_at=last.sent_at if last else utc_now(),
            messages=msgs,
        )

    async def search_emails(
        self,
        *,
        user_id: str,
        account_id: str,
        query: str,
        limit: int = 25,
    ) -> list[ConnectorEmailPayload]:
        items, _ = await self.list_emails_paginated(
            user_id=user_id, account_id=account_id, limit=limit, query=query
        )
        return items

    async def get_attachment(
        self,
        *,
        user_id: str,
        account_id: str,
        external_message_id: str,
        external_attachment_id: str,
    ) -> ConnectorAttachmentPayload:
        status_code, data = await self._gmail_get(
            user_id=user_id,
            account_id=account_id,
            path=f"/users/me/messages/{external_message_id}/attachments/{external_attachment_id}",
        )
        if status_code == 404 or not data:
            raise ProviderUnavailableError("Gmail attachment not found")
        raw_bytes = _b64url_decode(str(data.get("data") or "")) if data.get("data") else b""
        return ConnectorAttachmentPayload(
            external_attachment_id=external_attachment_id,
            filename=external_attachment_id,
            content_type="application/octet-stream",
            size_bytes=int(data.get("size") or len(raw_bytes)),
            content_bytes=raw_bytes,
        )

    async def sync_incremental(
        self,
        *,
        user_id: str,
        account_id: str,
        cursor: str | None = None,
    ) -> ConnectorSyncBatch:
        """Fetch changed threads since ``cursor`` (historyId) or perform initial sync."""
        _, profile = await self._gmail_get(
            user_id=user_id, account_id=account_id, path="/users/me/profile"
        )
        latest_history_id = str(profile.get("historyId") or cursor or "")
        thread_ids: list[str] = []

        if cursor:
            status_code, hist = await self._gmail_get(
                user_id=user_id,
                account_id=account_id,
                path="/users/me/history",
                params={"startHistoryId": cursor, "historyTypes": "messageAdded"},
            )
            if status_code == 200:
                latest_history_id = str(hist.get("historyId") or latest_history_id)
                seen: set[str] = set()
                for entry in hist.get("history") or []:
                    for added in entry.get("messagesAdded") or []:
                        tid = str((added.get("message") or {}).get("threadId") or "")
                        if tid and tid not in seen:
                            seen.add(tid)
                            thread_ids.append(tid)
            else:
                # 404 historyId expired -> fall back to listing recent threads
                cursor = None

        if not cursor:
            _, listed = await self._gmail_get(
                user_id=user_id,
                account_id=account_id,
                path="/users/me/threads",
                params={"maxResults": 20},
            )
            thread_ids = [str(t["id"]) for t in (listed.get("threads") or []) if t.get("id")]

        threads: list[ConnectorThreadPayload] = []
        for tid in thread_ids:
            try:
                threads.append(
                    await self.get_thread(
                        user_id=user_id, account_id=account_id, external_thread_id=tid
                    )
                )
            except ProviderUnavailableError as exc:
                if "Gmail thread not found" in str(exc):
                    logger.warning(
                        "gmail_incremental_missing_thread_skipped",
                        account_id=account_id,
                        thread_id=tid,
                    )
                    continue
                raise
        return ConnectorSyncBatch(threads=threads, next_cursor=latest_history_id or None)

    async def sync_progressive_stage(
        self,
        *,
        user_id: str,
        account_id: str,
        stage: str,
        page_token: str | None = None,
        cursor: str | None = None,
        batch_size: int = 25,
        sync_window_days: int | None = None,
        synced_window_days: int | None = None,
    ) -> dict[str, Any]:
        """Execute one resumable progressive sync batch.

        Supports optional rolling day windows (``sync_window_days``) that expand
        by fetching only missing older days without restarting from zero.
        """
        _, profile = await self._gmail_get(
            user_id=user_id, account_id=account_id, path="/users/me/profile"
        )
        latest_history_id = str(profile.get("historyId") or cursor or "")
        current_stage = "latest_100" if stage in ("", "idle") else stage
        next_synced_window_days = synced_window_days

        if current_stage in ("completed", "incremental") and cursor:
            batch = await self.sync_incremental(
                user_id=user_id, account_id=account_id, cursor=cursor
            )
            label = (
                f"Last {sync_window_days} days synced (incremental active)"
                if sync_window_days is not None
                else "Full history synced (incremental active)"
            )
            return {
                "threads": batch.threads,
                "next_cursor": batch.next_cursor or latest_history_id,
                "next_stage": "completed",
                "next_page_token": None,
                "progress_percent": 100,
                "pending_emails": 0,
                "failed_count": 0,
                "coverage_label": label,
                "next_synced_window_days": synced_window_days,
            }

        params: dict[str, Any] = {"maxResults": min(batch_size, 100)}
        if page_token:
            params["pageToken"] = page_token
        if current_stage == "window_sync" and sync_window_days is not None:
            params["q"] = f"newer_than:{sync_window_days}d"
        elif current_stage == "window_expand" and sync_window_days is not None:
            old_days = max(0, (synced_window_days or 0) - 1)
            new_days = sync_window_days + 1
            if old_days > 0:
                params["q"] = f"older_than:{old_days}d newer_than:{new_days}d"
            else:
                params["q"] = f"newer_than:{new_days}d"
        elif current_stage == "recent_30d":
            params["q"] = "newer_than:30d"
        elif current_stage == "historical":
            # Gmail's `older_than` is relative and overlapping the boundary by
            # one day is safe because message upserts are idempotent. Subtracting
            # a day here skipped the interval from day 29 to day 30 and left a
            # real gap in progressive inbox coverage.
            older_cutoff = synced_window_days if synced_window_days is not None else 30
            params["q"] = f"older_than:{older_cutoff}d"

        _, listed = await self._gmail_get(
            user_id=user_id,
            account_id=account_id,
            path="/users/me/threads",
            params=params,
        )
        thread_ids = [str(t["id"]) for t in (listed.get("threads") or []) if t.get("id")]
        next_page = str(listed["nextPageToken"]) if listed.get("nextPageToken") else None
        est_total = int(listed.get("resultSizeEstimate") or len(thread_ids))

        threads: list[ConnectorThreadPayload] = []
        failed_count = 0
        for tid in thread_ids:
            try:
                threads.append(
                    await self.get_thread(
                        user_id=user_id, account_id=account_id, external_thread_id=tid
                    )
                )
            except (AuthenticationError, ProviderUnavailableError):
                raise
            except Exception:
                failed_count += 1

        if current_stage == "latest_100":
            if sync_window_days is not None:
                next_stage = "window_sync"
                next_page_token = None
                progress = 35
                pending = max(0, est_total - len(thread_ids))
                coverage = f"Latest batch synced; syncing last {sync_window_days} days..."
            else:
                next_stage = "recent_30d"
                next_page_token = None
                progress = 35
                pending = max(0, est_total - len(thread_ids))
                coverage = "Latest batch synced; recent 30 days & historical pending"
        elif current_stage in ("window_sync", "window_expand"):
            win = sync_window_days or 30
            if next_page:
                next_stage = current_stage
                next_page_token = next_page
                progress = 70 if current_stage == "window_sync" else 85
                pending = max(1, est_total - len(thread_ids))
                coverage = (
                    f"Syncing last {win} days..."
                    if current_stage == "window_sync"
                    else f"Expanding window: fetching missing days up to {win} days..."
                )
            else:
                next_stage = "completed"
                next_page_token = None
                next_synced_window_days = win
                progress = 100
                pending = 0
                coverage = f"Last {win} days synced (incremental active)"
        elif current_stage == "recent_30d":
            if next_page:
                next_stage = "recent_30d"
                next_page_token = next_page
                progress = 55
                pending = max(1, est_total - len(thread_ids))
                coverage = "Syncing recent 30 days..."
            else:
                next_synced_window_days = max(synced_window_days or 0, 30)
                if sync_window_days is not None and sync_window_days <= 30:
                    next_stage = "completed"
                    next_page_token = None
                    progress = 100
                    pending = 0
                    coverage = f"Last {sync_window_days} days synced (incremental active)"
                else:
                    next_stage = "historical"
                    next_page_token = None
                    progress = 70
                    pending = 1
                    coverage = "Recent 30 days synced; historical emails pending"
        else:  # historical
            if next_page:
                next_stage = "historical"
                next_page_token = next_page
                progress = 85
                pending = max(1, est_total - len(thread_ids))
                coverage = "Syncing historical emails..."
            else:
                next_stage = "completed"
                next_page_token = None
                next_synced_window_days = None
                progress = 100
                pending = 0
                coverage = "Full history synced (incremental active)"

        return {
            "threads": threads,
            "next_cursor": cursor or latest_history_id or None,
            "next_stage": next_stage,
            "next_page_token": next_page_token,
            "progress_percent": progress,
            "pending_emails": pending,
            "failed_count": failed_count,
            "coverage_label": coverage,
            "next_synced_window_days": next_synced_window_days,
        }
