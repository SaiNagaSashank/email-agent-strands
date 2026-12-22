"""User authentication sessions and encrypted OAuth token handling."""

from __future__ import annotations

import base64
import hashlib
import secrets
from datetime import datetime, timedelta, timezone

from cryptography.fernet import Fernet, InvalidToken
from sqlalchemy import select

from app.db.base import DatabaseManager
from app.db.orm import AuthSessionORM, UserORM
from app.errors import AuthenticationError
from app.models.account import User, new_id, utc_now


def _derive_fernet_key(secret: str) -> bytes:
    digest = hashlib.sha256(secret.encode("utf-8")).digest()
    return base64.urlsafe_b64encode(digest)


def _as_utc(dt: datetime) -> datetime:
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


class TokenCipher:
    """Symmetric Fernet cipher for encrypting OAuth tokens at rest."""

    def __init__(self, secret: str | None = None) -> None:
        self._has_stable_key = bool(secret and secret.strip())
        raw_secret = secret.strip() if secret and secret.strip() else secrets.token_urlsafe(32)
        self._fernet = Fernet(_derive_fernet_key(raw_secret))

    @property
    def has_stable_key(self) -> bool:
        """Whether ciphertext remains decryptable after an application restart."""
        return self._has_stable_key

    def encrypt_bytes(self, plaintext: bytes) -> bytes:
        """Authenticated encryption for opaque application archives."""
        return self._fernet.encrypt(plaintext)

    def decrypt_bytes(self, ciphertext: bytes) -> bytes:
        try:
            return self._fernet.decrypt(ciphertext)
        except InvalidToken as exc:
            raise AuthenticationError("Encrypted workspace snapshot could not be authenticated") from exc

    def encrypt(self, plaintext: str) -> str:
        return self._fernet.encrypt(plaintext.encode("utf-8")).decode("ascii")

    def decrypt(self, ciphertext: str) -> str:
        try:
            return self._fernet.decrypt(ciphertext.encode("ascii")).decode("utf-8")
        except InvalidToken as exc:
            raise AuthenticationError("Stored OAuth token could not be decrypted") from exc


class AuthSessionService:
    """Issues and validates server-backed bearer session tokens."""

    def __init__(self, db: DatabaseManager, *, ttl_hours: int = 24) -> None:
        self._db = db
        self._ttl_hours = ttl_hours

    @staticmethod
    def _hash_token(raw_token: str) -> str:
        return hashlib.sha256(raw_token.encode("utf-8")).hexdigest()

    def issue_token(self, user_id: str) -> str:
        raw_token = f"sat_{secrets.token_urlsafe(32)}"
        now = utc_now()
        with self._db.session() as db:
            if db.get(UserORM, user_id) is None:
                raise AuthenticationError("User does not exist")
            db.add(
                AuthSessionORM(
                    token_id=new_id("tok"),
                    user_id=user_id,
                    token_hash=self._hash_token(raw_token),
                    expires_at=now + timedelta(hours=self._ttl_hours),
                    created_at=now,
                )
            )
        return raw_token

    def authenticate(self, raw_token: str) -> User:
        cleaned = raw_token.strip()
        if not cleaned:
            raise AuthenticationError("Missing bearer token")
        token_hash = self._hash_token(cleaned)
        now = utc_now()
        with self._db.session() as db:
            row = db.execute(
                select(AuthSessionORM).where(AuthSessionORM.token_hash == token_hash)
            ).scalar_one_or_none()
            if row is None or row.revoked_at is not None:
                raise AuthenticationError("Invalid or revoked authentication token")
            if _as_utc(row.expires_at) <= now:
                raise AuthenticationError("Authentication token expired")
            user_row = db.get(UserORM, row.user_id)
            if user_row is None or not user_row.is_active:
                raise AuthenticationError("Authenticated user is inactive or missing")
            return User.model_validate(user_row)

    def revoke_token(self, raw_token: str) -> None:
        token_hash = self._hash_token(raw_token.strip())
        with self._db.session() as db:
            row = db.execute(
                select(AuthSessionORM).where(AuthSessionORM.token_hash == token_hash)
            ).scalar_one_or_none()
            if row is not None:
                row.revoked_at = utc_now()
