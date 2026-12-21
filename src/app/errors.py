"""Domain exception hierarchy.

Messages attached to these exceptions must be sanitized and must never include
raw credentials, tokens, passwords, or private conversation content.
"""

from __future__ import annotations


class AppError(Exception):
    """Base error for all application-level failures."""


class ConfigurationError(AppError):
    """Raised when required configuration is missing or invalid."""


class AuthenticationError(AppError):
    """Raised when user or OAuth authentication fails or is expired/revoked."""


class NotFoundError(AppError):
    """Raised when a scoped resource does not exist."""


class ConflictError(AppError):
    """Raised when an operation conflicts with existing state."""


class ScopeIsolationError(AppError):
    """Raised when an operation violates user, account, or namespace isolation."""


class AccountInactiveError(AppError):
    """Raised when an operation requires an active connected account."""


class ProviderError(AppError):
    """Base error for memory or storage provider failures."""


class UnknownProviderError(ProviderError):
    """Raised when a requested provider is not registered."""


class DuplicateProviderError(ProviderError):
    """Raised when attempting to register an already-registered provider name."""


class ProviderUnavailableError(ProviderError):
    """Raised when a provider stub or offline backend cannot execute live operations."""


class StorageError(AppError):
    """Base error for object storage failures."""
