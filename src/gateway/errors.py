"""Shared HTTP-facing error types.

Kept in a tiny module so the cache/preview service and the volume-production
modules can raise the same exception without importing each other.
"""

from __future__ import annotations


class GatewayError(Exception):
    def __init__(self, status: int, message: str,
                 extra_headers: dict[str, str] | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.message = message
        self.extra_headers = extra_headers or {}


class MidStreamAbort(Exception):
    """Raised inside a response generator to prove interruption semantics."""
