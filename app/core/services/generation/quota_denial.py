"""Typed evidence of a documented provider-side quota refusal."""

from typing import Literal


class ProviderError(Exception):
    """Sanitized generation failure shared by routes and their callers."""

    def __init__(self, provider: str, reason: str):
        super().__init__(f"[{provider}] {reason}")
        self.provider = provider
        self.reason = reason


class DefinitiveQuotaDeniedError(ProviderError):
    """The provider answered definitively that no inference was accepted."""

    def __init__(
        self,
        scope: Literal["model", "pool"],
        pool: str | None = None,
        *,
        provider: str = "generation",
    ):
        if scope not in {"model", "pool"} or (scope == "pool" and not pool):
            raise ValueError("Authoritative quota scope is required")
        self.scope = scope
        self.pool = pool
        super().__init__(provider, "Definitive generation quota denial")
