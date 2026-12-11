"""Typed errors used by the SSA conflict validator."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class SSAError(Exception):
    """Base class for all deterministic validator failures."""

    code = "SSA_ERROR"
    status = 400

    def __init__(self, message: str, *, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.details = details or {}


@dataclass(frozen=True)
class Conflict:
    """One field-path ownership conflict."""

    path: str
    manager: str
    existing_manager: str
    requested_value: Any = None
    existing_value: Any = None
    reason: str = "OWNER_CONFLICT"

    def to_dict(self) -> dict[str, Any]:
        return {
            "path": self.path,
            "manager": self.manager,
            "existing_manager": self.existing_manager,
            "requested_value": self.requested_value,
            "existing_value": self.existing_value,
            "reason": self.reason,
        }


class ConflictError(SSAError):
    """Raised when an unforced apply touches a field owned by another manager."""

    code = "CONFLICT"
    status = 409

    def __init__(self, conflicts: list[Conflict], *, message: str | None = None) -> None:
        self.conflicts = conflicts
        paths = ", ".join(item.path for item in conflicts[:8])
        super().__init__(
            message or f"server-side apply conflict on {len(conflicts)} field(s): {paths}",
            details={"conflicts": [item.to_dict() for item in conflicts]},
        )


class StaleResourceVersionError(SSAError):
    """Raised when a delayed write carries an obsolete resourceVersion."""

    code = "STALE_RESOURCE_VERSION"
    status = 409

    def __init__(self, key: str, expected: int | None, current: int) -> None:
        self.key = key
        self.expected = expected
        self.current = current
        super().__init__(
            f"stale resourceVersion for {key}: expected {expected}, current {current}",
            details={"key": key, "expected_resource_version": expected, "current_resource_version": current},
        )


class ObjectNotFoundError(SSAError):
    code = "NOT_FOUND"
    status = 404


class ObjectDeletedError(SSAError):
    """Raised when a stale or delayed operation targets a deletion tombstone."""

    code = "OBJECT_DELETED"
    status = 410


class CapacityExceeded(SSAError):
    """Raised when a safety-critical bounded structure reaches its limit."""

    code = "CAPACITY_EXCEEDED"
    status = 507


class SchemaError(SSAError):
    code = "SCHEMA_ERROR"
    status = 400


class OwnershipInvariantError(SSAError):
    code = "OWNERSHIP_INVARIANT"
    status = 500
