"""Deterministic validator for server-side apply ownership and fencing."""

__version__ = "1.0.0"

from .acceptance import run_acceptance
from .bounded import BoundedLRU, BoundedQueue, RingBuffer, estimate_bytes
from .config import ValidatorConfig
from .engine import ApplyRequest, ApplyResult, SSAConflictValidator
from .errors import (
    CapacityExceeded,
    ConflictError,
    ObjectDeletedError,
    ObjectNotFoundError,
    SSAError,
    StaleResourceVersionError,
)
from .naive import NaiveSSAEngine
from .paths import format_path, parse_path
from .schema import CRDSchema, FieldSchema, SchemaRegistry
from .scenarios import run_memory_pressure, run_naive_incident, run_safe_incident

__all__ = [
    "ApplyRequest",
    "ApplyResult",
    "BoundedLRU",
    "BoundedQueue",
    "CRDSchema",
    "CapacityExceeded",
    "ConflictError",
    "FieldSchema",
    "NaiveSSAEngine",
    "ObjectDeletedError",
    "ObjectNotFoundError",
    "RingBuffer",
    "SSAConflictValidator",
    "SSAError",
    "SchemaRegistry",
    "StaleResourceVersionError",
    "ValidatorConfig",
    "__version__",
    "estimate_bytes",
    "format_path",
    "parse_path",
    "run_acceptance",
    "run_memory_pressure",
    "run_naive_incident",
    "run_safe_incident",
]
