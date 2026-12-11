"""Configuration and real memory ceilings for the validator."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ValidatorConfig:
    """Limits are enforced by entries and conservative JSON byte estimates."""

    object_cache_max_entries: int = 256
    object_cache_max_bytes: int = 4 * 1024 * 1024

    managed_field_max_entries: int = 4096
    managed_field_max_bytes: int = 8 * 1024 * 1024

    pending_apply_max_entries: int = 1024
    pending_apply_max_bytes: int = 2 * 1024 * 1024

    conflict_log_max_records: int = 2048
    conflict_log_max_bytes: int = 4 * 1024 * 1024

    event_ring_max_events: int = 4096
    event_ring_max_bytes: int = 8 * 1024 * 1024

    benchmark_patches: int = 4000
    benchmark_objects: int = 256
    performance_min_ratio: float = 0.80

    def validated(self) -> "ValidatorConfig":
        for name, value in self.__dict__.items():
            if name.endswith(("entries", "records", "events", "patches", "objects")) and int(value) <= 0:
                raise ValueError(f"{name} must be positive")
            if name.endswith("bytes") and int(value) <= 0:
                raise ValueError(f"{name} must be positive")
        if not 0.0 < self.performance_min_ratio <= 1.0:
            raise ValueError("performance_min_ratio must be in (0, 1]")
        return self


DEFAULT_CONFIG = ValidatorConfig().validated()
