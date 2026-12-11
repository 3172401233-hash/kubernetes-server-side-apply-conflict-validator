"""Exclusive field-ownership index and Kubernetes-like managedFields rendering."""

from __future__ import annotations

from dataclasses import dataclass, asdict
from typing import Any, Iterable

from .bounded import estimate_bytes
from .config import ValidatorConfig
from .errors import CapacityExceeded
from .paths import parse_path


SYSTEM_DEFAULT_MANAGER = "system/schema-default"


@dataclass(frozen=True)
class OwnershipRecord:
    object_key: str
    path: str
    manager: str
    apply_id: int
    resource_version: int
    source: str = "apply"

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


class ManagedFieldIndex:
    """Every ``(object, path)`` maps to exactly one manager.

    The index has explicit entry and byte ceilings. Security-critical ownership
    inserts reject at capacity instead of evicting another object's owner.
    """

    def __init__(self, config: ValidatorConfig) -> None:
        self.config = config
        self._records: dict[tuple[str, str], OwnershipRecord] = {}
        self.used_bytes = 0
        self.rejections = 0

    def __len__(self) -> int:
        return len(self._records)

    @staticmethod
    def _record_size(record: OwnershipRecord) -> int:
        return estimate_bytes(record.to_dict()) + 128

    def stats(self) -> dict[str, int]:
        return {
            "entries": len(self._records),
            "max_entries": self.config.managed_field_max_entries,
            "used_bytes": self.used_bytes,
            "max_bytes": self.config.managed_field_max_bytes,
            "rejections": self.rejections,
        }

    def get(self, object_key: str, path: str) -> OwnershipRecord | None:
        return self._records.get((object_key, path))

    def owner(self, object_key: str, path: str) -> str | None:
        record = self.get(object_key, path)
        return record.manager if record else None

    def set(self, record: OwnershipRecord) -> None:
        identity = (record.object_key, record.path)
        old = self._records.get(identity)
        new_size = self._record_size(record)
        if old is None:
            projected_entries = len(self._records) + 1
            projected_bytes = self.used_bytes + new_size
        else:
            projected_entries = len(self._records)
            projected_bytes = self.used_bytes - self._record_size(old) + new_size
        if (
            projected_entries > self.config.managed_field_max_entries
            or projected_bytes > self.config.managed_field_max_bytes
        ):
            self.rejections += 1
            raise CapacityExceeded(
                "managed-field ownership capacity reached",
                details={
                    "entries": projected_entries,
                    "max_entries": self.config.managed_field_max_entries,
                    "used_bytes": projected_bytes,
                    "max_bytes": self.config.managed_field_max_bytes,
                },
            )
        if old is not None:
            self.used_bytes -= self._record_size(old)
        self._records[identity] = record
        self.used_bytes += new_size

    def remove(self, object_key: str, path: str) -> bool:
        record = self._records.pop((object_key, path), None)
        if record is None:
            return False
        self.used_bytes -= self._record_size(record)
        return True

    def remove_object(self, object_key: str) -> int:
        paths = [path for key, path in self._records if key == object_key]
        for path in paths:
            self.remove(object_key, path)
        return len(paths)

    def paths_for_object(self, object_key: str) -> list[str]:
        return [path for key, path in self._records if key == object_key]

    def paths_for_manager(self, object_key: str, manager: str) -> list[str]:
        return [
            path
            for (key, path), record in self._records.items()
            if key == object_key and record.manager == manager
        ]

    def records_for_object(self, object_key: str) -> list[OwnershipRecord]:
        return [record for (key, _), record in self._records.items() if key == object_key]

    def audit(self) -> list[str]:
        issues: list[str] = []
        seen: set[tuple[str, str]] = set()
        for (object_key, path), record in self._records.items():
            identity = (object_key, path)
            if identity in seen:
                issues.append(f"duplicate ownership key {object_key}/{path}")
            seen.add(identity)
            if not record.manager:
                issues.append(f"empty manager for {object_key}/{path}")
        if self.used_bytes < 0:
            issues.append("negative managed-field byte accounting")
        return issues

    def export(self) -> list[dict[str, Any]]:
        return [record.to_dict() for record in self._records.values()]

    def load(self, records: Iterable[dict[str, Any]]) -> None:
        self._records.clear()
        self.used_bytes = 0
        for raw in records:
            record = OwnershipRecord(**raw)
            self.set(record)


def _fields_v1_token(segment: tuple[str, Any]) -> str:
    kind, payload = segment
    if kind == "field":
        return str(payload)
    if kind == "entry":
        return "k:" + ",".join(f"{key}={value}" for key, value in tuple(payload))
    if kind == "set":
        return f"k:={payload}"
    if kind == "index":
        return str(int(payload))
    return str(payload)


def build_fields_v1(paths: Iterable[str]) -> dict[str, Any]:
    """Build the nested ``fieldsV1`` shape from canonical owned paths."""

    root: dict[str, Any] = {}
    for path in sorted(set(paths)):
        current = root
        segments = parse_path(path)
        for position, segment in enumerate(segments):
            token = _fields_v1_token(segment)
            last = position == len(segments) - 1
            if last:
                current[token] = {}
            else:
                child = current.get(token)
                if not isinstance(child, dict):
                    child = {}
                    current[token] = child
                current = child
    return root


def managed_fields_for(
    index: ManagedFieldIndex,
    object_key: str,
    *,
    api_version: str = "example.com/v1",
    timestamp: str = "",
) -> list[dict[str, Any]]:
    grouped: dict[str, list[str]] = {}
    for record in index.records_for_object(object_key):
        grouped.setdefault(record.manager, []).append(record.path)
    entries: list[dict[str, Any]] = []
    for manager in sorted(grouped):
        entries.append(
            {
                "manager": manager,
                "operation": "Apply",
                "apiVersion": api_version,
                "time": timestamp,
                "fieldsType": "FieldsV1",
                "fieldsV1": build_fields_v1(grouped[manager]),
                "paths": sorted(grouped[manager]),
            }
        )
    return entries
