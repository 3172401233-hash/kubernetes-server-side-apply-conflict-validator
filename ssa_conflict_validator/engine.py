"""Transactional in-process server-side apply engine."""

from __future__ import annotations

import copy
import threading
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable

from .bounded import BoundedLRU, BoundedQueue, RingBuffer, estimate_bytes
from .config import ValidatorConfig, DEFAULT_CONFIG
from .errors import (
    Conflict,
    ConflictError,
    ObjectDeletedError,
    ObjectNotFoundError,
    OwnershipInvariantError,
    SSAError,
    StaleResourceVersionError,
)
from .ownership import (
    SYSTEM_DEFAULT_MANAGER,
    ManagedFieldIndex,
    OwnershipRecord,
    managed_fields_for,
)
from .paths import delete_path, format_path, get_path, parse_path
from .schema import CRDSchema, FieldSchema, SchemaRegistry, remove_empty_map_entries
from .schema import merge_generic


@dataclass(frozen=True)
class ObjectRef:
    namespace: str = "default"
    name: str = ""

    @property
    def key(self) -> str:
        return f"{self.namespace}/{self.name}"


def normalize_key(key: str | ObjectRef) -> str:
    if isinstance(key, ObjectRef):
        return key.key
    text = key if isinstance(key, str) else str(key)
    if not text:
        raise ValueError("object key must not be empty")
    if "/" in text:
        return text
    return f"default/{text}"


@dataclass
class ApplyRequest:
    key: str | ObjectRef
    manager: str
    object: dict[str, Any]
    force: bool = False
    expected_rv: int | None = None
    expected_uid: str | None = None
    request_id: str | None = None

    def normalized_key(self) -> str:
        return normalize_key(self.key)

    def size_estimate(self) -> int:
        return estimate_bytes(
            {
                "key": self.normalized_key(),
                "manager": self.manager,
                "object": self.object,
                "force": self.force,
                "expected_rv": self.expected_rv,
                "expected_uid": self.expected_uid,
                "request_id": self.request_id,
            }
        )


@dataclass
class ConflictRecord:
    seq: int
    time: str
    object_key: str
    manager: str
    kind: str
    forced: bool
    resource_version: int
    request_id: str
    conflicts: list[dict[str, Any]] = field(default_factory=list)
    message: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "time": self.time,
            "object_key": self.object_key,
            "manager": self.manager,
            "kind": self.kind,
            "forced": self.forced,
            "resource_version": self.resource_version,
            "request_id": self.request_id,
            "conflicts": self.conflicts,
            "message": self.message,
        }


@dataclass
class ObjectRecord:
    key: str
    namespace: str
    name: str
    uid: str
    group: str
    kind: str
    api_version: str
    resource_version: int
    schema_version: str
    obj: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "namespace": self.namespace,
            "name": self.name,
            "uid": self.uid,
            "group": self.group,
            "kind": self.kind,
            "api_version": self.api_version,
            "resource_version": self.resource_version,
            "schema_version": self.schema_version,
            "obj": self.obj,
        }


@dataclass
class Tombstone:
    key: str
    uid: str
    resource_version: int
    seq: int
    reason: str = "deleted"

    def to_dict(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "uid": self.uid,
            "resource_version": self.resource_version,
            "seq": self.seq,
            "reason": self.reason,
        }


@dataclass
class ApplyResult:
    request_id: str
    object_key: str
    manager: str
    apply_seq: int
    resource_version: int
    object: dict[str, Any]
    managed_fields: list[dict[str, Any]]
    requested_paths: list[str]
    removed_paths: list[str]
    defaulted_paths: list[str]
    transferred_paths: list[str]
    forced: bool
    conflicts: list[dict[str, Any]]

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "object_key": self.object_key,
            "manager": self.manager,
            "apply_seq": self.apply_seq,
            "resource_version": self.resource_version,
            "object": self.object,
            "managed_fields": self.managed_fields,
            "requested_paths": self.requested_paths,
            "removed_paths": self.removed_paths,
            "defaulted_paths": self.defaulted_paths,
            "transferred_paths": self.transferred_paths,
            "forced": self.forced,
            "conflicts": self.conflicts,
        }


@dataclass
class MutationResult:
    object_key: str
    resource_version: int
    removed_paths: list[str]
    removed_entries: int
    object: dict[str, Any]
    managed_fields: list[dict[str, Any]]

    def to_dict(self) -> dict[str, Any]:
        return {
            "object_key": self.object_key,
            "resource_version": self.resource_version,
            "removed_paths": self.removed_paths,
            "removed_entries": self.removed_entries,
            "object": self.object,
            "managed_fields": self.managed_fields,
        }


@dataclass
class DeleteResult:
    object_key: str
    uid: str
    resource_version: int
    removed_ownership_paths: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "object_key": self.object_key,
            "uid": self.uid,
            "resource_version": self.resource_version,
            "removed_ownership_paths": self.removed_ownership_paths,
        }


@dataclass
class AuditReport:
    ok: bool
    object_count: int
    ownership_count: int
    issues: list[str]

    def to_dict(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "object_count": self.object_count,
            "ownership_count": self.ownership_count,
            "issues": self.issues,
        }


MigrationFn = Callable[[dict[str, Any], CRDSchema, CRDSchema], dict[str, Any]]


class SSAConflictValidator:
    """Serializes writes per engine with a single global commit critical section."""

    def __init__(self, config: ValidatorConfig | None = None) -> None:
        self.config = (config or DEFAULT_CONFIG).validated()
        self.registry = SchemaRegistry()
        self.ownership = ManagedFieldIndex(self.config)
        self.object_cache: BoundedLRU[dict[str, Any]] = BoundedLRU(
            self.config.object_cache_max_entries,
            self.config.object_cache_max_bytes,
            name="object-cache",
        )
        self.pending: BoundedQueue[ApplyRequest] = BoundedQueue(
            self.config.pending_apply_max_entries,
            self.config.pending_apply_max_bytes,
            name="pending-applies",
        )
        self.conflict_log: RingBuffer[ConflictRecord] = RingBuffer(
            self.config.conflict_log_max_records,
            self.config.conflict_log_max_bytes,
            name="conflict-records",
        )
        self.events: RingBuffer[dict[str, Any]] = RingBuffer(
            self.config.event_ring_max_events,
            self.config.event_ring_max_bytes,
            name="events",
        )
        self.records: dict[str, ObjectRecord] = {}
        self.tombstones: dict[str, Tombstone] = {}
        self._lock = threading.Lock()
        self._sequence = 0
        self.counters = {
            "apply_accepted": 0,
            "apply_conflict_rejected": 0,
            "stale_rv_rejected": 0,
            "deleted_rejected": 0,
            "force_transfers": 0,
            "unapply": 0,
            "deletes": 0,
            "schema_upgrades": 0,
            "normal_patches": 0,
        }

    def _next_seq(self) -> int:
        self._sequence += 1
        return self._sequence

    @staticmethod
    def _now() -> str:
        return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    def _event(self, event_type: str, **payload: Any) -> dict[str, Any]:
        event = {"seq": self._next_seq(), "time": self._now(), "type": event_type, **payload}
        self.events.append(event)
        return event

    def stats(self) -> dict[str, Any]:
        return {
            "objects": len(self.records),
            "tombstones": len(self.tombstones),
            "sequence": self._sequence,
            "counters": dict(self.counters),
            "object_cache": self.object_cache.stats(),
            "managed_fields": self.ownership.stats(),
            "pending_applies": self.pending.stats(),
            "conflict_log": self.conflict_log.stats(),
            "events": self.events.stats(),
        }

    def _parse_api(self, obj: dict[str, Any]) -> tuple[str, str, str]:
        api_version = str(obj.get("apiVersion", "v1"))
        kind = str(obj.get("kind", "Unnamed"))
        if "/" in api_version:
            group, version = api_version.split("/", 1)
        else:
            group, version = "", api_version
        return group, kind, version

    def _fallback_schema(self, group: str, kind: str, version: str) -> CRDSchema:
        return CRDSchema(
            group,
            kind,
            version,
            {"spec": FieldSchema(type="object")},
            description="permissive fallback schema",
        )

    def _schema_for_request(self, obj: dict[str, Any]) -> CRDSchema:
        group, kind, version = self._parse_api(obj)
        try:
            return self.registry.get(group, kind, version)
        except SSAError:
            return self._fallback_schema(group, kind, version)

    def _schema_for_record(self, record: ObjectRecord) -> CRDSchema:
        try:
            return self.registry.get(record.group, record.kind, record.schema_version)
        except SSAError:
            return self._fallback_schema(record.group, record.kind, record.schema_version)

    @staticmethod
    def _object_identity(obj: dict[str, Any], key: str, seq: int) -> tuple[str, str, str]:
        metadata = obj.get("metadata")
        if isinstance(metadata, dict):
            namespace = str(metadata.get("namespace") or key.split("/", 1)[0])
            name = str(metadata.get("name") or key.split("/", 1)[1])
            uid = metadata.get("uid")
            if uid:
                return namespace, name, str(uid)
        else:
            namespace, name = key.split("/", 1)
        return namespace, name, f"uid-{key.replace('/', '-')}-{seq}"

    def _snapshot(self, record: ObjectRecord) -> dict[str, Any]:
        return {
            "key": record.key,
            "namespace": record.namespace,
            "name": record.name,
            "uid": record.uid,
            "apiVersion": record.api_version,
            "kind": record.kind,
            "resource_version": record.resource_version,
            "schema_version": record.schema_version,
            "object": copy.deepcopy(record.obj),
            "managed_fields": managed_fields_for(
                self.ownership, record.key, api_version=record.api_version, timestamp=self._now()
            ),
        }

    def _refresh_cache(self, record: ObjectRecord) -> None:
        snapshot = self._snapshot(record)
        self.object_cache.set(record.key, snapshot, size=estimate_bytes(snapshot))

    def read(self, key: str | ObjectRef) -> dict[str, Any]:
        object_key = normalize_key(key)
        with self._lock:
            record = self.records.get(object_key)
            if record is None:
                if object_key in self.tombstones:
                    tomb = self.tombstones[object_key]
                    raise ObjectDeletedError(
                        f"object {object_key} was deleted at resourceVersion {tomb.resource_version}",
                        details=tomb.to_dict(),
                    )
                raise ObjectNotFoundError(f"object {object_key} does not exist")
            cached = self.object_cache.get(object_key)
            if isinstance(cached, dict) and cached.get("resource_version") == record.resource_version:
                return copy.deepcopy(cached)
            snapshot = self._snapshot(record)
            self.object_cache.set(object_key, snapshot, size=estimate_bytes(snapshot))
            return copy.deepcopy(snapshot)

    def patch(
        self,
        key: str | ObjectRef,
        patch: dict[str, Any],
        *,
        manager: str = "normal-patch",
        expected_rv: int | None = None,
        return_snapshot: bool = True,
    ) -> dict[str, Any]:
        """Fast JSON merge patch path used by throughput regressions."""

        object_key = normalize_key(key)
        with self._lock:
            record = self.records.get(object_key)
            if record is None:
                if object_key in self.tombstones:
                    raise ObjectDeletedError(f"object {object_key} is deleted")
                raise ObjectNotFoundError(f"object {object_key} does not exist")
            if expected_rv is not None and expected_rv != record.resource_version:
                self.counters["stale_rv_rejected"] += 1
                raise StaleResourceVersionError(object_key, expected_rv, record.resource_version)
            record.obj = merge_generic(record.obj, patch)
            record.resource_version += 1
            self.counters["normal_patches"] += 1
            if not return_snapshot:
                return {
                    "key": object_key,
                    "resource_version": record.resource_version,
                    "manager": manager,
                }
            return self._snapshot(record)

    def submit(self, request: ApplyRequest) -> None:
        with self._lock:
            self.pending.enqueue(request, size=request.size_estimate())
            self._event("apply-queued", object_key=request.normalized_key(), manager=request.manager)

    def drain_pending(self, limit: int | None = None) -> list[dict[str, Any]]:
        results: list[dict[str, Any]] = []
        processed = 0
        while len(self.pending) and (limit is None or processed < limit):
            request = self.pending.popleft()
            processed += 1
            try:
                result = self.apply(request)
                results.append(
                    {
                        "request_id": request.request_id or "",
                        "ok": True,
                        "resource_version": result.resource_version,
                        "object_key": result.object_key,
                    }
                )
            except SSAError as error:
                results.append(
                    {
                        "request_id": request.request_id or "",
                        "ok": False,
                        "code": error.code,
                        "message": error.message,
                        "details": error.details,
                    }
                )
        return results

    def apply(self, request: ApplyRequest) -> ApplyResult:
        object_key = request.normalized_key()
        if not isinstance(request.object, dict):
            raise SSAError("apply object must be a JSON object")
        with self._lock:
            apply_seq = self._next_seq()
            request_id = request.request_id or f"apply-{apply_seq}"
            record = self.records.get(object_key)
            try:
                if record is None:
                    return self._create_apply(request, object_key, apply_seq, request_id)
                return self._update_apply(request, record, apply_seq, request_id)
            except ConflictError as error:
                self.counters["apply_conflict_rejected"] += 1
                self._event(
                    "apply-conflict",
                    object_key=object_key,
                    manager=request.manager,
                    request_id=request_id,
                    forced=request.force,
                    conflicts=[item.to_dict() for item in error.conflicts],
                )
                raise
            except StaleResourceVersionError:
                self.counters["stale_rv_rejected"] += 1
                self._event(
                    "apply-stale-rv",
                    object_key=object_key,
                    manager=request.manager,
                    request_id=request_id,
                )
                raise
            except ObjectDeletedError:
                self.counters["deleted_rejected"] += 1
                self._event(
                    "apply-deleted-rejected",
                    object_key=object_key,
                    manager=request.manager,
                    request_id=request_id,
                )
                raise

    def _log_conflict(
        self,
        record: ObjectRecord,
        request: ApplyRequest,
        request_id: str,
        conflicts: list[Conflict],
        *,
        kind: str,
    ) -> ConflictRecord:
        conflict_record = ConflictRecord(
            seq=self._next_seq(),
            time=self._now(),
            object_key=record.key,
            manager=request.manager,
            kind=kind,
            forced=request.force,
            resource_version=record.resource_version,
            request_id=request_id,
            conflicts=[item.to_dict() for item in conflicts],
            message=f"{len(conflicts)} conflicting field(s)",
        )
        self.conflict_log.append(conflict_record)
        return conflict_record

    @staticmethod
    def _value_at(obj: dict[str, Any], path: str) -> Any:
        try:
            return get_path(obj, parse_path(path))
        except (KeyError, IndexError, TypeError):
            return None

    def _preflight_ownership(self, upserts: list[OwnershipRecord], removed: list[OwnershipRecord]) -> None:
        current_entries = len(self.ownership)
        current_bytes = self.ownership.used_bytes
        removed_ids = {(record.object_key, record.path) for record in removed}
        projected_entries = current_entries - len(removed_ids)
        projected_bytes = current_bytes
        for record in removed:
            projected_bytes -= self.ownership._record_size(record)
        for record in upserts:
            identity = (record.object_key, record.path)
            old = self.ownership.get(record.object_key, record.path)
            if old is None:
                projected_entries += 1
                projected_bytes += self.ownership._record_size(record)
            else:
                projected_bytes += self.ownership._record_size(record) - self.ownership._record_size(old)
        config = self.config
        if (
            projected_entries > config.managed_field_max_entries
            or projected_bytes > config.managed_field_max_bytes
        ):
            from .errors import CapacityExceeded

            raise CapacityExceeded(
                "apply would exceed managed-field memory ceiling",
                details={
                    "projected_entries": projected_entries,
                    "max_entries": config.managed_field_max_entries,
                    "projected_bytes": projected_bytes,
                    "max_bytes": config.managed_field_max_bytes,
                },
            )

    def _result(
        self,
        request: ApplyRequest,
        record: ObjectRecord,
        apply_seq: int,
        request_id: str,
        *,
        requested_paths: list[str],
        removed_paths: list[str],
        defaulted_paths: list[str],
        transferred_paths: list[str],
        conflicts: list[Conflict],
    ) -> ApplyResult:
        snapshot = self._snapshot(record)
        return ApplyResult(
            request_id=request_id,
            object_key=record.key,
            manager=request.manager,
            apply_seq=apply_seq,
            resource_version=record.resource_version,
            object=snapshot["object"],
            managed_fields=snapshot["managed_fields"],
            requested_paths=requested_paths,
            removed_paths=removed_paths,
            defaulted_paths=defaulted_paths,
            transferred_paths=transferred_paths,
            forced=request.force,
            conflicts=[item.to_dict() for item in conflicts],
        )

    def _create_apply(
        self, request: ApplyRequest, object_key: str, apply_seq: int, request_id: str
    ) -> ApplyResult:
        tomb = self.tombstones.get(object_key)
        if tomb is not None and request.expected_rv is not None:
            raise ObjectDeletedError(
                f"delayed create/apply targets deleted {object_key}",
                details=tomb.to_dict(),
            )
        schema = self._schema_for_request(request.object)
        validation_errors = schema.validate(request.object)
        if validation_errors:
            from .errors import SchemaError

            raise SchemaError("; ".join(validation_errors), details={"errors": validation_errors})
        requested_paths = schema.ownable_paths(request.object)
        candidate = copy.deepcopy(request.object)
        defaulted_paths = schema.apply_defaults(candidate)
        namespace, name, uid = self._object_identity(candidate, object_key, apply_seq)
        group, kind, api_version = self._parse_api(candidate)
        new_rv = 1
        upserts = [
            OwnershipRecord(object_key, path, request.manager, apply_seq, new_rv, "apply")
            for path in requested_paths
        ]
        requested_set = set(requested_paths)
        for path in defaulted_paths:
            if path not in requested_set:
                upserts.append(
                    OwnershipRecord(object_key, path, SYSTEM_DEFAULT_MANAGER, apply_seq, new_rv, "default")
                )
        self._preflight_ownership(upserts, [])
        record = ObjectRecord(
            key=object_key,
            namespace=namespace,
            name=name,
            uid=request.expected_uid or uid,
            group=group,
            kind=kind,
            api_version=api_version,
            resource_version=new_rv,
            schema_version=schema.version,
            obj=candidate,
        )
        self.records[object_key] = record
        self.tombstones.pop(object_key, None)
        for ownership in upserts:
            self.ownership.set(ownership)
        self.counters["apply_accepted"] += 1
        self._refresh_cache(record)
        self._event(
            "apply-created",
            object_key=object_key,
            manager=request.manager,
            request_id=request_id,
            rv=new_rv,
            paths=len(requested_paths),
            defaulted=defaulted_paths,
        )
        return self._result(
            request,
            record,
            apply_seq,
            request_id,
            requested_paths=requested_paths,
            removed_paths=[],
            defaulted_paths=defaulted_paths,
            transferred_paths=[],
            conflicts=[],
        )

    def _update_apply(
        self, request: ApplyRequest, record: ObjectRecord, apply_seq: int, request_id: str
    ) -> ApplyResult:
        if request.expected_rv is not None and request.expected_rv != record.resource_version:
            raise StaleResourceVersionError(
                record.key, request.expected_rv, record.resource_version
            )
        schema = self._schema_for_record(record)
        validation_errors = schema.validate(request.object)
        if validation_errors:
            from .errors import SchemaError

            raise SchemaError("; ".join(validation_errors), details={"errors": validation_errors})

        requested_paths = schema.ownable_paths(request.object)
        requested_set = set(requested_paths)
        conflicts: list[Conflict] = []
        for path in requested_paths:
            owner = self.ownership.get(record.key, path)
            if owner is not None and owner.manager != request.manager:
                conflicts.append(
                    Conflict(
                        path=path,
                        manager=request.manager,
                        existing_manager=owner.manager,
                        requested_value=self._value_at(request.object, path),
                        existing_value=self._value_at(record.obj, path),
                    )
                )
        if conflicts and not request.force:
            self._log_conflict(record, request, request_id, conflicts, kind="CONFLICT")
            raise ConflictError(conflicts)
        if conflicts and request.force:
            self._log_conflict(record, request, request_id, conflicts, kind="FORCE_CONFLICT")
            self.counters["force_transfers"] += len(conflicts)

        candidate = copy.deepcopy(record.obj)
        removed_paths: list[str] = []
        removed_ownership: list[OwnershipRecord] = []
        for old_record in self.ownership.records_for_object(record.key):
            if old_record.manager != request.manager:
                continue
            if old_record.path in requested_set:
                continue
            removed_ownership.append(old_record)
            if delete_path(candidate, parse_path(old_record.path)):
                removed_paths.append(old_record.path)
        removed_entries = remove_empty_map_entries(candidate, schema)
        candidate = schema.merge(candidate, request.object)
        defaulted_paths = schema.apply_defaults(candidate)
        post_validation = schema.validate(candidate)
        if post_validation:
            from .errors import SchemaError

            raise SchemaError("; ".join(post_validation), details={"errors": post_validation})

        new_rv = record.resource_version + 1
        transferred_paths = [item.path for item in conflicts]
        upserts: list[OwnershipRecord] = []
        for path in requested_paths:
            source = "apply-force" if request.force and path in set(transferred_paths) else "apply"
            upserts.append(
                OwnershipRecord(record.key, path, request.manager, apply_seq, new_rv, source)
            )
        for path in defaulted_paths:
            if path in requested_set:
                continue
            if self.ownership.get(record.key, path) is None:
                upserts.append(
                    OwnershipRecord(
                        record.key, path, SYSTEM_DEFAULT_MANAGER, apply_seq, new_rv, "default"
                    )
                )
        self._preflight_ownership(upserts, removed_ownership)

        record.obj = candidate
        record.resource_version = new_rv
        record.schema_version = schema.version
        for old_record in removed_ownership:
            self.ownership.remove(record.key, old_record.path)
        for ownership in upserts:
            self.ownership.set(ownership)
        self.counters["apply_accepted"] += 1
        self._refresh_cache(record)
        self._event(
            "apply-accepted",
            object_key=record.key,
            manager=request.manager,
            request_id=request_id,
            rv=new_rv,
            requested=len(requested_paths),
            removed=removed_paths,
            defaulted=defaulted_paths,
            forced=request.force,
            transferred=transferred_paths,
        )
        return self._result(
            request,
            record,
            apply_seq,
            request_id,
            requested_paths=requested_paths,
            removed_paths=removed_paths,
            defaulted_paths=defaulted_paths,
            transferred_paths=transferred_paths,
            conflicts=conflicts,
        )

    def unapply(
        self,
        key: str | ObjectRef,
        manager: str,
        *,
        expected_rv: int | None = None,
        paths: list[str] | tuple[str, ...] | None = None,
    ) -> MutationResult:
        object_key = normalize_key(key)
        with self._lock:
            record = self.records.get(object_key)
            if record is None:
                if object_key in self.tombstones:
                    raise ObjectDeletedError(f"object {object_key} is deleted")
                raise ObjectNotFoundError(f"object {object_key} does not exist")
            if expected_rv is not None and expected_rv != record.resource_version:
                self.counters["stale_rv_rejected"] += 1
                raise StaleResourceVersionError(object_key, expected_rv, record.resource_version)
            schema = self._schema_for_record(record)
            selected = set(paths) if paths is not None else None
            owned_records = [
                item
                for item in self.ownership.records_for_object(object_key)
                if item.manager == manager and (selected is None or item.path in selected)
            ]
            candidate = copy.deepcopy(record.obj)
            removed_paths: list[str] = []
            for ownership in owned_records:
                if delete_path(candidate, parse_path(ownership.path)):
                    removed_paths.append(ownership.path)
            removed_entries = remove_empty_map_entries(candidate, schema)
            changed = bool(owned_records or removed_paths or removed_entries)
            new_rv = record.resource_version + 1 if changed else record.resource_version
            record.obj = candidate
            record.resource_version = new_rv
            for ownership in owned_records:
                self.ownership.remove(object_key, ownership.path)
            if changed:
                self.counters["unapply"] += 1
                self._refresh_cache(record)
                self._event(
                    "unapply",
                    object_key=object_key,
                    manager=manager,
                    rv=new_rv,
                    removed_paths=[item.path for item in owned_records],
                    removed_entries=removed_entries,
                )
            snapshot = self._snapshot(record)
            return MutationResult(
                object_key=object_key,
                resource_version=new_rv,
                removed_paths=[item.path for item in owned_records],
                removed_entries=removed_entries,
                object=snapshot["object"],
                managed_fields=snapshot["managed_fields"],
            )

    def delete_object(self, key: str | ObjectRef, *, expected_rv: int | None = None) -> DeleteResult:
        object_key = normalize_key(key)
        with self._lock:
            record = self.records.get(object_key)
            if record is None:
                if object_key in self.tombstones:
                    raise ObjectDeletedError(f"object {object_key} is already deleted")
                raise ObjectNotFoundError(f"object {object_key} does not exist")
            if expected_rv is not None and expected_rv != record.resource_version:
                self.counters["stale_rv_rejected"] += 1
                raise StaleResourceVersionError(object_key, expected_rv, record.resource_version)
            removed_ownership = self.ownership.remove_object(object_key)
            new_rv = record.resource_version + 1
            tombstone = Tombstone(
                key=object_key,
                uid=record.uid,
                resource_version=new_rv,
                seq=self._next_seq(),
            )
            self.tombstones[object_key] = tombstone
            self.records.pop(object_key, None)
            self.object_cache.delete(object_key)
            self.counters["deletes"] += 1
            self._event(
                "object-deleted",
                object_key=object_key,
                uid=record.uid,
                rv=new_rv,
                removed_ownership=removed_ownership,
            )
            return DeleteResult(object_key, record.uid, new_rv, removed_ownership)

    def upgrade_schema(
        self,
        group: str,
        kind: str,
        new_schema: CRDSchema,
        *,
        migration: MigrationFn | None = None,
    ) -> dict[str, Any]:
        with self._lock:
            self.registry.register(new_schema, current=True)
            upgraded: list[dict[str, Any]] = []
            for record in list(self.records.values()):
                if record.group != group or record.kind != kind:
                    continue
                old_schema = self.registry.get(group, kind, record.schema_version)
                candidate = copy.deepcopy(record.obj)
                migration_report: dict[str, Any] = {}
                if migration is not None:
                    migration_report = migration(candidate, old_schema, new_schema) or {}
                defaulted_paths = new_schema.apply_defaults(candidate)
                errors = new_schema.validate(candidate)
                if errors:
                    from .errors import SchemaError

                    raise SchemaError("; ".join(errors), details={"errors": errors})
                renames = migration_report.get("renames", {}) or {}
                removed_old_paths = set(migration_report.get("removed_paths", []) or [])
                old_records = self.ownership.records_for_object(record.key)
                upserts: list[OwnershipRecord] = []
                removed_ownership: list[OwnershipRecord] = []
                moved: list[dict[str, str]] = []
                for old in old_records:
                    if old.path in removed_old_paths:
                        removed_ownership.append(old)
                        continue
                    new_path = str(renames.get(old.path, old.path))
                    if new_path != old.path:
                        moved.append({"from": old.path, "to": new_path})
                    removed_ownership.append(old)
                    upserts.append(
                        OwnershipRecord(
                            record.key,
                            new_path,
                            old.manager,
                            old.apply_id,
                            record.resource_version + 1,
                            "schema-migration",
                        )
                    )
                migrated_paths = {ownership_record.path for ownership_record in upserts}
                for path in defaulted_paths:
                    if path not in migrated_paths and self.ownership.get(record.key, path) is None:
                        upserts.append(
                            OwnershipRecord(
                                record.key,
                                path,
                                SYSTEM_DEFAULT_MANAGER,
                                self._sequence,
                                record.resource_version + 1,
                                "schema-default",
                            )
                        )
                self._preflight_ownership(upserts, removed_ownership)
                record.obj = candidate
                record.schema_version = new_schema.version
                record.resource_version += 1
                for old in removed_ownership:
                    self.ownership.remove(record.key, old.path)
                for ownership in upserts:
                    self.ownership.set(ownership)
                self._refresh_cache(record)
                self.counters["schema_upgrades"] += 1
                upgraded.append(
                    {
                        "object_key": record.key,
                        "resource_version": record.resource_version,
                        "defaulted_paths": defaulted_paths,
                        "moved_paths": moved,
                        "removed_paths": sorted(removed_old_paths),
                    }
                )
            self._event(
                "schema-upgraded",
                group=group,
                kind=kind,
                version=new_schema.version,
                upgraded_objects=[item["object_key"] for item in upgraded],
            )
            return {"schema": new_schema.key, "upgraded": upgraded}

    def audit(self, object_key: str | ObjectRef | None = None) -> AuditReport:
        with self._lock:
            issues = self.ownership.audit()
            keys = [normalize_key(object_key)] if object_key is not None else list(self.records)
            for key in keys:
                record = self.records.get(key)
                if record is None:
                    continue
                schema = self._schema_for_record(record)
                expected_paths = schema.ownable_paths(record.obj)
                for path in expected_paths:
                    owner = self.ownership.owner(key, path)
                    if owner is None:
                        issues.append(f"unowned field {key}/{path}")
                    try:
                        get_path(record.obj, parse_path(path))
                    except (KeyError, IndexError, TypeError):
                        issues.append(f"owned path missing value {key}/{path}")
                for ownership in self.ownership.records_for_object(key):
                    try:
                        get_path(record.obj, parse_path(ownership.path))
                    except (KeyError, IndexError, TypeError):
                        issues.append(
                            f"ownership points to missing path {key}/{ownership.path} owner={ownership.manager}"
                        )
                managers = [item.manager for item in self.ownership.records_for_object(key)]
                if len(managers) != len(set((item.path, item.manager) for item in self.ownership.records_for_object(key))):
                    issues.append(f"duplicate ownership assignment in {key}")
            return AuditReport(
                ok=not issues,
                object_count=len(self.records),
                ownership_count=len(self.ownership),
                issues=issues,
            )

    def export_snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "format": "ssa-conflict-validator-snapshot/1",
                "config": {
                    name: getattr(self.config, name)
                    for name in ValidatorConfig.__dataclass_fields__
                },
                "sequence": self._sequence,
                "counters": dict(self.counters),
                "schemas": [schema.to_dict() for schema in self.registry._schemas.values()],
                "schema_current": self.registry.current_entries(),
                "records": [record.to_dict() for record in self.records.values()],
                "ownership": self.ownership.export(),
                "tombstones": [tomb.to_dict() for tomb in self.tombstones.values()],
            }

    @classmethod
    def from_snapshot(
        cls, snapshot: dict[str, Any], config: ValidatorConfig | None = None
    ) -> "SSAConflictValidator":
        restored_config = config or ValidatorConfig(**snapshot["config"]).validated()
        engine = cls(restored_config)
        engine._sequence = int(snapshot.get("sequence", 0))
        engine.counters.update(snapshot.get("counters", {}))
        engine.records = {
            item["key"]: ObjectRecord(**item) for item in snapshot.get("records", [])
        }
        engine.tombstones = {
            item["key"]: Tombstone(**item) for item in snapshot.get("tombstones", [])
        }
        engine.ownership.load(snapshot.get("ownership", []))
        engine.registry.load_dict(snapshot)
        for record in engine.records.values():
            engine._refresh_cache(record)
        engine._event("engine-restored", objects=len(engine.records), ownership=len(engine.ownership))
        return engine

    def restart_controllers(self, reconciliations: list[ApplyRequest]) -> list[ApplyResult]:
        """Apply stable-manager reconciliations after a process restart."""

        results: list[ApplyResult] = []
        for request in reconciliations:
            snapshot = self.read(request.key)
            if request.expected_rv is None:
                request.expected_rv = snapshot["resource_version"]
            results.append(self.apply(request))
        return results
