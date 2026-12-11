"""Intentionally naive last-write-wins SSA implementation used as a contrast.

This module is not the safety mechanism. It encodes the failure modes in the
task statement so the acceptance report can prove that the validator detects
and eliminates them.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


def deep_merge(current: dict[str, Any], incoming: dict[str, Any]) -> dict[str, Any]:
    for key, value in incoming.items():
        if isinstance(value, dict) and isinstance(current.get(key), dict):
            deep_merge(current[key], value)
        else:
            current[key] = copy.deepcopy(value)
    return current


@dataclass
class NaiveWrite:
    seq: int
    time: str
    key: str
    manager: str
    path: str
    value: Any
    expected_rv: int | None
    accepted: bool = True

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "time": self.time,
            "key": self.key,
            "manager": self.manager,
            "path": self.path,
            "value": self.value,
            "expected_rv": self.expected_rv,
            "accepted": self.accepted,
        }


class NaiveSSAEngine:
    """A faulty coordinator with coarse list ownership and no fencing."""

    def __init__(self) -> None:
        self.objects: dict[str, dict[str, Any]] = {}
        self.coarse_owners: dict[str, dict[str, str]] = {}
        self.managed_snapshots: dict[str, dict[str, Any]] = {}
        self.writes: list[NaiveWrite] = []
        self.events: list[dict[str, Any]] = []
        self.violations: list[dict[str, Any]] = []
        self.seq = 0
        self.conflict_errors = 0
        self.restart_count = 0

    def _now(self) -> str:
        return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    def _next(self) -> int:
        self.seq += 1
        return self.seq

    def event(self, event_type: str, **payload: Any) -> dict[str, Any]:
        event = {"seq": self._next(), "time": self._now(), "type": event_type, **payload}
        self.events.append(event)
        return event

    @staticmethod
    def _list_image(obj: dict[str, Any]) -> Any:
        containers = obj.get("spec", {}).get("containers", [])
        if isinstance(containers, list) and containers and isinstance(containers[0], dict):
            return containers[0].get("image")
        return None

    def apply(
        self,
        key: str,
        manager: str,
        obj: dict[str, Any],
        *,
        expected_rv: int | None = None,
        request_id: str = "",
    ) -> dict[str, Any]:
        current = self.objects.setdefault(key, {})
        previous_image = self._list_image(current)
        deep_merge(current, obj)
        current["_resource_version"] = int(current.get("_resource_version", 0)) + 1

        # Bug 1: every keyed-list descendant is collapsed to the list field.
        owners = self.coarse_owners.setdefault(key, {})
        if "containers" in obj.get("spec", {}):
            owners["spec.containers"] = manager

        # Bug 2: the last complete payload becomes a replayable managed snapshot.
        self.managed_snapshots[key] = copy.deepcopy(obj)
        image = self._list_image(current)
        write = NaiveWrite(
            seq=self._next(),
            time=self._now(),
            key=key,
            manager=manager,
            path="spec.containers[name=web].image",
            value=image,
            expected_rv=expected_rv,
        )
        self.writes.append(write)
        self.event(
            "naive-apply",
            key=key,
            manager=manager,
            request_id=request_id,
            expected_rv=expected_rv,
            rv=current["_resource_version"],
            image=image,
        )
        if previous_image is not None and image is not None and previous_image != image:
            self.violations.append(
                {
                    "code": "ALTERNATING_LIST_OVERWRITE",
                    "path": write.path,
                    "from_value": previous_image,
                    "to_value": image,
                    "manager": manager,
                    "seq": write.seq,
                }
            )
        if expected_rv is not None and expected_rv < current["_resource_version"] - 1:
            self.violations.append(
                {
                    "code": "STALE_APPLY_ROLLBACK",
                    "path": write.path,
                    "expected_rv": expected_rv,
                    "current_rv": current["_resource_version"],
                    "value": image,
                    "seq": write.seq,
                }
            )
        return copy.deepcopy(current)

    def unapply(self, key: str, manager: str) -> dict[str, Any]:
        current = self.objects.get(key)
        if current is not None:
            spec = current.setdefault("spec", {})
            spec.pop("containers", None)
        self.coarse_owners.setdefault(key, {}).pop("spec.containers", None)
        self.event("naive-unapply", key=key, manager=manager)
        self.violations.append(
            {
                "code": "UNAPPLY_LEFT_REPLAYABLE_MANAGED_STATE",
                "key": key,
                "manager": manager,
                "seq": self.seq,
            }
        )
        return copy.deepcopy(current or {})

    def delete(self, key: str) -> None:
        self.objects.pop(key, None)
        # The faulty implementation keeps managed fields/snapshots and owners.
        self.event("naive-delete", key=key, retained_managed_snapshot=key in self.managed_snapshots)
        self.violations.append(
            {"code": "DELETE_RETAINED_MANAGED_FIELDS", "key": key, "seq": self.seq}
        )

    def replay_managed_fields(self, key: str, *, reason: str) -> dict[str, Any]:
        snapshot = copy.deepcopy(self.managed_snapshots.get(key, {}))
        if not snapshot:
            return {}
        manager = self.coarse_owners.get(key, {}).get("spec.containers", "managed-fields-replay")
        result = self.apply(key, manager, snapshot, request_id=f"replay-{reason}")
        self.violations.append(
            {
                "code": "MANAGED_FIELDS_RESURRECTED",
                "key": key,
                "reason": reason,
                "manager": manager,
                "path": "spec.containers",
                "seq": self.seq,
            }
        )
        return result

    def simulate_controller_restart(self, key: str) -> list[str]:
        self.restart_count += 1
        # A restart loses the coarse ownership map but not the object values.
        self.coarse_owners.pop(key, None)
        issues: list[str] = []
        current = self.objects.get(key, {})
        if "containers" in current.get("spec", {}):
            issues.append(f"{key}/spec.containers[name=web].image has no owner after restart")
            self.violations.append(
                {"code": "UNOWNED_FIELD_AFTER_RESTART", "key": key, "seq": self.seq}
            )
        self.event("naive-restart", key=key, unowned=issues)
        return issues

    def audit(self) -> dict[str, Any]:
        unowned: list[str] = []
        for key, obj in self.objects.items():
            if "containers" in obj.get("spec", {}):
                owners = self.coarse_owners.get(key, {})
                if "spec.containers" not in owners:
                    unowned.append(f"{key}/spec.containers[name=web].image")
        codes = sorted({item["code"] for item in self.violations})
        return {
            "ok": not self.violations,
            "violation_count": len(self.violations),
            "codes": codes,
            "unowned_paths": unowned,
            "conflict_errors": self.conflict_errors,
            "writes": [write.to_dict() for write in self.writes],
            "events": self.events,
        }


def run_naive_incident() -> dict[str, Any]:
    """Run the same pathological interleaving against the faulty engine."""

    engine = NaiveSSAEngine()
    key = "default/widget-demo"
    base = {
        "apiVersion": "example.com/v1",
        "kind": "Widget",
        "metadata": {"namespace": "default", "name": "widget-demo", "uid": "uid-naive-1"},
        "spec": {
            "replicas": 2,
            "mode": "manual",
            "containers": [{"name": "web", "image": "nginx:1.20"}],
            "tags": ["a", "web"],
        },
    }
    engine.apply(key, "controller-a", base)
    engine.apply(
        key,
        "controller-b",
        {"spec": {"containers": [{"name": "web", "image": "nginx:2.0"}]}},
    )
    for manager, image in [
        ("controller-a", "nginx:3.0"),
        ("controller-b", "nginx:4.0"),
        ("controller-a", "nginx:5.0"),
        ("controller-b", "nginx:6.0"),
    ]:
        engine.apply(key, manager, {"spec": {"containers": [{"name": "web", "image": image}]}})

    # A delayed apply from the original controller rolls the image back.
    engine.apply(
        key,
        "controller-a",
        {"spec": {"replicas": 2, "containers": [{"name": "web", "image": "nginx:1.20"}]}},
        expected_rv=1,
    )

    engine.unapply(key, "controller-a")
    engine.replay_managed_fields(key, reason="after-unapply")
    engine.delete(key)
    engine.replay_managed_fields(key, reason="after-delete")
    engine.simulate_controller_restart(key)
    audit = engine.audit()
    audit["metrics"] = {
        "conflict_errors": engine.conflict_errors,
        "alternating_overwrites": sum(
            item["code"] == "ALTERNATING_LIST_OVERWRITE" for item in engine.violations
        ),
        "stale_rollbacks": sum(
            item["code"] == "STALE_APPLY_ROLLBACK" for item in engine.violations
        ),
        "resurrections": sum(
            item["code"] == "MANAGED_FIELDS_RESURRECTED" for item in engine.violations
        ),
        "delete_managed_retention": sum(
            item["code"] == "DELETE_RETAINED_MANAGED_FIELDS" for item in engine.violations
        ),
        "unowned_after_restart": sum(
            item["code"] == "UNOWNED_FIELD_AFTER_RESTART" for item in engine.violations
        ),
    }
    audit["ok"] = False
    audit["violations"] = engine.violations
    return audit
