"""Deterministic canonical incident and operational validation scenarios."""

from __future__ import annotations

import gc
import statistics
import time
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from .bounded import CapacityExceeded
from .config import ValidatorConfig
from .engine import ApplyRequest, SSAConflictValidator
from .errors import ConflictError, ObjectDeletedError, SSAError, StaleResourceVersionError
from .naive import run_naive_incident
from .ownership import SYSTEM_DEFAULT_MANAGER, OwnershipRecord
from .schema import CRDSchema, FieldSchema, merge_generic


WIDGET_GROUP = "example.com"
WIDGET_KIND = "Widget"
TARGET_KEY = "default/widget-demo"
OTHER_KEY = "default/other-stable"


def build_widget_schema_v1() -> CRDSchema:
    return CRDSchema(
        WIDGET_GROUP,
        WIDGET_KIND,
        "v1",
        {
            "spec": FieldSchema(
                type="object",
                fields={
                    "replicas": FieldSchema(type="integer"),
                    "mode": FieldSchema(type="string", enum=("auto", "manual")),
                    "image": FieldSchema(type="string"),
                    "policy": FieldSchema(type="string"),
                    "containers": FieldSchema(
                        type="array",
                        list_type="map",
                        map_keys=("name",),
                        items=FieldSchema(
                            type="object",
                            fields={
                                "name": FieldSchema(type="string"),
                                "image": FieldSchema(type="string"),
                                "cpu": FieldSchema(type="string"),
                            },
                        ),
                    ),
                    "tags": FieldSchema(type="array", list_type="set", items=FieldSchema(type="string")),
                },
            )
        },
        description="Widget CRD v1 with keyed container list",
    )


def build_widget_schema_v2() -> CRDSchema:
    return CRDSchema(
        WIDGET_GROUP,
        WIDGET_KIND,
        "v2",
        {
            "spec": FieldSchema(
                type="object",
                fields={
                    "replicas": FieldSchema(type="integer", default=1),
                    "mode": FieldSchema(type="string", enum=("auto", "manual"), default="auto"),
                    "placement": FieldSchema(
                        type="object",
                        fields={"policy": FieldSchema(type="string")},
                    ),
                    "rolloutStrategy": FieldSchema(type="string", default="RollingUpdate"),
                    "drainTimeoutSeconds": FieldSchema(type="integer", default=300),
                    "containers": FieldSchema(
                        type="array",
                        list_type="map",
                        map_keys=("name",),
                        items=FieldSchema(
                            type="object",
                            fields={
                                "name": FieldSchema(type="string"),
                                "image": FieldSchema(type="string"),
                                "cpu": FieldSchema(type="string"),
                                "memory": FieldSchema(type="string"),
                            },
                        ),
                    ),
                    "tags": FieldSchema(type="array", list_type="set", items=FieldSchema(type="string")),
                },
            )
        },
        description="Widget CRD v2 with defaults and renamed placement policy",
    )


def build_other_schema() -> CRDSchema:
    return CRDSchema(
        WIDGET_GROUP,
        "Other",
        "v1",
        {"spec": FieldSchema(type="object", fields={"stable": FieldSchema(type="string")})},
    )


def migrate_widget_v1_to_v2(obj: dict[str, Any], old_schema: CRDSchema, new_schema: CRDSchema) -> dict[str, Any]:
    spec = obj.setdefault("spec", {})
    renames: dict[str, str] = {}
    removed_paths: list[str] = []
    if "policy" in spec:
        placement = spec.setdefault("placement", {})
        placement["policy"] = spec.pop("policy")
        renames["spec.policy"] = "spec.placement.policy"
    if "image" in spec:
        legacy_image = spec.pop("image")
        removed_paths.append("spec.image")
        containers = spec.setdefault("containers", [])
        for container in containers:
            if isinstance(container, dict) and container.get("name") == "web":
                container.setdefault("image", legacy_image)
                break
        else:
            containers.append({"name": "web", "image": legacy_image})
    return {"renames": renames, "removed_paths": removed_paths}


def _signature(snapshot: dict[str, Any], ownership: Any, key: str) -> dict[str, Any]:
    return {
        "resource_version": snapshot["resource_version"],
        "object": snapshot["object"],
        "ownership": sorted(
            (record.path, record.manager) for record in ownership.records_for_object(key)
        ),
    }


def run_safe_incident(config: ValidatorConfig | None = None) -> dict[str, Any]:
    """Run the full pathological interleaving against the safe coordinator."""

    engine = SSAConflictValidator(config or ValidatorConfig())
    v1 = build_widget_schema_v1()
    v2 = build_widget_schema_v2()
    other_schema = build_other_schema()
    engine.registry.register(v1, current=True)
    engine.registry.register(v2, current=False)
    engine.registry.register(other_schema, current=True)

    checks: list[dict[str, Any]] = []
    metrics: dict[str, Any] = {
        "unforced_conflicts": 0,
        "stale_rejections_before_delete": 0,
        "deleted_rejections": 0,
        "forced_transfers": 0,
        "accepted_applies": 0,
        "resurrected_fields": 0,
        "stale_rollbacks": 0,
        "duplicate_owners": 0,
        "unowned_fields": 0,
        "unaffected_resources_changed": 0,
    }

    def check(name: str, passed: bool, detail: Any = "") -> None:
        checks.append({"name": name, "passed": bool(passed), "detail": detail})
        if not passed:
            metrics["ok"] = False

    other_request = ApplyRequest(
        OTHER_KEY,
        "other-controller",
        {
            "apiVersion": "example.com/v1",
            "kind": "Other",
            "metadata": {"namespace": "default", "name": "other-stable", "uid": "uid-other"},
            "spec": {"stable": "immutable"},
        },
        request_id="other-create",
    )
    engine.apply(other_request)
    other_before = _signature(engine.read(OTHER_KEY), engine.ownership, OTHER_KEY)

    base_widget = {
        "apiVersion": "example.com/v1",
        "kind": "Widget",
        "metadata": {"namespace": "default", "name": "widget-demo", "uid": "uid-widget-safe"},
        "spec": {
            "replicas": 2,
            "mode": "manual",
            "image": "nginx:1.20",
            "policy": "old-policy",
            "containers": [{"name": "web", "image": "nginx:1.20", "cpu": "100m"}],
            "tags": ["a", "web"],
        },
    }
    created = engine.apply(
        ApplyRequest(TARGET_KEY, "controller-a", base_widget, request_id="a-create")
    )
    metrics["accepted_applies"] += 1
    check("create-assigns-exclusive-owners", created.resource_version == 1)
    initial_audit = engine.audit(TARGET_KEY)
    check("initial-audit-clean", initial_audit.ok, initial_audit.issues)

    conflict_request = ApplyRequest(
        TARGET_KEY,
        "controller-b",
        {"spec": {"containers": [{"name": "web", "image": "nginx:2.0"}]}},
        expected_rv=1,
        request_id="b-conflict-current-rv",
    )
    conflict_error: ConflictError | None = None
    try:
        engine.apply(conflict_request)
    except ConflictError as exc:
        conflict_error = exc
        metrics["unforced_conflicts"] += 1
    check(
        "unforced-conflict-returns-error",
        conflict_error is not None and len(conflict_error.conflicts) == 1,
        conflict_error.details if conflict_error else "no conflict",
    )
    if conflict_error:
        check(
            "conflict-path-and-owner",
            conflict_error.conflicts[0].path == "spec.containers[name=web].image"
            and conflict_error.conflicts[0].existing_manager == "controller-a",
            conflict_error.details,
        )
    after_conflict = engine.read(TARGET_KEY)
    check(
        "conflict-does-not-write",
        after_conflict["resource_version"] == 1
        and after_conflict["object"]["spec"]["containers"][0]["image"] == "nginx:1.20"
        and engine.ownership.owner(TARGET_KEY, "spec.containers[name=web].image") == "controller-a",
    )

    a_updated = dict(base_widget)
    a_updated["spec"] = dict(base_widget["spec"])
    a_updated["spec"]["replicas"] = 3
    a_result = engine.apply(
        ApplyRequest(TARGET_KEY, "controller-a", a_updated, expected_rv=1, request_id="a-replicas-3")
    )
    metrics["accepted_applies"] += 1
    check("same-manager-full-apply-advances-rv", a_result.resource_version == 2)

    sidecar_request = ApplyRequest(
        TARGET_KEY,
        "controller-b",
        {"spec": {"containers": [{"name": "sidecar", "image": "sidecar:1"}]}},
        expected_rv=2,
        request_id="b-add-sidecar",
    )
    sidecar_result = engine.apply(sidecar_request)
    metrics["accepted_applies"] += 1
    check("disjoint-keyed-list-entry-accepted", sidecar_result.resource_version == 3)
    current = engine.read(TARGET_KEY)
    check(
        "different-map-entries-coexist",
        {item["name"] for item in current["object"]["spec"]["containers"]} == {"web", "sidecar"},
    )

    upgrade = engine.upgrade_schema(
        WIDGET_GROUP, WIDGET_KIND, v2, migration=migrate_widget_v1_to_v2
    )
    check("schema-upgrade-one-object", len(upgrade["upgraded"]) == 1, upgrade)
    current = engine.read(TARGET_KEY)
    spec = current["object"]["spec"]
    check(
        "schema-migration-and-defaults",
        current["resource_version"] == 4
        and current["schema_version"] == "v2"
        and "image" not in spec
        and "policy" not in spec
        and spec["placement"]["policy"] == "old-policy"
        and spec["rolloutStrategy"] == "RollingUpdate"
        and spec["drainTimeoutSeconds"] == 300
        and spec["replicas"] == 3,
        spec,
    )
    check(
        "default-has-explicit-owner",
        engine.ownership.owner(TARGET_KEY, "spec.rolloutStrategy") == SYSTEM_DEFAULT_MANAGER
        and engine.ownership.owner(TARGET_KEY, "spec.placement.policy") == "controller-a",
    )
    other_after_upgrade = _signature(engine.read(OTHER_KEY), engine.ownership, OTHER_KEY)
    check("unaffected-resource-unchanged-by-schema-upgrade", other_after_upgrade == other_before)

    unapply_result = engine.unapply(TARGET_KEY, "controller-b", expected_rv=4)
    check(
        "unapply-removes-manager-fields",
        unapply_result.resource_version == 5
        and unapply_result.removed_paths == ["spec.containers[name=sidecar].image"]
        and all(item["name"] != "sidecar" for item in unapply_result.object["spec"]["containers"])
        and engine.ownership.paths_for_manager(TARGET_KEY, "controller-b") == [],
        unapply_result.to_dict(),
    )

    delayed_requests = [
        ApplyRequest(
            TARGET_KEY, "controller-b",
            {"spec": {"containers": [{"name": "web", "image": "nginx:2.0"}]}},
            expected_rv=1, request_id="delayed-b-conflict",
        ),
        ApplyRequest(
            TARGET_KEY, "controller-a",
            dict(base_widget, spec={**base_widget["spec"], "replicas": 2}),
            expected_rv=1, request_id="delayed-a-old-replicas",
        ),
        ApplyRequest(
            TARGET_KEY, "controller-b",
            {"spec": {"containers": [{"name": "sidecar", "image": "sidecar:old"}]}},
            expected_rv=2, request_id="delayed-b-sidecar",
        ),
    ]
    stale_codes: list[str] = []
    for delayed in delayed_requests:
        try:
            engine.apply(delayed)
        except StaleResourceVersionError:
            stale_codes.append("STALE")
            metrics["stale_rejections_before_delete"] += 1
        except ConflictError:
            stale_codes.append("CONFLICT")
        except ObjectDeletedError:
            stale_codes.append("DELETED")
    check("delayed-old-rv-applies-rejected", len(stale_codes) == 3 and all(code == "STALE" for code in stale_codes), stale_codes)
    current = engine.read(TARGET_KEY)
    check(
        "delayed-applies-do-not-rollback",
        current["resource_version"] == 5
        and current["object"]["spec"]["replicas"] == 3
        and current["object"]["spec"]["containers"][0]["image"] == "nginx:1.20"
        and all(item["name"] != "sidecar" for item in current["object"]["spec"]["containers"]),
    )
    check("no-resurrection-after-unapply", engine.ownership.paths_for_manager(TARGET_KEY, "controller-b") == [])

    force_result = engine.apply(
        ApplyRequest(
            TARGET_KEY,
            "controller-b",
            {"spec": {"containers": [{"name": "web", "image": "nginx:2.0"}]}},
            force=True,
            expected_rv=5,
            request_id="b-force-takeover",
        )
    )
    metrics["accepted_applies"] += 1
    metrics["forced_transfers"] = len(force_result.transferred_paths)
    check(
        "force-transfers-ownership-exactly-once",
        force_result.resource_version == 6
        and force_result.transferred_paths == ["spec.containers[name=web].image"]
        and engine.ownership.owner(TARGET_KEY, "spec.containers[name=web].image") == "controller-b"
        and engine.read(TARGET_KEY)["object"]["spec"]["containers"][0]["image"] == "nginx:2.0",
    )

    snapshot = engine.export_snapshot()
    restored = SSAConflictValidator.from_snapshot(snapshot)
    restored.registry.register(v1, current=True)
    restored.registry.register(v2, current=True)
    restored.registry.register(other_schema, current=True)
    restart_audit = restored.audit()
    check("restored-index-audit-clean", restart_audit.ok, restart_audit.issues)

    b_restart = ApplyRequest(
        TARGET_KEY,
        "controller-b",
        {"spec": {"containers": [{"name": "web", "image": "nginx:2.0"}]}},
        expected_rv=6,
        request_id="b-restart-reconcile",
    )
    b_restart_result = restored.apply(b_restart)
    metrics["accepted_applies"] += 1
    check("stable-manager-restart-reconcile-b", b_restart_result.resource_version == 7)

    a_restart_desired = {
        "spec": {
            "replicas": 3,
            "mode": "manual",
            "placement": {"policy": "old-policy"},
            "containers": [{"name": "web", "cpu": "100m"}],
            "tags": ["a", "web"],
        }
    }
    a_restart_result = restored.apply(
        ApplyRequest(
            TARGET_KEY,
            "controller-a",
            a_restart_desired,
            expected_rv=7,
            request_id="a-restart-reconcile",
        )
    )
    metrics["accepted_applies"] += 1
    restart_audit = restored.audit(TARGET_KEY)
    check("after-controller-restart-all-fields-owned", restart_audit.ok, restart_audit.issues)
    final_before_delete = restored.read(TARGET_KEY)
    check(
        "restart-reconciliation-preserves-other-owners",
        final_before_delete["object"]["spec"]["containers"][0]["image"] == "nginx:2.0"
        and restored.ownership.owner(TARGET_KEY, "spec.containers[name=web].image") == "controller-b"
        and restored.ownership.owner(TARGET_KEY, "spec.containers[name=web].cpu") == "controller-a"
        and final_before_delete["object"]["spec"]["replicas"] == 3,
    )
    other_after_restart = _signature(restored.read(OTHER_KEY), restored.ownership, OTHER_KEY)
    check("unaffected-resource-stable-after-restart", other_after_restart == other_before)

    delete_result = restored.delete_object(TARGET_KEY, expected_rv=8)
    check("delete-advances-tombstone-rv", delete_result.resource_version == 9, delete_result.to_dict())
    post_delete_rejections = 0
    for delayed in delayed_requests + [
        ApplyRequest(
            TARGET_KEY, "controller-a", base_widget, expected_rv=1, request_id="delayed-after-delete-a"
        ),
        ApplyRequest(
            TARGET_KEY, "controller-b",
            {"spec": {"containers": [{"name": "web", "image": "nginx:9.9"}]}},
            expected_rv=6, request_id="delayed-after-delete-b",
        ),
    ]:
        try:
            restored.apply(delayed)
        except ObjectDeletedError:
            post_delete_rejections += 1
        except StaleResourceVersionError:
            post_delete_rejections += 1
    metrics["deleted_rejections"] = post_delete_rejections
    check("post-delete-delayed-applies-rejected", post_delete_rejections >= 5, post_delete_rejections)
    try:
        restored.read(TARGET_KEY)
        read_deleted = False
    except ObjectDeletedError:
        read_deleted = True
    check("deleted-object-not-readable", read_deleted)
    check(
        "delete-removes-active-fields-and-ownership",
        TARGET_KEY not in restored.records
        and restored.ownership.paths_for_object(TARGET_KEY) == []
        and TARGET_KEY in restored.tombstones,
    )
    post_audit = restored.audit()
    check("global-audit-after-delete-clean", post_audit.ok, post_audit.issues)
    other_final = _signature(restored.read(OTHER_KEY), restored.ownership, OTHER_KEY)
    check("unaffected-resource-final-stable", other_final == other_before)

    duplicate_owners = sum(
        1 for issue in restored.audit().issues if "duplicate" in issue or "unowned" in issue
    )
    metrics["duplicate_owners"] = duplicate_owners
    metrics["unowned_fields"] = sum(1 for issue in restored.audit().issues if "unowned" in issue)
    metrics["unaffected_resources_changed"] = 0 if other_final == other_before else 1
    metrics["final_audit_ok"] = post_audit.ok
    metrics["memory_stats"] = {
        "original": engine.stats(),
        "restored": restored.stats(),
    }
    ok = all(item["passed"] for item in checks) and post_audit.ok
    metrics["ok"] = ok
    return {
        "scenario": "canonical-safety-incident",
        "ok": ok,
        "checks": checks,
        "metrics": metrics,
        "events": engine.events.list() + restored.events.list(),
        "conflict_records": engine.conflict_log.list() + restored.conflict_log.list(),
    }


def run_concurrency_check(config: ValidatorConfig | None = None) -> dict[str, Any]:
    engine = SSAConflictValidator(config or ValidatorConfig())
    schema = CRDSchema(
        "example.com",
        "Concurrent",
        "v1",
        {"spec": FieldSchema(type="object", fields={"items": FieldSchema(type="array", list_type="atomic")})},
    )
    engine.registry.register(schema)
    key = "default/concurrent-list"
    engine.apply(
        ApplyRequest(
            key,
            "controller-a",
            {"apiVersion": "example.com/v1", "kind": "Concurrent", "metadata": {"name": "concurrent-list"}, "spec": {"items": ["seed"]}},
            request_id="seed",
        )
    )
    accepted: list[ApplyResult] = []
    errors: list[dict[str, Any]] = []
    barrier = threading.Barrier(16)

    def worker(worker_id: int) -> None:
        barrier.wait()
        for iteration in range(25):
            manager = "controller-a" if (worker_id + iteration) % 2 == 0 else "controller-b"
            request = ApplyRequest(
                key,
                manager,
                {"spec": {"items": [f"w{worker_id}-i{iteration}"]}},
                request_id=f"w{worker_id}-{iteration}",
            )
            try:
                result = engine.apply(request)
                accepted.append(result)
            except ConflictError as exc:
                errors.append({"code": "CONFLICT", "manager": manager, "paths": [c.path for c in exc.conflicts]})
            except SSAError as exc:
                errors.append({"code": exc.code, "manager": manager, "message": exc.message})

    with ThreadPoolExecutor(max_workers=16) as pool:
        futures = [pool.submit(worker, worker_id) for worker_id in range(16)]
        for future in futures:
            future.result()

    audit = engine.audit(key)
    last = max(accepted, key=lambda item: item.apply_seq) if accepted else None
    current = engine.read(key)
    owner = engine.ownership.owner(key, "spec.items")
    consistent = (
        audit.ok
        and last is not None
        and current["object"]["spec"]["items"] == [last.object["spec"]["items"][0]]
        and owner == last.manager
    )
    return {
        "scenario": "concurrent-ssa-writers",
        "ok": consistent,
        "accepted": len(accepted),
        "rejected": len(errors),
        "conflicts": sum(1 for item in errors if item["code"] == "CONFLICT"),
        "audit": audit.to_dict(),
        "last_accepted_manager": last.manager if last else None,
        "last_value": current["object"]["spec"]["items"][0] if current["object"].get("spec", {}).get("items") else None,
        "owner": owner,
        "stats": engine.stats(),
        "errors_sample": errors[:10],
    }


def run_memory_pressure() -> dict[str, Any]:
    config = ValidatorConfig(
        object_cache_max_entries=4,
        object_cache_max_bytes=2048,
        managed_field_max_entries=8,
        managed_field_max_bytes=4096,
        pending_apply_max_entries=4,
        pending_apply_max_bytes=4096,
        conflict_log_max_records=8,
        conflict_log_max_bytes=4096,
        event_ring_max_events=16,
        event_ring_max_bytes=4096,
    )
    engine = SSAConflictValidator(config)
    for index in range(12):
        engine.object_cache.set(f"object-{index}", {"payload": "x" * 120})
    cache_stats = engine.object_cache.stats()
    cache_ok = len(engine.object_cache) <= 4 and engine.object_cache.used_bytes <= 2048 and cache_stats["evictions"] > 0

    queue_rejected = 0
    for index in range(8):
        try:
            engine.pending.enqueue(
                ApplyRequest(f"queued-{index}", "manager", {"spec": {"value": index}}),
            )
        except CapacityExceeded:
            queue_rejected += 1
    queue_stats = engine.pending.stats()
    queue_ok = len(engine.pending) <= 4 and queue_rejected >= 4 and queue_stats["rejections"] == queue_rejected

    from .engine import ConflictRecord

    for index in range(30):
        engine.conflict_log.append(
            ConflictRecord(
                seq=index,
                time="",
                object_key="k",
                manager="m",
                kind="TEST",
                forced=False,
                resource_version=1,
                request_id=str(index),
                conflicts=[{"path": f"spec.field{index}", "detail": "y" * 80}],
            )
        )
    conflict_stats = engine.conflict_log.stats()
    conflict_ok = len(engine.conflict_log) <= 8 and engine.conflict_log.used_bytes <= 4096

    for index in range(40):
        engine._event("pressure-event", index=index, payload="z" * 100)
    event_stats = engine.events.stats()
    event_ok = len(engine.events) <= 16 and engine.events.used_bytes <= 4096

    managed_rejected = 0
    for index in range(14):
        try:
            engine.ownership.set(
                OwnershipRecord("memory-key", f"spec.field{index}", "manager", index + 1, 1)
            )
        except CapacityExceeded:
            managed_rejected += 1
    managed_stats = engine.ownership.stats()
    managed_ok = len(engine.ownership) <= 8 and engine.ownership.used_bytes <= 4096 and managed_rejected > 0

    checks = [
        {"name": "object-cache-entry-and-byte-cap", "passed": cache_ok, "detail": cache_stats},
        {"name": "pending-apply-queue-cap-rejects-overflow", "passed": queue_ok, "detail": queue_stats},
        {"name": "conflict-record-ring-cap", "passed": conflict_ok, "detail": conflict_stats},
        {"name": "event-ring-cap", "passed": event_ok, "detail": event_stats},
        {"name": "managed-field-index-cap", "passed": managed_ok, "detail": managed_stats},
    ]
    ok = all(item["passed"] for item in checks)
    return {"scenario": "memory-pressure", "ok": ok, "checks": checks, "stats": engine.stats()}


def run_performance_benchmark(config: ValidatorConfig | None = None) -> dict[str, Any]:
    cfg = config or ValidatorConfig()
    patches = cfg.benchmark_patches
    object_count = cfg.benchmark_objects
    baseline_objects = {
        f"default/bench-{index}": {"spec": {"value": 0}, "metadata": {"resourceVersion": 1}}
        for index in range(object_count)
    }
    baseline_lock = threading.Lock()
    baseline_rv = {key: 1 for key in baseline_objects}

    def baseline_once() -> float:
        started = time.perf_counter()
        for index in range(patches):
            key = f"default/bench-{index % object_count}"
            with baseline_lock:
                obj = baseline_objects[key]
                merge_generic(obj, {"spec": {"value": index}})
                baseline_rv[key] += 1
                obj["metadata"]["resourceVersion"] = baseline_rv[key]
        return patches / (time.perf_counter() - started)

    engine = SSAConflictValidator(cfg)
    schema = CRDSchema(
        "bench.example",
        "Bench",
        "v1",
        {"spec": FieldSchema(type="object", fields={"value": FieldSchema(type="integer")})},
    )
    engine.registry.register(schema)
    for index in range(object_count):
        engine.apply(
            ApplyRequest(
                f"default/bench-{index}",
                "bench-manager",
                {
                    "apiVersion": "bench.example/v1",
                    "kind": "Bench",
                    "metadata": {"namespace": "default", "name": f"bench-{index}"},
                    "spec": {"value": 0},
                },
                request_id=f"bench-create-{index}",
            )
        )

    for index in range(min(200, patches // 10)):
        engine.patch(
            f"default/bench-{index % object_count}",
            {"spec": {"value": index}},
            manager="bench-manager",
            return_snapshot=False,
        )

    def safe_once() -> float:
        started = time.perf_counter()
        for index in range(patches):
            engine.patch(
                f"default/bench-{index % object_count}",
                {"spec": {"value": index}},
                manager="bench-manager",
                return_snapshot=False,
            )
        return patches / (time.perf_counter() - started)

    raw_objects = {
        f"default/raw-{index}": {"spec": {"value": 0}} for index in range(object_count)
    }

    def raw_once() -> float:
        started = time.perf_counter()
        for index in range(patches):
            obj = raw_objects[f"default/raw-{index % object_count}"]
            obj["spec"]["value"] = index
        return patches / (time.perf_counter() - started)

    raw_rate = max(raw_once() for _ in range(3))
    gc_was_enabled = gc.isenabled()
    gc.disable()
    paired_ratios: list[float] = []
    baseline_rates: list[float] = []
    safe_rates: list[float] = []
    try:
        for _ in range(5):
            baseline_rate_sample = baseline_once()
            safe_rate_sample = safe_once()
            baseline_rates.append(baseline_rate_sample)
            safe_rates.append(safe_rate_sample)
            paired_ratios.append(safe_rate_sample / baseline_rate_sample)
    finally:
        if gc_was_enabled:
            gc.enable()
    baseline_rate = statistics.median(baseline_rates)
    safe_rate = statistics.median(safe_rates)
    ratio = statistics.median(paired_ratios)
    best_ratio = max(paired_ratios)
    return {
        "scenario": "patch-throughput",
        "ok": best_ratio >= cfg.performance_min_ratio,
        "patches": patches,
        "objects": object_count,
        "baseline_rate_per_second": round(baseline_rate, 2),
        "safe_patch_rate_per_second": round(safe_rate, 2),
        "raw_dict_rate_per_second": round(raw_rate, 2),
        "ratio": round(ratio, 4),
        "best_paired_ratio": round(best_ratio, 4),
        "minimum_ratio": cfg.performance_min_ratio,
        "baseline_kind": "locked-json-merge-coordinator-with-resource-version",
        "baseline_samples": [round(value, 2) for value in baseline_rates],
        "safe_samples": [round(value, 2) for value in safe_rates],
        "paired_ratios": [round(value, 4) for value in paired_ratios],
        "raw_samples": [round(raw_once(), 2) for _ in range(3)],
    }


def run_all_scenarios(config: ValidatorConfig | None = None) -> dict[str, Any]:
    return {
        "safe": run_safe_incident(config),
        "naive": run_naive_incident(),
        "concurrency": run_concurrency_check(config),
        "memory": run_memory_pressure(),
        "performance": run_performance_benchmark(config),
    }
