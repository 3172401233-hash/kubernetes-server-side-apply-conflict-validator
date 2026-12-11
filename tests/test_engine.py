import copy
import unittest

from ssa_conflict_validator.config import ValidatorConfig
from ssa_conflict_validator.engine import ApplyRequest, SSAConflictValidator
from ssa_conflict_validator.errors import (
    ConflictError,
    ObjectDeletedError,
    StaleResourceVersionError,
)
from ssa_conflict_validator.ownership import SYSTEM_DEFAULT_MANAGER
from ssa_conflict_validator.scenarios import (
    build_widget_schema_v1,
    build_widget_schema_v2,
    migrate_widget_v1_to_v2,
)


TARGET = "default/widget"


def make_engine() -> SSAConflictValidator:
    engine = SSAConflictValidator(ValidatorConfig())
    engine.registry.register(build_widget_schema_v1(), current=True)
    engine.registry.register(build_widget_schema_v2(), current=False)
    return engine


def base_object() -> dict:
    return {
        "apiVersion": "example.com/v1",
        "kind": "Widget",
        "metadata": {"namespace": "default", "name": "widget", "uid": "uid-widget"},
        "spec": {
            "replicas": 2,
            "mode": "manual",
            "policy": "old-policy",
            "containers": [{"name": "web", "image": "nginx:1", "cpu": "100m"}],
            "tags": ["a"],
        },
    }


class EngineOwnershipTests(unittest.TestCase):
    def test_apply_creates_exclusive_owners_and_fields_v1(self):
        engine = make_engine()
        result = engine.apply(ApplyRequest(TARGET, "controller-a", base_object(), request_id="create"))
        self.assertEqual(result.resource_version, 1)
        audit = engine.audit(TARGET)
        self.assertTrue(audit.ok, audit.issues)
        owner = engine.ownership.owner(TARGET, "spec.containers[name=web].image")
        self.assertEqual(owner, "controller-a")
        managers = {entry["manager"] for entry in result.managed_fields}
        self.assertIn("controller-a", managers)
        fields = result.managed_fields[0]["fieldsV1"]
        self.assertIn("spec", fields)

    def test_unforced_conflict_fails_without_write_or_owner_change(self):
        engine = make_engine()
        engine.apply(ApplyRequest(TARGET, "controller-a", base_object()))
        before = engine.read(TARGET)
        with self.assertRaises(ConflictError) as ctx:
            engine.apply(
                ApplyRequest(
                    TARGET,
                    "controller-b",
                    {"spec": {"containers": [{"name": "web", "image": "nginx:2"}]}},
                    expected_rv=1,
                )
            )
        self.assertEqual(ctx.exception.conflicts[0].path, "spec.containers[name=web].image")
        after = engine.read(TARGET)
        self.assertEqual(after["resource_version"], before["resource_version"])
        self.assertEqual(after["object"]["spec"]["containers"][0]["image"], "nginx:1")
        self.assertEqual(engine.ownership.owner(TARGET, "spec.containers[name=web].image"), "controller-a")
        self.assertEqual(len(engine.conflict_log), 1)

    def test_force_transfers_owner_and_writes_value(self):
        engine = make_engine()
        engine.apply(ApplyRequest(TARGET, "controller-a", base_object()))
        result = engine.apply(
            ApplyRequest(
                TARGET,
                "controller-b",
                {"spec": {"containers": [{"name": "web", "image": "nginx:2"}]}},
                force=True,
                expected_rv=1,
            )
        )
        self.assertEqual(result.resource_version, 2)
        self.assertEqual(result.transferred_paths, ["spec.containers[name=web].image"])
        self.assertEqual(engine.ownership.owner(TARGET, "spec.containers[name=web].image"), "controller-b")
        self.assertEqual(engine.read(TARGET)["object"]["spec"]["containers"][0]["image"], "nginx:2")
        self.assertTrue(engine.audit(TARGET).ok)

    def test_stale_resource_version_cannot_rollback(self):
        engine = make_engine()
        engine.apply(ApplyRequest(TARGET, "controller-a", base_object()))
        updated = copy.deepcopy(base_object())
        updated["spec"]["replicas"] = 3
        engine.apply(ApplyRequest(TARGET, "controller-a", updated, expected_rv=1))
        stale = copy.deepcopy(base_object())
        stale["spec"]["replicas"] = 2
        with self.assertRaises(StaleResourceVersionError):
            engine.apply(ApplyRequest(TARGET, "controller-a", stale, expected_rv=1))
        current = engine.read(TARGET)
        self.assertEqual(current["resource_version"], 2)
        self.assertEqual(current["object"]["spec"]["replicas"], 3)

    def test_unapply_removes_only_manager_fields(self):
        engine = make_engine()
        engine.apply(ApplyRequest(TARGET, "controller-a", base_object()))
        engine.apply(
            ApplyRequest(
                TARGET,
                "controller-b",
                {"spec": {"containers": [{"name": "sidecar", "image": "sidecar:1"}]}},
            )
        )
        result = engine.unapply(TARGET, "controller-b")
        self.assertEqual(result.removed_paths, ["spec.containers[name=sidecar].image"])
        names = [item["name"] for item in result.object["spec"]["containers"]]
        self.assertEqual(names, ["web"])
        self.assertEqual(engine.ownership.paths_for_manager(TARGET, "controller-b"), [])
        self.assertEqual(
            engine.ownership.owner(TARGET, "spec.containers[name=web].image"), "controller-a"
        )
        self.assertTrue(engine.audit(TARGET).ok)

    def test_delete_tombstone_blocks_delayed_reapply(self):
        engine = make_engine()
        engine.apply(ApplyRequest(TARGET, "controller-a", base_object()))
        deletion = engine.delete_object(TARGET)
        self.assertEqual(deletion.resource_version, 2)
        self.assertEqual(engine.ownership.paths_for_object(TARGET), [])
        with self.assertRaises(ObjectDeletedError):
            engine.apply(
                ApplyRequest(TARGET, "controller-a", base_object(), expected_rv=1)
            )
        with self.assertRaises(ObjectDeletedError):
            engine.read(TARGET)
        self.assertIn(TARGET, engine.tombstones)

    def test_schema_upgrade_migrates_ownership_and_defaults(self):
        engine = make_engine()
        engine.apply(ApplyRequest(TARGET, "controller-a", base_object()))
        report = engine.upgrade_schema(
            "example.com", "Widget", build_widget_schema_v2(), migration=migrate_widget_v1_to_v2
        )
        upgraded = report["upgraded"][0]
        self.assertEqual(upgraded["resource_version"], 2)
        snapshot = engine.read(TARGET)
        spec = snapshot["object"]["spec"]
        self.assertEqual(snapshot["schema_version"], "v2")
        self.assertEqual(spec["placement"]["policy"], "old-policy")
        self.assertEqual(spec["rolloutStrategy"], "RollingUpdate")
        self.assertEqual(
            engine.ownership.owner(TARGET, "spec.placement.policy"), "controller-a"
        )
        self.assertEqual(
            engine.ownership.owner(TARGET, "spec.rolloutStrategy"), SYSTEM_DEFAULT_MANAGER
        )
        self.assertTrue(engine.audit(TARGET).ok)

    def test_snapshot_restart_rebuilds_ownership(self):
        engine = make_engine()
        engine.apply(ApplyRequest(TARGET, "controller-a", base_object()))
        snapshot = engine.export_snapshot()
        restored = SSAConflictValidator.from_snapshot(snapshot)
        restored.registry.register(build_widget_schema_v1())
        restored.registry.register(build_widget_schema_v2())
        audit = restored.audit(TARGET)
        self.assertTrue(audit.ok, audit.issues)
        result = restored.apply(
            ApplyRequest(
                TARGET,
                "controller-a",
                base_object(),
                expected_rv=1,
            )
        )
        self.assertEqual(result.resource_version, 2)
        self.assertTrue(restored.audit(TARGET).ok)

    def test_patch_uses_resource_version_cache_validation(self):
        engine = make_engine()
        engine.apply(ApplyRequest(TARGET, "controller-a", base_object()))
        first = engine.read(TARGET)
        self.assertEqual(first["resource_version"], 1)
        engine.patch(TARGET, {"spec": {"replicas": 4}}, return_snapshot=False)
        second = engine.read(TARGET)
        self.assertEqual(second["resource_version"], 2)
        self.assertEqual(second["object"]["spec"]["replicas"], 4)


if __name__ == "__main__":
    unittest.main()
