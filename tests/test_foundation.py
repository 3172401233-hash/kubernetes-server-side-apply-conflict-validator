import json
import unittest

from ssa_conflict_validator.bounded import BoundedLRU, BoundedQueue, RingBuffer, estimate_bytes
from ssa_conflict_validator.paths import format_path, parse_path, get_path, set_path, delete_path
from ssa_conflict_validator.schema import FieldSchema, CRDSchema
from ssa_conflict_validator.errors import CapacityExceeded


class PathTests(unittest.TestCase):
    def test_keyed_list_path_format_and_parse(self):
        segments = (
            ("field", "spec"),
            ("field", "containers"),
            ("entry", (("name", "web"),)),
            ("field", "image"),
        )
        text = format_path(segments)
        self.assertEqual(text, "spec.containers[name=web].image")
        self.assertEqual(parse_path(text), segments)

    def test_set_and_index_paths(self):
        self.assertEqual(format_path((("field", "spec"), ("field", "tags"), ("set", "a"))), "spec.tags[=a]")
        self.assertEqual(format_path((("field", "items"), ("index", 2))), "items[2]")

    def test_get_set_delete(self):
        obj = {"spec": {"containers": [{"name": "web", "image": "old"}]}}
        path = parse_path("spec.containers[name=web].image")
        self.assertEqual(get_path(obj, path), "old")
        set_path(obj, parse_path("spec.containers[name=web].cpu"), "100m")
        self.assertEqual(obj["spec"]["containers"][0]["cpu"], "100m")
        self.assertTrue(delete_path(obj, path))
        self.assertNotIn("image", obj["spec"]["containers"][0])


class SchemaTests(unittest.TestCase):
    def setUp(self):
        self.schema = CRDSchema(
            "example.com",
            "Widget",
            "v1",
            {
                "spec": FieldSchema(
                    type="object",
                    fields={
                        "replicas": FieldSchema(type="integer", default=1),
                        "name": FieldSchema(type="string"),
                        "atomicList": FieldSchema(type="array", list_type="atomic"),
                        "mapList": FieldSchema(
                            type="array",
                            list_type="map",
                            map_keys=("name",),
                            items=FieldSchema(
                                type="object",
                                fields={"name": FieldSchema(type="string"), "image": FieldSchema(type="string")},
                            ),
                        ),
                        "setList": FieldSchema(type="array", list_type="set", items=FieldSchema(type="string")),
                    },
                )
            },
        )

    def test_ownable_paths_by_list_granularity(self):
        obj = {
            "spec": {
                "replicas": 2,
                "name": "demo",
                "atomicList": ["a", "b"],
                "mapList": [{"name": "web", "image": "nginx"}],
                "setList": ["x", "y"],
            }
        }
        paths = set(self.schema.ownable_paths(obj))
        self.assertIn("spec.replicas", paths)
        self.assertIn("spec.atomicList", paths)
        self.assertIn("spec.mapList[name=web].image", paths)
        self.assertNotIn("spec.mapList[name=web].name", paths)
        self.assertIn("spec.setList[=x]", paths)
        self.assertIn("spec.setList[=y]", paths)

    def test_defaults_are_recorded(self):
        obj = {"spec": {"name": "demo"}}
        defaults = self.schema.apply_defaults(obj)
        self.assertEqual(obj["spec"]["replicas"], 1)
        self.assertEqual(defaults, ["spec.replicas"])

    def test_enum_validation(self):
        schema = CRDSchema("g", "K", "v1", {"spec": FieldSchema(type="object", fields={"mode": FieldSchema(type="string", enum=("a", "b"))})})
        self.assertEqual(schema.validate({"spec": {"mode": "a"}}), [])
        errors = schema.validate({"spec": {"mode": "bad"}})
        self.assertTrue(errors)


class BoundedTests(unittest.TestCase):
    def test_lru_evicts_by_entries_and_bytes(self):
        cache = BoundedLRU(max_entries=2, max_bytes=10_000, name="test")
        cache.set("a", {"value": 1})
        cache.set("b", {"value": 2})
        cache.get("a")
        cache.set("c", {"value": 3})
        self.assertNotIn("b", cache)
        self.assertIn("a", cache)
        self.assertIn("c", cache)
        self.assertLessEqual(len(cache), 2)

    def test_byte_limit_evicts_oldest(self):
        cache = BoundedLRU(max_entries=100, max_bytes=300, name="bytes")
        cache.set("a", "x" * 100)
        cache.set("b", "y" * 100)
        self.assertLessEqual(cache.used_bytes, 300)
        self.assertLess(len(cache), 2)

    def test_oversized_entry_rejected(self):
        cache = BoundedLRU(max_entries=2, max_bytes=100, name="oversize")
        with self.assertRaises(CapacityExceeded):
            cache.set("big", "x" * 1000)
        self.assertEqual(len(cache), 0)

    def test_ring_drops_old_records(self):
        ring = RingBuffer(max_records=3, max_bytes=10_000, name="ring")
        for index in range(10):
            ring.append({"index": index})
        self.assertEqual(len(ring), 3)
        self.assertEqual([item["index"] for item in ring.list()], [7, 8, 9])

    def test_queue_rejects_overflow(self):
        queue = BoundedQueue(max_entries=2, max_bytes=10_000, name="queue")
        queue.enqueue({"id": 1})
        queue.enqueue({"id": 2})
        with self.assertRaises(CapacityExceeded):
            queue.enqueue({"id": 3})
        self.assertEqual(queue.popleft(), {"id": 1})

    def test_estimate_bytes_json(self):
        self.assertGreater(estimate_bytes({"a": "b"}), 0)
        json.dumps({"a": 1})


if __name__ == "__main__":
    unittest.main()
