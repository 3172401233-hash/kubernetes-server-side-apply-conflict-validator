"""Minimal CRD schema model, defaulting, pruning and SSA field extraction."""

from __future__ import annotations

import copy
from dataclasses import dataclass, field
from typing import Any, Callable

from .errors import SchemaError
from .paths import Path, format_path

UNSET = object()


@dataclass
class FieldSchema:
    type: str = "any"
    default: Any = UNSET
    list_type: str | None = None  # atomic, map or set
    map_keys: tuple[str, ...] = ()
    map_type: str | None = None  # atomic means an object is one owned field
    fields: dict[str, "FieldSchema"] = field(default_factory=dict)
    items: "FieldSchema | None" = None
    enum: tuple[Any, ...] | None = None
    preserve_unknown: bool = False

    def has_default(self) -> bool:
        return self.default is not UNSET


@dataclass
class CRDSchema:
    group: str
    kind: str
    version: str
    fields: dict[str, FieldSchema] = field(default_factory=dict)
    description: str = ""

    @property
    def key(self) -> tuple[str, str, str]:
        return self.group, self.kind, self.version

    def spec_schema(self) -> FieldSchema:
        spec = self.fields.get("spec")
        if spec is None:
            raise SchemaError(f"schema {self.key} has no spec field")
        return spec

    def to_dict(self) -> dict[str, Any]:
        return {
            "group": self.group,
            "kind": self.kind,
            "version": self.version,
            "description": self.description,
            "fields": {name: _field_to_dict(field) for name, field in self.fields.items()},
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "CRDSchema":
        return cls(
            group=data["group"],
            kind=data["kind"],
            version=data["version"],
            description=data.get("description", ""),
            fields={
                name: _field_from_dict(field_data)
                for name, field_data in data.get("fields", {}).items()
            },
        )

    def validate(self, obj: dict[str, Any]) -> list[str]:
        errors: list[str] = []
        spec = obj.get("spec")
        if spec is not None:
            _validate_value(spec, self.spec_schema(), (("field", "spec"),), errors)
        return errors

    def apply_defaults(self, obj: dict[str, Any]) -> list[str]:
        if not isinstance(obj, dict) or "spec" not in obj:
            return []
        defaulted: list[str] = []
        _apply_defaults(obj["spec"], self.spec_schema(), (("field", "spec"),), defaulted)
        return defaulted

    def ownable_paths(self, obj: dict[str, Any]) -> list[str]:
        paths: list[str] = []
        spec = obj.get("spec")
        if spec is not None:
            _extract_paths(spec, self.spec_schema(), (("field", "spec"),), paths)
        return paths

    def merge(self, current: Any, incoming: Any) -> Any:
        root = FieldSchema(type="object", fields=self.fields)
        return merge_schema_values(current, incoming, root, ())


class SchemaRegistry:
    """Small versioned CRD schema registry with explicit current versions."""

    def __init__(self) -> None:
        self._schemas: dict[tuple[str, str, str], CRDSchema] = {}
        self._current: dict[tuple[str, str], str] = {}

    def register(self, schema: CRDSchema, *, current: bool = True) -> CRDSchema:
        self._schemas[schema.key] = schema
        if current:
            self._current[(schema.group, schema.kind)] = schema.version
        return schema

    def get(self, group: str, kind: str, version: str | None = None) -> CRDSchema:
        if version is None:
            version = self._current.get((group, kind))
            if version is None:
                raise SchemaError(f"no current schema for {group}/{kind}")
        try:
            return self._schemas[(group, kind, version)]
        except KeyError as exc:
            raise SchemaError(f"unknown schema {group}/{kind}/{version}") from exc

    def versions(self, group: str, kind: str) -> list[str]:
        return [version for g, k, version in self._schemas if g == group and k == kind]

    def mark_current(self, group: str, kind: str, version: str) -> None:
        if (group, kind, version) not in self._schemas:
            raise SchemaError(f"cannot mark unknown schema current: {group}/{kind}/{version}")
        self._current[(group, kind)] = version

    def current_entries(self) -> list[dict[str, str]]:
        return [
            {"group": group, "kind": kind, "version": version}
            for (group, kind), version in self._current.items()
        ]

    def load_dict(self, data: dict[str, Any]) -> None:
        for raw_schema in data.get("schemas", []):
            self.register(CRDSchema.from_dict(raw_schema), current=False)
        for entry in data.get("schema_current", []):
            self.mark_current(entry["group"], entry["kind"], entry["version"])


def _field_to_dict(schema: FieldSchema) -> dict[str, Any]:
    return {
        "type": schema.type,
        "has_default": schema.has_default(),
        "default": copy.deepcopy(schema.default) if schema.has_default() else None,
        "list_type": schema.list_type,
        "map_keys": list(schema.map_keys),
        "map_type": schema.map_type,
        "fields": {name: _field_to_dict(child) for name, child in schema.fields.items()},
        "items": _field_to_dict(schema.items) if schema.items is not None else None,
        "enum": list(schema.enum) if schema.enum is not None else None,
        "preserve_unknown": schema.preserve_unknown,
    }


def _field_from_dict(data: dict[str, Any]) -> FieldSchema:
    return FieldSchema(
        type=data.get("type", "any"),
        default=copy.deepcopy(data["default"]) if data.get("has_default") else UNSET,
        list_type=data.get("list_type"),
        map_keys=tuple(data.get("map_keys", ())),
        map_type=data.get("map_type"),
        fields={
            name: _field_from_dict(child) for name, child in data.get("fields", {}).items()
        },
        items=_field_from_dict(data["items"]) if data.get("items") else None,
        enum=tuple(data["enum"]) if data.get("enum") is not None else None,
        preserve_unknown=data.get("preserve_unknown", False),
    )


def _type_ok(value: Any, expected: str) -> bool:
    if expected == "any":
        return True
    if expected == "string":
        return isinstance(value, str)
    if expected == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if expected == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if expected == "boolean":
        return isinstance(value, bool)
    if expected == "object":
        return isinstance(value, dict)
    if expected == "array":
        return isinstance(value, list)
    if expected == "null":
        return value is None
    return True


def _validate_value(value: Any, schema: FieldSchema, segments: Path, errors: list[str]) -> None:
    path = format_path(segments)
    if not _type_ok(value, schema.type):
        errors.append(f"{path}: expected {schema.type}, got {type(value).__name__}")
        return
    if schema.enum is not None and value not in schema.enum:
        errors.append(f"{path}: value {value!r} not in {list(schema.enum)!r}")
    if schema.type == "object" and isinstance(value, dict):
        if schema.map_type == "atomic":
            return
        for key, child in schema.fields.items():
            if key in value:
                _validate_value(value[key], child, segments + (("field", key),), errors)
    elif schema.type == "array" and isinstance(value, list):
        if schema.list_type == "map" and schema.items is not None:
            for index, item in enumerate(value):
                pairs = tuple((key, str(item.get(key))) for key in schema.map_keys if isinstance(item, dict))
                _validate_value(item, schema.items, segments + (("entry", pairs),), errors)
        elif schema.list_type == "set" and schema.items is not None:
            for item in value:
                _validate_value(item, schema.items, segments + (("set", item),), errors)


def _apply_defaults(
    value: Any, schema: FieldSchema, segments: Path, defaulted: list[str]
) -> None:
    if schema.type == "object" and isinstance(value, dict):
        if schema.map_type == "atomic":
            if schema.has_default() and value == {}:
                pass
            return
        for key, child in schema.fields.items():
            if key not in value:
                if child.has_default():
                    value[key] = copy.deepcopy(child.default)
                    defaulted.append(format_path(segments + (("field", key),)))
            else:
                _apply_defaults(value[key], child, segments + (("field", key),), defaulted)
    elif schema.type == "array" and isinstance(value, list):
        if schema.list_type == "map" and schema.items is not None:
            for item in value:
                if isinstance(item, dict):
                    pairs = tuple((key, str(item.get(key))) for key in schema.map_keys if key in item)
                    _apply_defaults(item, schema.items, segments + (("entry", pairs),), defaulted)
        elif schema.list_type in (None, "atomic"):
            return


def _extract_paths(
    value: Any,
    schema: FieldSchema,
    segments: Path,
    out: list[str],
    *,
    identity_keys: tuple[str, ...] = (),
) -> None:
    if schema.type == "object":
        if schema.map_type == "atomic" and segments:
            out.append(format_path(segments))
            return
        if not isinstance(value, dict):
            if segments:
                out.append(format_path(segments))
            return
        for key, item_value in value.items():
            if key in identity_keys:
                continue
            child = schema.fields.get(key)
            next_segments = segments + (("field", key),)
            if child is None:
                _extract_generic(item_value, next_segments, out)
            else:
                _extract_paths(item_value, child, next_segments, out)
        return

    if schema.type == "array":
        if not isinstance(value, list):
            out.append(format_path(segments))
            return
        if schema.list_type in (None, "atomic"):
            out.append(format_path(segments))
            return
        if schema.list_type == "map":
            for item in value:
                if not isinstance(item, dict):
                    out.append(format_path(segments + (("index", value.index(item)),)))
                    continue
                pairs = tuple((key, str(item[key])) for key in schema.map_keys if key in item)
                entry_segments = segments + (("entry", pairs),)
                if schema.items is None:
                    out.append(format_path(entry_segments))
                else:
                    _extract_paths(
                        item,
                        schema.items,
                        entry_segments,
                        out,
                        identity_keys=schema.map_keys,
                    )
            return
        if schema.list_type == "set":
            for item in value:
                element = item if isinstance(item, (str, int, float, bool)) or item is None else str(item)
                out.append(format_path(segments + (("set", element),)))
            return

    if segments:
        out.append(format_path(segments))


def _extract_generic(value: Any, segments: Path, out: list[str]) -> None:
    if isinstance(value, dict):
        for key, child in value.items():
            _extract_generic(child, segments + (("field", key),), out)
    elif isinstance(value, list):
        out.append(format_path(segments))
    elif segments:
        out.append(format_path(segments))


def merge_schema_values(current: Any, incoming: Any, schema: FieldSchema | None, segments: Path) -> Any:
    """Merge an apply payload using schema list granularity."""

    if incoming is None:
        return current
    if schema is None:
        return merge_generic(current, incoming)

    if schema.type == "object":
        if schema.map_type == "atomic" or not isinstance(incoming, dict):
            return copy.deepcopy(incoming)
        if not isinstance(current, dict):
            current = {}
        for key, value in incoming.items():
            child = schema.fields.get(key)
            current[key] = merge_schema_values(
                current.get(key), value, child, segments + (("field", key),)
            )
        return current

    if schema.type == "array":
        if not isinstance(incoming, list):
            return copy.deepcopy(incoming)
        if schema.list_type in (None, "atomic") or schema.items is None:
            return copy.deepcopy(incoming)
        if schema.list_type == "set":
            merged: list[Any] = list(current) if isinstance(current, list) else []
            for item in incoming:
                if item not in merged:
                    merged.append(copy.deepcopy(item))
            return merged
        if schema.list_type == "map":
            if not isinstance(current, list):
                current = []
            for incoming_item in incoming:
                if not isinstance(incoming_item, dict):
                    current.append(copy.deepcopy(incoming_item))
                    continue
                keys = schema.map_keys or ("name",)
                match_index = -1
                for index, existing in enumerate(current):
                    if isinstance(existing, dict) and all(
                        existing.get(key) == incoming_item.get(key) for key in keys
                    ):
                        match_index = index
                        break
                if match_index >= 0:
                    current[match_index] = merge_schema_values(
                        current[match_index],
                        incoming_item,
                        schema.items,
                        segments + (("entry", tuple((k, incoming_item.get(k)) for k in keys)),),
                    )
                else:
                    current.append(copy.deepcopy(incoming_item))
            return current

    return copy.deepcopy(incoming)


def merge_generic(current: Any, incoming: Any) -> Any:
    if isinstance(incoming, dict):
        if not isinstance(current, dict):
            current = {}
        for key, value in incoming.items():
            current[key] = merge_generic(current.get(key), value)
        return current
    if isinstance(incoming, list):
        return copy.deepcopy(incoming)
    return incoming


def remove_empty_map_entries(obj: Any, schema: CRDSchema) -> int:
    """Remove keyed list entries whose only remaining fields are map keys."""

    removed = 0
    spec = obj.get("spec") if isinstance(obj, dict) else None
    if not isinstance(spec, dict):
        return 0
    for field_name, field_schema in schema.spec_schema().fields.items():
        value = spec.get(field_name)
        if field_schema.type == "array" and field_schema.list_type == "map" and isinstance(value, list):
            keys = set(field_schema.map_keys)
            kept: list[Any] = []
            for item in value:
                if isinstance(item, dict) and set(item.keys()) <= keys:
                    removed += 1
                    continue
                kept.append(item)
            spec[field_name] = kept
    return removed


Migration = Callable[[dict[str, Any], CRDSchema, CRDSchema], dict[str, Any]]
