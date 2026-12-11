"""Canonical field paths for maps, keyed lists, sets and atomic lists."""

from __future__ import annotations

from typing import Any, Iterable

PathSegment = tuple[str, Any]
Path = tuple[PathSegment, ...]


def _escape(text: Any) -> str:
    return str(text).replace("\\", "\\\\").replace("]", "\\]").replace(",", "\\,")


def format_path(segments: Iterable[PathSegment]) -> str:
    """Render a path such as ``spec.containers[name=web].image``."""

    rendered: list[str] = []
    for kind, payload in segments:
        if kind == "field":
            name = str(payload)
            rendered.append(f".{name}" if rendered else name)
        elif kind == "entry":
            pairs = tuple(payload)
            inner = ",".join(f"{key}={_escape(value)}" for key, value in pairs)
            rendered.append(f"[{inner}]")
        elif kind == "set":
            rendered.append(f"[={_escape(payload)}]")
        elif kind == "index":
            rendered.append(f"[{int(payload)}]")
        else:  # pragma: no cover - defensive
            raise ValueError(f"unknown path segment kind: {kind}")
    return "".join(rendered)


def parse_path(text: str) -> Path:
    """Parse the subset of canonical paths emitted by :func:`format_path`."""

    segments: list[PathSegment] = []
    index = 0
    while index < len(text):
        char = text[index]
        if char == ".":
            index += 1
            start = index
            while index < len(text) and text[index] not in ".[":
                index += 1
            segments.append(("field", text[start:index]))
            continue
        if char == "[":
            end = text.find("]", index + 1)
            if end < 0:
                raise ValueError(f"unterminated path bracket: {text}")
            content = text[index + 1 : end]
            index = end + 1
            if content.startswith("="):
                segments.append(("set", content[1:].replace("\\]", "]").replace("\\,", ",")))
            elif "=" in content:
                pairs: list[tuple[str, str]] = []
                for raw_pair in content.split(","):
                    key, value = raw_pair.split("=", 1)
                    value = value.replace("\\]", "]").replace("\\,", ",")
                    pairs.append((key, value))
                segments.append(("entry", tuple(pairs)))
            elif content.isdigit():
                segments.append(("index", int(content)))
            else:
                segments.append(("field", content))
            continue
        start = index
        while index < len(text) and text[index] not in ".[":
            index += 1
        segments.append(("field", text[start:index]))
    return tuple(segments)


def get_path(root: Any, segments: Path) -> Any:
    current = root
    for kind, payload in segments:
        if kind == "field":
            if not isinstance(current, dict) or payload not in current:
                raise KeyError(format_path(segments))
            current = current[payload]
        elif kind == "index":
            current = current[payload]
        elif kind == "entry":
            matches = [
                item
                for item in current
                if isinstance(item, dict) and all(item.get(key) == value for key, value in payload)
            ]
            if not matches:
                raise KeyError(format_path(segments))
            current = matches[0]
        elif kind == "set":
            if payload not in current:
                raise KeyError(format_path(segments))
            current = payload
    return current


def set_path(root: dict[str, Any], segments: Path, value: Any) -> None:
    current: Any = root
    for position, (kind, payload) in enumerate(segments):
        last = position == len(segments) - 1
        if kind == "field":
            if last:
                current[payload] = value
                return
            next_kind = segments[position + 1][0]
            if payload not in current or current[payload] is None:
                current[payload] = [] if next_kind in {"entry", "set", "index"} else {}
            current = current[payload]
        elif kind == "index":
            if last:
                current[payload] = value
                return
            current = current[payload]
        elif kind == "entry":
            if not isinstance(current, list):
                raise TypeError("entry path requires a list")
            matches = [
                item
                for item in current
                if isinstance(item, dict) and all(item.get(key) == value for key, value in payload)
            ]
            if matches:
                current = matches[0]
            else:
                item = {key: value for key, value in payload}
                current.append(item)
                current = item
        elif kind == "set":
            if last:
                if payload not in current:
                    current.append(value if value is not None else payload)
                return
            current = payload


def delete_path(root: Any, segments: Path) -> bool:
    if not segments:
        return False
    parent_segments = segments[:-1]
    final_kind, final_payload = segments[-1]
    parent = root if not parent_segments else get_path(root, parent_segments)
    if final_kind == "field":
        if isinstance(parent, dict) and final_payload in parent:
            del parent[final_payload]
            return True
    elif final_kind == "index" and isinstance(parent, list):
        if 0 <= final_payload < len(parent):
            parent.pop(final_payload)
            return True
    elif final_kind == "entry" and isinstance(parent, list):
        for index, item in enumerate(parent):
            if isinstance(item, dict) and all(item.get(key) == value for key, value in final_payload):
                parent.pop(index)
                return True
    elif final_kind == "set" and isinstance(parent, list):
        for index, item in enumerate(parent):
            if item == final_payload:
                parent.pop(index)
                return True
    return False


def prune_empty_containers(value: Any) -> Any:
    if isinstance(value, dict):
        for key in list(value.keys()):
            value[key] = prune_empty_containers(value[key])
        if not value:
            return None
        return value
    if isinstance(value, list):
        cleaned = [prune_empty_containers(item) for item in value]
        value[:] = [item for item in cleaned if item is not None]
        return value if value else None
    return value
