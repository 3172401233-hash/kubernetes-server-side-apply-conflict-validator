"""Bounded LRU maps, FIFO queues and byte-aware ring buffers."""

from __future__ import annotations

import json
from collections import OrderedDict, deque
from typing import Any, Generic, TypeVar

from .errors import CapacityExceeded

T = TypeVar("T")


def estimate_bytes(value: Any) -> int:
    """Conservative in-memory estimate used by regression memory gates."""

    if isinstance(value, str):
        return len(value.encode("utf-8")) + 64
    if isinstance(value, (bytes, bytearray)):
        return len(value) + 64
    if isinstance(value, (int, float, bool)) or value is None:
        return 32
    try:
        encoded = json.dumps(value, ensure_ascii=False, separators=(",", ":"), default=str)
        return len(encoded.encode("utf-8")) + 64
    except (TypeError, ValueError):
        return 256


class BoundedLRU(Generic[T]):
    """LRU map with simultaneous entry-count and estimated-byte ceilings."""

    def __init__(self, max_entries: int, max_bytes: int, *, name: str = "bounded-lru") -> None:
        if max_entries <= 0 or max_bytes <= 0:
            raise ValueError("bounded limits must be positive")
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self.name = name
        self._items: OrderedDict[str, tuple[T, int]] = OrderedDict()
        self.used_bytes = 0
        self.evictions = 0
        self.rejections = 0

    def __len__(self) -> int:
        return len(self._items)

    def __contains__(self, key: object) -> bool:
        return key in self._items

    def stats(self) -> dict[str, int | str]:
        return {
            "name": self.name,
            "entries": len(self._items),
            "max_entries": self.max_entries,
            "used_bytes": self.used_bytes,
            "max_bytes": self.max_bytes,
            "evictions": self.evictions,
            "rejections": self.rejections,
        }

    def get(self, key: str, default: T | None = None) -> T | None:
        if key not in self._items:
            return default
        value, size = self._items.pop(key)
        self._items[key] = (value, size)
        return value

    def peek(self, key: str) -> T | None:
        item = self._items.get(key)
        return item[0] if item else None

    def set(self, key: str, value: T, size: int | None = None) -> None:
        item_size = estimate_bytes(key) + (size if size is not None else estimate_bytes(value))
        if item_size > self.max_bytes:
            self.rejections += 1
            raise CapacityExceeded(
                f"{self.name}: single entry is {item_size} bytes, limit is {self.max_bytes}",
                details={"name": self.name, "entry_bytes": item_size, "max_bytes": self.max_bytes},
            )
        if key in self._items:
            _, old_size = self._items.pop(key)
            self.used_bytes -= old_size
        self._items[key] = (value, item_size)
        self.used_bytes += item_size
        while len(self._items) > self.max_entries or self.used_bytes > self.max_bytes:
            if not self._items:
                break
            _, (_, evicted_size) = self._items.popitem(last=False)
            self.used_bytes -= evicted_size
            self.evictions += 1

    def delete(self, key: str) -> bool:
        item = self._items.pop(key, None)
        if item is None:
            return False
        _, size = item
        self.used_bytes -= size
        return True

    def keys(self) -> list[str]:
        return list(self._items.keys())

    def values(self) -> list[T]:
        return [value for value, _ in self._items.values()]

    def clear(self) -> None:
        self._items.clear()
        self.used_bytes = 0


class RingBuffer(Generic[T]):
    """FIFO ring that drops oldest records when count or byte limit is reached."""

    def __init__(self, max_records: int, max_bytes: int, *, name: str = "ring") -> None:
        if max_records <= 0 or max_bytes <= 0:
            raise ValueError("ring limits must be positive")
        self.max_records = max_records
        self.max_bytes = max_bytes
        self.name = name
        self._records: deque[tuple[T, int]] = deque()
        self.used_bytes = 0
        self.dropped = 0

    def __len__(self) -> int:
        return len(self._records)

    def stats(self) -> dict[str, int | str]:
        return {
            "name": self.name,
            "records": len(self._records),
            "max_records": self.max_records,
            "used_bytes": self.used_bytes,
            "max_bytes": self.max_bytes,
            "dropped": self.dropped,
        }

    def append(self, record: T, size: int | None = None) -> None:
        record_size = size if size is not None else estimate_bytes(record)
        self._records.append((record, record_size))
        self.used_bytes += record_size
        while len(self._records) > self.max_records or self.used_bytes > self.max_bytes:
            if not self._records:
                break
            _, old_size = self._records.popleft()
            self.used_bytes -= old_size
            self.dropped += 1

    def list(self) -> list[T]:
        return [record for record, _ in self._records]

    def clear(self) -> None:
        self._records.clear()
        self.used_bytes = 0


class BoundedQueue(Generic[T]):
    """FIFO pending-apply queue; overflow is rejected rather than silently dropped."""

    def __init__(self, max_entries: int, max_bytes: int, *, name: str = "queue") -> None:
        if max_entries <= 0 or max_bytes <= 0:
            raise ValueError("queue limits must be positive")
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self.name = name
        self._items: deque[tuple[T, int]] = deque()
        self.used_bytes = 0
        self.rejections = 0

    def __len__(self) -> int:
        return len(self._items)

    def stats(self) -> dict[str, int | str]:
        return {
            "name": self.name,
            "entries": len(self._items),
            "max_entries": self.max_entries,
            "used_bytes": self.used_bytes,
            "max_bytes": self.max_bytes,
            "rejections": self.rejections,
        }

    def enqueue(self, item: T, size: int | None = None) -> None:
        item_size = size if size is not None else estimate_bytes(item)
        if len(self._items) >= self.max_entries or self.used_bytes + item_size > self.max_bytes:
            self.rejections += 1
            raise CapacityExceeded(
                f"{self.name} is full: {len(self._items)}/{self.max_entries} entries, "
                f"{self.used_bytes + item_size}/{self.max_bytes} bytes",
                details=self.stats(),
            )
        self._items.append((item, item_size))
        self.used_bytes += item_size

    def popleft(self) -> T:
        item, size = self._items.popleft()
        self.used_bytes -= size
        return item

    def peek(self) -> T | None:
        return self._items[0][0] if self._items else None

    def clear(self) -> None:
        self._items.clear()
        self.used_bytes = 0
