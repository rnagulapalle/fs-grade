"""In-memory version index over active WAL entries and immutable segments."""
from __future__ import annotations

from dataclasses import dataclass

from .format import ENTRY_PUT
from .manifest import SegmentMeta
from .segment import SegmentEntry


@dataclass(frozen=True)
class RangePredicate:
    prefix: str = ""
    start: str | None = None
    end: str | None = None

    def matches(self, key: str) -> bool:
        if self.prefix and not key.startswith(self.prefix):
            return False
        if self.start is not None and key < self.start:
            return False
        if self.end is not None and key >= self.end:
            return False
        return True


class VersionStore:
    """Tracks current entries across the in-memory WAL buffer and loaded segments."""

    def __init__(self) -> None:
        self.mem: dict[str, SegmentEntry] = {}
        self.segments: list[tuple[SegmentMeta, dict[str, SegmentEntry]]] = []

    def clear(self) -> None:
        self.mem.clear()
        self.segments.clear()

    def load_segments(self, metas_and_entries: list[tuple[SegmentMeta, list[SegmentEntry]]]) -> None:
        self.segments.clear()
        for meta, entries in reversed(metas_and_entries):
            by_key: dict[str, SegmentEntry] = {}
            for entry in entries:
                existing = by_key.get(entry.key)
                if existing is None or entry.seq > existing.seq:
                    by_key[entry.key] = entry
            self.segments.append((meta, by_key))

    def apply_entries(self, entries: list[SegmentEntry]) -> None:
        for entry in entries:
            existing = self.mem.get(entry.key)
            if existing is None or entry.seq >= existing.seq:
                self.mem[entry.key] = entry

    def mem_all_entries(self) -> list[SegmentEntry]:
        return list(self.mem.values())

    def max_seq(self) -> int:
        best = 0
        for e in self.mem.values():
            if e.seq > best:
                best = e.seq
        for meta, _ in self.segments:
            if meta.max_seq > best:
                best = meta.max_seq
        return best

    def get_latest(self, key: str) -> bytes | None:
        best: SegmentEntry | None = self.mem.get(key)
        for _meta, by_key in self.segments:
            cand = by_key.get(key)
            if cand is not None and (best is None or cand.seq > best.seq):
                best = cand
        if best is None or best.kind != ENTRY_PUT:
            return None
        return best.value

    def scan_latest(self, pred: RangePredicate) -> dict[str, bytes]:
        keys: set[str] = {k for k in self.mem if pred.matches(k)}
        for _meta, by_key in self.segments:
            for k in by_key:
                if pred.matches(k):
                    keys.add(k)
        result: dict[str, bytes] = {}
        for k in sorted(keys):
            val = self.get_latest(k)
            if val is not None:
                result[k] = val
        return result
