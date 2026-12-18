"""Multi-version version store and strict serializability validation."""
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
    """In-memory index over active WAL entries and immutable on-disk segments."""

    def __init__(self) -> None:
        # key -> list of SegmentEntry sorted by seq DESC (active WAL entries)
        self.mem: dict[str, list[SegmentEntry]] = {}
        # Ordered newest-to-oldest: (SegmentMeta, dict[key -> list[SegmentEntry sorted seq DESC]])
        self.segments: list[tuple[SegmentMeta, dict[str, list[SegmentEntry]]]] = []

    def clear(self) -> None:
        self.mem.clear()
        self.segments.clear()

    def load_segments(self, metas_and_entries: list[tuple[SegmentMeta, list[SegmentEntry]]]) -> None:
        """Load segments ordered oldest-to-newest in manifest; stored newest-to-oldest internally."""
        self.segments.clear()
        for meta, entries in reversed(metas_and_entries):
            by_key: dict[str, list[SegmentEntry]] = {}
            for entry in entries:
                by_key.setdefault(entry.key, []).append(entry)
            for k in by_key:
                by_key[k].sort(key=lambda e: e.seq, reverse=True)
            self.segments.append((meta, by_key))

    def apply_entries(self, entries: list[SegmentEntry]) -> None:
        for entry in entries:
            lst = self.mem.setdefault(entry.key, [])
            # Avoid duplicate seq insertion on incremental reload
            if not any(existing.seq == entry.seq for existing in lst):
                lst.append(entry)
                lst.sort(key=lambda e: e.seq, reverse=True)

    def mem_all_entries(self) -> list[SegmentEntry]:
        out: list[SegmentEntry] = []
        for lst in self.mem.values():
            out.extend(lst)
        return out

    def max_seq(self) -> int:
        best = 0
        for lst in self.mem.values():
            if lst and lst[0].seq > best:
                best = lst[0].seq
        for meta, _ in self.segments:
            if meta.max_seq > best:
                best = meta.max_seq
        return best

    def _latest_entry_at(self, key: str, snapshot_seq: int) -> SegmentEntry | None:
        best: SegmentEntry | None = None
        mem_list = self.mem.get(key)
        if mem_list:
            for e in mem_list:
                if e.seq <= snapshot_seq:
                    if best is None or e.seq > best.seq:
                        best = e
                    break
        for _meta, by_key in self.segments:
            seg_list = by_key.get(key)
            if not seg_list:
                continue
            for e in seg_list:
                if e.seq <= snapshot_seq:
                    if best is None or e.seq > best.seq:
                        best = e
                    break
        return best

    def get_at(self, key: str, snapshot_seq: int) -> bytes | None:
        entry = self._latest_entry_at(key, snapshot_seq)
        if entry is None or entry.kind != ENTRY_PUT:
            return None
        return entry.value

    def scan_at(self, pred: RangePredicate, snapshot_seq: int) -> dict[str, bytes]:
        candidate_keys: set[str] = set()
        for k in self.mem:
            if pred.matches(k):
                candidate_keys.add(k)
        for _meta, by_key in self.segments:
            for k in by_key:
                if pred.matches(k):
                    candidate_keys.add(k)

        result: dict[str, bytes] = {}
        for k in sorted(candidate_keys):
            entry = self._latest_entry_at(k, snapshot_seq)
            if entry is not None and entry.kind == ENTRY_PUT:
                result[k] = entry.value
        return result

    def keys_modified_after(self, snapshot_seq: int) -> set[str]:
        """Return every key that has a committed PUT or DEL version with seq > snapshot_seq."""
        modified: set[str] = set()
        for k, lst in self.mem.items():
            if lst and lst[0].seq > snapshot_seq:
                modified.add(k)
        for meta, by_key in self.segments:
            if meta.max_seq <= snapshot_seq:
                continue
            for k, lst in by_key.items():
                if lst and lst[0].seq > snapshot_seq:
                    modified.add(k)
        return modified

    def validate_serializable(
        self,
        snapshot_seq: int,
        read_keys: set[str],
        read_ranges: list[RangePredicate],
        write_keys: set[str],
    ) -> str | None:
        """Return None if committing at current head is strictly serializable, else conflict reason."""
        modified = self.keys_modified_after(snapshot_seq)
        if not modified:
            return None

        ww = write_keys & modified
        if ww:
            return f"write-write conflict on key {sorted(ww)[0]!r}"

        # Read-set and range-predicate serializability validation
        rw = read_keys & modified
        if rw:
            return f"read-write conflict on key {sorted(rw)[0]!r}"

        for pred in read_ranges:
            for k in sorted(modified):
                if pred.matches(k):
                    return f"range-scan conflict on key {k!r}"

        return None
