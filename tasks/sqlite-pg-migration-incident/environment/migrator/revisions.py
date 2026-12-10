"""Discover ordered migration revisions on disk."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Revision:
    revision_id: str
    slug: str
    path: Path

    @property
    def up_sql(self) -> Path:
        return self.path / "up.sql"

    @property
    def down_sql(self) -> Path:
        return self.path / "down.sql"


def discover_revisions(migrations_dir: Path) -> list[Revision]:
    if not migrations_dir.is_dir():
        return []
    found: list[Revision] = []
    for child in sorted(migrations_dir.iterdir()):
        if not child.is_dir():
            continue
        name = child.name
        if "_" not in name:
            continue
        rev_id, slug = name.split("_", 1)
        if not (child / "up.sql").is_file() or not (child / "down.sql").is_file():
            continue
        found.append(Revision(revision_id=rev_id, slug=slug, path=child))
    found.sort(key=lambda r: r.revision_id)
    return found
