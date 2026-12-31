"""Local storage names and ownership boundaries for trusted fixtures."""

import os
import re
from pathlib import Path

_CATALOG = re.compile(r"[A-Z_][A-Z_0-9]*\.duckdb")


def catalog_directory(base: Path) -> Path:
    folder = base.with_name(base.name + ".catalogs")
    if folder.is_symlink():
        raise ValueError("Catalog directory must not be a symlink")
    return folder


def catalog_files(base: Path) -> list[Path]:
    folder = catalog_directory(base)
    if not folder.exists():
        return []
    return sorted(
        p
        for p in folder.iterdir()
        if _CATALOG.fullmatch(p.name) and not p.is_symlink() and p.is_file()
    )


def reset_store(base: Path) -> None:
    """Remove only the selected store and its reserved catalog files."""
    if base.is_symlink():
        raise ValueError("Database file must not be a symlink")
    for item in [*catalog_files(base), base]:
        item.unlink(missing_ok=True)
        Path(str(item) + ".wal").unlink(missing_ok=True)


def stage_root() -> Path:
    return Path(os.getenv("SNOWDUCK_STAGE_DIR", "/tmp/snowduck_stage"))


def stage_path(name: str, suffix: str = "") -> Path:
    """Resolve a local stage reference without following links or wildcard paths."""
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_.$-]*", name):
        raise ValueError("Invalid local stage name")
    target = stage_root()
    if target.is_symlink():
        raise ValueError("Stage root must not be a symlink")
    for part in [name, *(suffix.rstrip("/").split("/") if suffix else [])]:
        if part in ("", ".", "..") or any(c in part for c in "\\*?[]\0"):
            raise ValueError("Invalid local stage path")
        target /= part
        if target.is_symlink():
            raise ValueError("Stage paths must not follow symlinks")
    return target
