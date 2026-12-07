"""
Crash- and power-cut-safe file helpers for checkpoint/resume.

A checkpoint records how many bytes of each output file belong to finished
groups. That is only true if those bytes reached the disk first, so:
- sync_file() forces a file to disk before the checkpoint that refers to it
  is written;
- sync_dir() makes a rename (the atomic checkpoint swap) durable;
- intact() checks, on resume, that a file still holds at least the recorded
  bytes and that its end is not zero-filled (what an unclean shutdown leaves
  behind for data that was never synced).
"""

from __future__ import annotations

import os
from pathlib import Path

CHECK_TAIL = 64 * 1024 * 1024   # bytes before the recorded size scanned for zero-fill


def sync_file(path: Path) -> None:
    if Path(path).exists():
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def sync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def intact(path: Path, size: int) -> tuple[bool, str]:
    """True if `path` has at least `size` bytes and none of the last ones are zero bytes."""
    path = Path(path)
    if size == 0:
        return True, ""
    if not path.exists():
        return False, f"{path.name} is missing"
    actual = path.stat().st_size
    if actual < size:
        return False, f"{path.name} has {actual:,} bytes, checkpoint expects {size:,}"
    with open(path, "rb") as f:
        start = max(0, size - CHECK_TAIL)
        f.seek(start)
        zeros = f.read(size - start).count(0)
    if zeros:
        return False, f"{path.name} has {zeros:,} zero bytes before byte {size:,}"
    return True, ""
