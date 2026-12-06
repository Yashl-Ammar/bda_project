"""
Download Loghub-2.0 (Zenodo record 8275861) into data/loghub2/<System>/.

For each system the result is:
    data/loghub2/<System>/<System>_full.log
    data/loghub2/<System>/<System>_full.log_structured.csv
    data/loghub2/<System>/<System>_full.log_templates.csv

Systems already present in the LibreLog reproduction (~/librelog-repro/full_dataset)
are linked, not copied. The rest are downloaded, checked against Zenodo's MD5
checksum, and extracted. Running it again skips systems that are already in place.

    python scripts/download_loghub2.py            # all 14 systems
    python scripts/download_loghub2.py HDFS BGL   # only these
"""

from __future__ import annotations

import hashlib
import json
import shutil
import sys
import urllib.request
import zipfile
from pathlib import Path

RECORD_API = "https://zenodo.org/api/records/8275861"
ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "data" / "loghub2"
ZIPS = OUT / "_zips"
REPRO = Path.home() / "librelog-repro" / "full_dataset"
SUFFIXES = ["_full.log", "_full.log_structured.csv", "_full.log_templates.csv"]


def complete(system: str) -> bool:
    d = OUT / system
    return all((d / f"{system}{s}").is_file() for s in SUFFIXES)


def md5(path: Path) -> str:
    h = hashlib.md5()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def download(url: str, dest: Path, size: int) -> None:
    tmp = dest.with_suffix(".part")
    with urllib.request.urlopen(url) as r, tmp.open("wb") as f:
        done = 0
        while chunk := r.read(1 << 20):
            f.write(chunk)
            done += len(chunk)
            print(f"\r    {done / 1e6:7.1f} / {size / 1e6:.1f} MB", end="", flush=True)
    print()
    tmp.rename(dest)


def extract(zip_path: Path, system: str) -> None:
    """Extract into a fresh staging folder, then move the three expected files."""
    stage = OUT / f"_extract_{system}"
    shutil.rmtree(stage, ignore_errors=True)
    stage.mkdir(parents=True)
    with zipfile.ZipFile(zip_path) as z:
        z.extractall(stage)  # zipfile strips absolute paths and '..' components
    target = OUT / system
    target.mkdir(parents=True, exist_ok=True)
    for s in SUFFIXES:
        hits = [p for p in stage.rglob(f"{system}{s}") if p.is_file()]
        if len(hits) != 1:
            sys.exit(f"  {system}: expected one {system}{s} in the zip, found {len(hits)}")
        shutil.move(str(hits[0]), target / hits[0].name)
    shutil.rmtree(stage)


def main(wanted: list[str]) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    ZIPS.mkdir(parents=True, exist_ok=True)
    with urllib.request.urlopen(RECORD_API) as r:
        files = {f["key"].removesuffix(".zip"): f for f in json.load(r)["files"]}
    systems = wanted or sorted(files)
    for system in systems:
        if system not in files:
            sys.exit(f"unknown system {system!r}; choose from {sorted(files)}")
        if complete(system):
            print(f"{system}: already in place")
            continue
        repro = REPRO / system
        if all((repro / f"{system}{s}").is_file() for s in SUFFIXES):
            (OUT / system).symlink_to(repro, target_is_directory=True)
            print(f"{system}: linked to {repro}")
            continue
        f = files[system]
        zip_path = ZIPS / f["key"]
        expected = f["checksum"].removeprefix("md5:")
        if not (zip_path.is_file() and md5(zip_path) == expected):
            print(f"{system}: downloading {f['size'] / 1e6:.1f} MB")
            download(f["links"]["self"], zip_path, f["size"])
            if md5(zip_path) != expected:
                zip_path.unlink()
                sys.exit(f"  {system}: MD5 mismatch, download deleted; run again")
        print(f"{system}: checksum OK, extracting")
        extract(zip_path, system)
        print(f"{system}: done")
    print("\nAll requested systems in place:", ", ".join(s for s in systems if complete(s)))


if __name__ == "__main__":
    main(sys.argv[1:])
