"""Pinned dependencies (critique J3.3, B32-L5O).

Block: B32.
Lot: B32-L5O.
Competency: B32-C2.
Covers: B32-EI2-06.

An image rebuilt later from floors is not the same image. Every package an
image declares is pinned, to the version pip resolved when the image was
built (15 December 2026); the full resolution, transitive packages included,
is kept in requirements.lock beside it, for the production images (B32-L5H).
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
IMAGES = ("airflow", "mlflow", "dashboard")


def _lines(path: Path) -> list[str]:
    out = []
    for line in path.read_text(encoding="utf-8").splitlines():
        code = line.split("#", 1)[0].strip()
        if code:
            out.append(code)
    return out


def _name(spec: str) -> str:
    return re.split(r"[=<>!~\[;]", spec, 1)[0].strip().lower().replace("_", "-")


@pytest.mark.parametrize("image", IMAGES)
def test_every_declared_package_is_pinned(image):
    loose = [spec for spec in _lines(ROOT / image / "requirements.txt")
             if "==" not in spec]
    assert not loose, loose


@pytest.mark.parametrize("image", IMAGES)
def test_the_lock_holds_every_declared_pin(image):
    """A requirements.txt changed without regenerating the lock would build a
    production image different from the one that was tested."""
    lock = {}
    for spec in _lines(ROOT / image / "requirements.lock"):
        name, _, version = spec.partition("==")
        lock[_name(name)] = version.strip()
    for spec in _lines(ROOT / image / "requirements.txt"):
        name, version = _name(spec), spec.split("==", 1)[1].split(";")[0].strip()
        assert lock.get(name) == version, (image, name, version, lock.get(name))


@pytest.mark.parametrize("image", IMAGES)
def test_the_lock_is_exact_and_local_to_nothing(image):
    """Only name==version lines: no path, no URL, no editable install."""
    for spec in _lines(ROOT / image / "requirements.lock"):
        assert re.fullmatch(r"[A-Za-z0-9_.\-]+(\[[^\]]+\])?==[^\s@]+", spec), spec
