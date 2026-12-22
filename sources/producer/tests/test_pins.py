"""Pinned dependencies of the producer's image (critique J3.3, B32-L5O).

Block: B32.
Lot: B32-L5O.
Competency: B32-C2.

An image rebuilt later from floors is not the same image. requirements.txt
pins what the producer declares; requirements.lock, written by
`.\\fd-producer.ps1 lock`, holds the full resolution on the image's own base,
and the Dockerfile installs THAT. requirements-dev.txt is left out: it equips
the developer's Python, not the image.
"""
from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REQUIREMENTS = ROOT / "requirements.txt"
LOCK = ROOT / "requirements.lock"


def _lines(path: Path) -> list[str]:
    out = []
    for line in path.read_text(encoding="utf-8").splitlines():
        code = line.split("#", 1)[0].strip()
        if code:
            out.append(code)
    return out


def _name(spec: str) -> str:
    return re.split(r"[=<>!~\[;]", spec, 1)[0].strip().lower().replace("_", "-")


def test_every_declared_package_is_pinned():
    loose = [spec for spec in _lines(REQUIREMENTS) if "==" not in spec]
    assert not loose, loose


def test_the_lock_holds_every_declared_pin():
    """A requirements.txt changed without `lock` would build an image other
    than the one the pins describe."""
    lock = {}
    for spec in _lines(LOCK):
        name, _, version = spec.partition("==")
        lock[_name(name)] = version.strip()
    for spec in _lines(REQUIREMENTS):
        name = _name(spec)
        version = spec.split("==", 1)[1].split(";")[0].strip()
        assert lock.get(name) == version, (name, version, lock.get(name))


def test_the_lock_is_exact_and_local_to_nothing():
    """Only name==version lines: no path, no URL, no editable install."""
    for spec in _lines(LOCK):
        assert re.fullmatch(r"[A-Za-z0-9_.\-]+(\[[^\]]+\])?==[^\s@]+", spec), spec


def test_the_image_installs_the_lock_and_not_the_declaration():
    text = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    code = "\n".join(line for line in text.splitlines() if not line.startswith("#"))
    assert "COPY requirements.lock ." in code
    assert "-r requirements.lock" in code
    assert "requirements.txt" not in code
