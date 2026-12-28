"""storage pull: the bucket back into runtime/ (B32-L5D).

Block: B32.
Lot: B32-L5D.
Competency: B32-C2.
Covers: B32-EI2-05.

On the instance the dashboard reads the documents on the volume and holds no
key: the reports written on the PC reach the volume by `storage pull`. The
bucket is stood in for by a directory, as in tests/test_storage.py.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

from fraud import storage

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("storage_sync", ROOT / "tools" / "storage_sync.py")
storage_sync = importlib.util.module_from_spec(spec)
spec.loader.exec_module(storage_sync)


def _stores(tmp_path, monkeypatch):
    fs = pytest.importorskip("pyarrow.fs")
    (tmp_path / "bucket").mkdir()
    bucket = fs.SubTreeFileSystem(str(tmp_path / "bucket"), fs.LocalFileSystem())
    stores = (storage.Store(tmp_path / "runtime" / "datasets", "bk/datasets", filesystem=bucket),
              storage.Store(tmp_path / "runtime" / "reports", "bk/reports", filesystem=bucket))
    monkeypatch.setattr(storage_sync, "_stores", lambda settings, root: stores)
    return stores


def test_pull_brings_back_what_the_volume_lacks_and_keeps_the_rest(tmp_path, monkeypatch, capsys):
    datasets, reports = _stores(tmp_path, monkeypatch)
    for relative in ("bk/reports/2026-12-20.md", "bk/reports/2026-12-21.md",
                     "bk/datasets/fraud_scoring/v1/manifest.json"):
        target = tmp_path / "bucket" / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("bucket", encoding="utf-8")
    present = reports.local / "2026-12-21.md"
    present.parent.mkdir(parents=True)
    present.write_text("local", encoding="utf-8")

    assert storage_sync._pull(None, "") == 0

    assert (reports.local / "2026-12-20.md").read_text(encoding="utf-8") == "bucket"
    assert present.read_text(encoding="utf-8") == "local"
    assert (datasets.local / "fraud_scoring" / "v1" / "manifest.json").is_file()
    assert "2 fichier(s) rapatrie(s)" in capsys.readouterr().out


def test_pull_is_an_action_of_the_tool_and_of_the_manager():
    assert storage_sync._ACTIONS["pull"] is storage_sync._pull
    manager = (ROOT / "fd-manager.ps1").read_text(encoding="utf-8")
    assert "@('check', 'push', 'pull')" in manager
