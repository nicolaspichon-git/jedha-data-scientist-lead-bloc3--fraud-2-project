"""The bucket behind the local directories (fraud/storage.py, B32-L5K).

Block: B32.
Lot: B32-L5K.
Competency: B32-C5.
Covers: B32-EC2-01, B32-EI2-05.

The bucket is stood in for by a directory: pyarrow's SubTreeFileSystem over a
temporary folder answers the calls fraud.storage makes of the real one, so the
copies are tested both ways without a network. The S3 client itself is
pyarrow's, and the dry run of `fd-manager storage check` tries it for real.
"""
from __future__ import annotations

import types
from pathlib import Path

import pytest

from fraud import storage

ROOT = Path(__file__).resolve().parents[1]


def _bucket(tmp_path):
    fs = pytest.importorskip("pyarrow.fs")
    (tmp_path / "bucket").mkdir()
    return fs.SubTreeFileSystem(str(tmp_path / "bucket"), fs.LocalFileSystem())


def _store(local: Path, remote_fs, remote="bk/datasets"):
    return storage.Store(local, remote, filesystem=remote_fs)


# --- the root --------------------------------------------------------------------

@pytest.mark.parametrize("value", ["", "  ", None])
def test_an_empty_root_means_the_local_disk_only(value):
    assert storage.remote_root(value) == ""


def test_a_bucket_root_is_kept_without_its_trailing_slash():
    assert storage.remote_root("s3://aia-fraud-2-system/") == "s3://aia-fraud-2-system"


@pytest.mark.parametrize("value", ["aia-fraud-2-system", "s3://", "/opt/project/runtime"])
def test_a_root_without_its_scheme_is_refused_not_guessed(value):
    with pytest.raises(ValueError, match="FRAUD_STORAGE_ROOT"):
        storage.remote_root(value)


def test_settings_without_a_root_give_a_disabled_store():
    """The PC until the cut-over -- and every namespace built by a test."""
    s = types.SimpleNamespace(datasets_root="/opt/project/runtime/datasets",
                              report_root="/opt/project/runtime/reports")
    assert not storage.store(s, storage.DATASETS).enabled
    assert not storage.store(s, storage.REPORTS).enabled


def test_the_bucket_mirrors_the_layout_of_runtime():
    s = types.SimpleNamespace(datasets_root="/x/runtime/datasets",
                              report_root="/x/runtime/reports",
                              storage_root="s3://bk", storage_endpoint="", storage_region="")
    assert storage.store(s, storage.DATASETS).remote == "bk/datasets"
    assert storage.store(s, storage.REPORTS).remote == "bk/reports"


# --- the paths the database records -------------------------------------------------

def test_a_path_is_recorded_relative_to_its_root(tmp_path):
    store = storage.Store(tmp_path)
    path = tmp_path / "fraud_scoring" / "8813b096e2e4" / "train.parquet"
    assert store.relative(path) == "fraud_scoring/8813b096e2e4/train.parquet"
    assert store.relative(tmp_path) == ""


def test_a_path_outside_the_root_is_refused(tmp_path):
    with pytest.raises(ValueError):
        storage.Store(tmp_path / "datasets").relative(tmp_path / "elsewhere" / "x")


def test_both_recorded_forms_resolve(tmp_path):
    """Relative since B32-L5K, absolute before: the readers accept both."""
    store = storage.Store(tmp_path)
    assert store.resolve("2026-12-14.md") == tmp_path / "2026-12-14.md"
    absolute = tmp_path / "old" / "2026-11-16.md"
    assert store.resolve(absolute) == absolute


# --- without a remote root, nothing moves --------------------------------------------

def test_without_a_remote_root_publish_and_fetch_touch_nothing(tmp_path):
    store = storage.Store(tmp_path, None, filesystem=object())   # would fail if used
    (tmp_path / "a.md").write_text("x", encoding="utf-8")
    assert store.publish(tmp_path / "a.md") == 0
    assert store.fetch("b.md") == tmp_path / "b.md"
    assert not (tmp_path / "b.md").exists()


# --- the two calls, both ways --------------------------------------------------------

def test_a_directory_published_comes_back_whole_in_another_container(tmp_path):
    """The instance after the cut-over: an empty cache, the bucket full."""
    remote_fs = _bucket(tmp_path)
    writer = tmp_path / "writer"
    version = writer / "fraud_scoring" / "8813b096e2e4"
    version.mkdir(parents=True)
    (version / "run.json").write_text('{"v": 1}', encoding="utf-8")
    (version / "train.parquet").write_bytes(b"PAR1-train")
    assert _store(writer, remote_fs).publish(version) == 2

    reader = tmp_path / "reader"
    got = _store(reader, remote_fs).fetch("fraud_scoring/8813b096e2e4")
    assert got == reader / "fraud_scoring" / "8813b096e2e4"
    assert (got / "run.json").read_text(encoding="utf-8") == '{"v": 1}'
    assert (got / "train.parquet").read_bytes() == b"PAR1-train"


def test_one_file_can_be_fetched_alone(tmp_path):
    """Scoring needs run.json, not the Parquet files beside it."""
    remote_fs = _bucket(tmp_path)
    writer = tmp_path / "writer"
    (writer / "v").mkdir(parents=True)
    (writer / "v" / "run.json").write_text("{}", encoding="utf-8")
    (writer / "v" / "train.parquet").write_bytes(b"big")
    _store(writer, remote_fs).publish(writer / "v")

    reader = tmp_path / "reader"
    _store(reader, remote_fs).fetch(reader / "v" / "run.json")
    assert (reader / "v" / "run.json").is_file()
    assert not (reader / "v" / "train.parquet").exists()


def test_a_file_present_locally_is_left_alone(tmp_path):
    remote_fs = _bucket(tmp_path)
    writer = tmp_path / "writer"
    writer.mkdir()
    (writer / "2026-12-14.md").write_text("bucket", encoding="utf-8")
    _store(writer, remote_fs, "bk/reports").publish(writer / "2026-12-14.md")

    reader = tmp_path / "reader"
    reader.mkdir()
    (reader / "2026-12-14.md").write_text("local", encoding="utf-8")
    _store(reader, remote_fs, "bk/reports").fetch("2026-12-14.md")
    assert (reader / "2026-12-14.md").read_text(encoding="utf-8") == "local"


def test_a_file_absent_from_the_bucket_is_left_to_the_caller(tmp_path):
    """The caller's own check names what is missing, with its own message."""
    reader = tmp_path / "reader"
    got = _store(reader, _bucket(tmp_path)).fetch("fraud_scoring/nothing/run.json")
    assert got == reader / "fraud_scoring" / "nothing" / "run.json"
    assert not got.exists()


def test_publishing_nothing_is_an_error(tmp_path):
    with pytest.raises(FileNotFoundError):
        _store(tmp_path, _bucket(tmp_path)).publish(tmp_path / "absent")


# --- where the calls are made -------------------------------------------------------

def _source(relative: str) -> str:
    return (ROOT / relative).read_text(encoding="utf-8")


def test_the_writers_publish():
    assert "store.publish(train_path.parent)" in _source("fraud/build.py")
    assert "store.publish(directory)" in _source("airflow/dags/dag_train.py")
    assert "storage.store(settings, storage.REPORTS).publish(target)" in _source("fraud/report.py")


def test_the_readers_fetch():
    assert "store.fetch(train_path.parent)" in _source("fraud/build.py")
    assert "store.fetch(train_path.parent)" in _source("airflow/dags/dag_train.py")
    assert "storage.store(settings, storage.DATASETS).fetch(path)" in _source("fraud/score.py")
    assert "storage.store(settings, storage.REPORTS).fetch(here)" in _source("fraud/dashboard.py")


def test_the_rows_record_relative_paths():
    assert "relative_to(Path(root)).as_posix()" in _source("fraud/datasets.py")
    assert '"path": _recorded_path(settings, target)' in _source("fraud/report.py")


def test_a_report_row_records_its_document_relative_to_the_root(tmp_path):
    from fraud import report
    s = types.SimpleNamespace(report_root=str(tmp_path))
    assert report._recorded_path(s, tmp_path / "2026-12-14.md") == "2026-12-14.md"


def test_the_rows_written_before_are_rewritten_by_init():
    sql = _source("sql/maintenance/060_relative_storage_paths.sql")
    for prefix in ("/opt/project/runtime/reports/", "runtime/reports/",
                   "/opt/project/runtime/datasets/", "runtime/datasets/"):
        assert "LIKE '%s%%'" % prefix in sql, prefix
    manager = _source("fd-manager.ps1")
    assert manager.index("050_move_runtime_paths.sql") < manager.index(
        "060_relative_storage_paths.sql")


def test_the_dashboard_still_imports_nothing_heavy_at_load():
    """fraud.storage imports pyarrow only inside its calls: the dashboard
    imports fraud.storage, and loads without pyarrow until it fetches."""
    import ast
    tree = ast.parse(_source("fraud/storage.py"))
    top = [n for n in tree.body if isinstance(n, (ast.Import, ast.ImportFrom))]
    names = {a.name for n in top for a in n.names} | {
        n.module for n in top if isinstance(n, ast.ImportFrom) and n.module}
    assert not any(name.startswith("pyarrow") for name in names), names


def test_a_file_present_locally_is_returned_without_touching_the_bucket(tmp_path):
    """B32-L4F: 6.1 s of every score_batch went to asking the bucket about a
    manifest the container already held (measured 18 December 2026)."""

    class _Refusing:
        def __getattr__(self, name):
            raise AssertionError("the bucket must not be asked: %s" % name)

    local = tmp_path / "reader"
    (local / "v").mkdir(parents=True)
    (local / "v" / "run.json").write_text("{}", encoding="utf-8")
    got = _store(local, _Refusing()).fetch(local / "v" / "run.json")
    assert got == local / "v" / "run.json"
