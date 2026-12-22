"""The bucket behind the local directories: datasets and morning reports.

Block: B32.
Lot: B32-L5K.
Competency: B32-C1, B32-C2.
Covers: B32-EC2-01, B32-EI2-05, B32-EE3-02.

THE BUCKET IS THE RECORD, THE DIRECTORY A CACHE (decision of 15 December 2026).
The code that writes and reads datasets and reports keeps working on local
paths -- runtime/datasets/, runtime/reports/ -- and two calls are added around
it:

    publish(path)   right after a write: the file, or the whole directory,
                    goes to the bucket;
    fetch(path)     right before a read: what is missing locally comes back
                    from the bucket, what is present is left alone.

WITHOUT A REMOTE ROOT BOTH DO NOTHING. FRAUD_STORAGE_ROOT (.env) names it,
s3://<bucket>; empty, the stack behaves exactly as before this lot -- which is
the PC until the cut-over of 22 December. On the instance it is set, every
container has a cache of its own, and no directory is shared between services:
the bucket is what they share.

WHY A CACHE AND NOT DIRECT READS. scoring reads the manifest of the model in
force (run.json) at every run of dag_ingest, once a minute. Read through the
cache it is downloaded once per model version; read from the bucket it would
put the network on the path of every run. And some thirty places of the code
and of the tools read these files through pathlib: wrapped by two calls, they
stay as they are.

THE DATABASE HOLDS PATHS RELATIVE TO THE ROOT (fd_datasets.train_path,
fd_reports.path): fraud_scoring/<version>/train.parquet, 2026-12-14.md. The same
row then names the file on a disk and in the bucket, and moving the root
rewrites nothing. resolve() still accepts the absolute paths written before.

The layout is the same on both sides: <root>/datasets/<family>/<version>/...
and <root>/reports/<day>.md in the bucket mirror runtime/datasets/... and
runtime/reports/... on the disk.

pyarrow.fs and not boto3: pyarrow is already in the Airflow image and in the
dashboard's (streamlit depends on it), pandas writes Parquet through it, and the
image open to a browser carries no extra package. The credentials are the
standard AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY of the environment, read by
pyarrow itself and never by this module.
"""
from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

# The check of the root has ONE definition, in fraud.config, which imports
# nothing of fraud: this module uses it under the names it reads best here.
from fraud.config import STORAGE_ROOT_ENV as ROOT_ENV
from fraud.config import STORAGE_SCHEME as SCHEME
from fraud.config import storage_root as remote_root

log = logging.getLogger(__name__)

DATASETS, REPORTS = "datasets", "reports"


@dataclass(frozen=True)
class Store:
    """One local directory and, optionally, its mirror in the bucket.

    `remote` is "<bucket>/<prefix>", without the scheme, as pyarrow names
    paths; None when no remote root is configured. `filesystem` is the remote
    pyarrow filesystem, given by a test; built from the endpoint otherwise.

    Lot: B32-L5K.
    Competency: B32-C2.
    """
    local: Path
    remote: str | None = None
    endpoint: str = ""
    region: str = ""
    filesystem: object | None = None

    @property
    def enabled(self) -> bool:
        return bool(self.remote)

    # --- paths -----------------------------------------------------------------

    def relative(self, path: str | Path) -> str:
        """The path as the database records it: relative to the root, with /.

        An absolute path outside the local root raises: it would be recorded
        as a path nobody can resolve.
        """
        p = Path(path)
        if p.is_absolute():
            p = p.relative_to(self.local)
        text = PurePosixPath(*p.parts).as_posix() if p.parts else ""
        return "" if text == "." else text

    def resolve(self, stored: str | Path) -> Path:
        """The local path of a recorded path. An absolute one -- written before
        B32-L5K -- is kept as it is."""
        p = Path(stored)
        return p if p.is_absolute() else self.local / p

    def _remote_path(self, relative: str) -> str:
        return "%s/%s" % (self.remote, relative) if relative else self.remote

    def _remote_fs(self):
        if self.filesystem is not None:
            return self.filesystem
        from pyarrow import fs
        endpoint = self.endpoint
        scheme = "https"
        if "://" in endpoint:
            scheme, endpoint = endpoint.split("://", 1)
        return fs.S3FileSystem(endpoint_override=endpoint or None, scheme=scheme,
                               region=self.region or None)

    # --- the two calls ---------------------------------------------------------

    def publish(self, path: str | Path) -> int:
        """Send a file, or every file of a directory, to the bucket.

        Returns the number of files sent; 0 without a remote root. Every file
        is sent again, whether or not the bucket holds it already: the bucket
        is versioned, and a document rewritten on purpose (a report produced
        again after a catch-up) must replace the old one there too.

        Lot: B32-L5K.
        Competency: B32-C2.
        Covers: B32-EC2-01.
        """
        if not self.enabled:
            return 0
        from pyarrow import fs

        local = self.resolve(path)
        if local.is_file():
            files = [local]
        elif local.is_dir():
            files = sorted(p for p in local.rglob("*") if p.is_file())
        else:
            raise FileNotFoundError("nothing to publish at %s" % local)
        remote_fs, local_fs = self._remote_fs(), fs.LocalFileSystem()
        for f in files:
            target = self._remote_path(self.relative(f))
            # A bucket has no directories; a filesystem standing in for one in
            # a test does, and they must exist before a file is written there.
            if remote_fs.type_name != "s3":
                remote_fs.create_dir(target.rsplit("/", 1)[0], recursive=True)
            fs.copy_files(f.as_posix(), target, source_filesystem=local_fs,
                          destination_filesystem=remote_fs)
        log.info("publie dans le bucket : %d fichier(s) de %s -> %s",
                 len(files), local, self._remote_path(self.relative(local)))
        return len(files)

    def fetch(self, path: str | Path) -> Path:
        """Bring back from the bucket what is missing locally; return the
        local path.

        A file, or every file under a directory. Files already present are
        LEFT ALONE: a version directory never changes once its model is
        trained, and a report present locally is the one this container wrote
        or fetched. Nothing in the bucket either: the local path is returned
        as it is, and the caller's own check says what is absent -- with the
        message it already had.

        Lot: B32-L5K.
        Competency: B32-C2.
        Covers: B32-EI2-05.
        """
        local = self.resolve(path)
        if not self.enabled:
            return local
        # A FILE ALREADY HERE IS RETURNED WITHOUT ASKING THE BUCKET (B32-L4F).
        # The rule above, applied before the network rather than after: on the
        # instance, opening the S3 filesystem and asking for one file's info
        # cost 6.1 s, measured on 18 December 2026 -- half of every score_batch,
        # for a manifest that never changes once its model is trained.
        if local.is_file():
            return local
        from pyarrow import fs

        remote_fs = self._remote_fs()
        root = self._remote_path(self.relative(local))
        info = remote_fs.get_file_info(root)
        if info.type == fs.FileType.NotFound:
            return local
        if info.type == fs.FileType.File:
            infos = [info]
        else:
            infos = [i for i in remote_fs.get_file_info(fs.FileSelector(root, recursive=True))
                     if i.type == fs.FileType.File]
        prefix = self.remote + "/"
        fetched = 0
        for i in infos:
            target = self.local / i.path[len(prefix):]
            if target.is_file():
                continue
            target.parent.mkdir(parents=True, exist_ok=True)
            fs.copy_files(i.path, target.as_posix(),
                          source_filesystem=remote_fs,
                          destination_filesystem=fs.LocalFileSystem())
            fetched += 1
        if fetched:
            log.info("rapatrie du bucket : %d fichier(s) sous %s", fetched, local)
        return local


def store(settings, kind: str) -> Store:
    """The store of the datasets or of the reports, from the settings.

    getattr with defaults: a namespace built by a test without the storage
    fields is a stack without a remote root, which is what it tests.
    """
    if kind == DATASETS:
        local = settings.datasets_root
    elif kind == REPORTS:
        local = settings.report_root
    else:
        raise ValueError("unknown store %r: expected %s or %s" % (kind, DATASETS, REPORTS))
    root = remote_root(getattr(settings, "storage_root", ""))
    remote = "%s/%s" % (root[len(SCHEME):], kind) if root else None
    return Store(Path(local), remote,
                 endpoint=getattr(settings, "storage_endpoint", ""),
                 region=getattr(settings, "storage_region", ""))


def root_from_env() -> str:
    """FRAUD_STORAGE_ROOT, checked."""
    return remote_root(os.environ.get(ROOT_ENV, ""))
