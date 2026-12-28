"""Check the bucket, and copy the datasets and reports into it or back (B32-L5K).

Block: B32.
Lot: B32-L5K, B32-L5D.
Competency: B32-C2, B32-C4.
Covers: B32-EC2-01, B32-EI2-05.

Run in the Airflow container, which has the keys and the code:

    python3 tools/storage_sync.py check [s3://<bucket>]
    python3 tools/storage_sync.py push  [s3://<bucket>]
    python3 tools/storage_sync.py pull  [s3://<bucket>]

or through `.\\fd-manager.ps1 storage check|push|pull [s3://<bucket>]`.

The root on the command line, and not only in .env, is what makes a dry run
possible before the cut-over: the PC keeps FRAUD_STORAGE_ROOT empty -- its
datasets and reports stay on its disk, the stream untouched -- and these two
commands reach the bucket all the same. The keys come from the container's
environment (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY, from .env).

check   writes a small object under checks/, reads it back and compares: the
        keys, the endpoint, the bucket and the rights, in one go. The object
        is left there -- the system's key cannot delete, and should not.
push    copies every file of runtime/datasets and runtime/reports that the
        bucket lacks, or holds with another size. Replayable: a second run
        sends only what changed. This is the copy of the cut-over (L5M), run
        once before as a rehearsal and once on the day.
pull    the other way: copies into runtime/datasets and runtime/reports every
        file of the bucket that they lack (B32-L5D). On the instance, the day
        of the cut-over: the dashboard reads the documents on the volume and
        holds no key (decision of 16 December), so the reports written on the
        PC must be on the volume before it shows them. Also the rebuilding of
        a lost volume. Files present are left alone, as Store.fetch does.
"""
from __future__ import annotations

import argparse
import datetime as dt
import sys
from pathlib import Path

__all__ = ["main"]

# Internal, read by the unit tests, not exported:
#   _stores, _pull, _ACTIONS


def _stores(settings, root: str):
    from fraud import storage

    if root:
        settings_root = storage.remote_root(root)
        # The same settings, another remote root: what is tried is exactly
        # what the instance will use, but for the bucket named here.
        import dataclasses
        settings = dataclasses.replace(settings, storage_root=settings_root)
    if not storage.remote_root(settings.storage_root):
        raise SystemExit(
            "aucune racine distante : FRAUD_STORAGE_ROOT est vide et aucune "
            "racine s3://<bucket> n'est donnee en argument.")
    return (storage.store(settings, storage.DATASETS),
            storage.store(settings, storage.REPORTS))


def _check(settings, root: str) -> int:
    """Write, read back, compare."""
    from pyarrow import fs

    datasets_store, _ = _stores(settings, root)
    remote_fs = datasets_store._remote_fs()
    bucket = datasets_store.remote.split("/", 1)[0]
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    key = "%s/checks/probe-%s.txt" % (bucket, stamp)
    body = ("fraud-2 storage check %s\n" % stamp).encode("utf-8")
    with remote_fs.open_output_stream(key) as out:
        out.write(body)
    with remote_fs.open_input_stream(key) as inp:
        back = inp.read()
    info = remote_fs.get_file_info(key)
    print("  endpoint  : %s (%s)" % (datasets_store.endpoint, datasets_store.region))
    print("  ecrit     : s3://%s (%d octets)" % (key, len(body)))
    print("  relu      : %s" % ("identique" if back == body else "DIFFERENT"))
    print("  type      : %s" % ("fichier" if info.type == fs.FileType.File else info.type))
    if back != body:
        print("ECHEC : le contenu relu differe de celui ecrit.")
        return 1
    print("ok : le bucket est joignable, ecrit et relu avec la cle du systeme.")
    return 0


def _push(settings, root: str) -> int:
    """Copy what the bucket lacks, or holds with another size."""
    from pyarrow import fs

    total_sent = total_kept = 0
    for store in _stores(settings, root):
        remote_fs, local_fs = store._remote_fs(), fs.LocalFileSystem()
        local_root = Path(store.local)
        if not local_root.is_dir():
            print("  %s : absent, rien a copier" % local_root)
            continue
        sent = kept = 0
        for f in sorted(p for p in local_root.rglob("*") if p.is_file()):
            target = "%s/%s" % (store.remote, f.relative_to(local_root).as_posix())
            info = remote_fs.get_file_info(target)
            if info.type == fs.FileType.File and info.size == f.stat().st_size:
                kept += 1
                continue
            fs.copy_files(f.as_posix(), target, source_filesystem=local_fs,
                          destination_filesystem=remote_fs)
            sent += 1
        print("  %s -> s3://%s : %d envoye(s), %d deja present(s)"
              % (local_root, store.remote, sent, kept))
        total_sent += sent
        total_kept += kept
    print("ok : %d fichier(s) envoye(s), %d deja present(s)." % (total_sent, total_kept))
    return 0


def _pull(settings, root: str) -> int:
    """Copy back what runtime/ lacks; leave what it holds."""
    total = 0
    for store in _stores(settings, root):
        local_root = Path(store.local)
        before = _count(local_root)
        store.fetch(local_root)
        fetched = _count(local_root) - before
        print("  s3://%s -> %s : %d rapatrie(s), %d deja present(s)"
              % (store.remote, local_root, fetched, before))
        total += fetched
    print("ok : %d fichier(s) rapatrie(s)." % total)
    return 0


def _count(directory: Path) -> int:
    if not directory.is_dir():
        return 0
    return sum(1 for p in directory.rglob("*") if p.is_file())


_ACTIONS = {"check": _check, "push": _push, "pull": _pull}


def main(argv) -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=tuple(_ACTIONS))
    parser.add_argument("root", nargs="?", default="",
                        help="s3://<bucket>; FRAUD_STORAGE_ROOT par defaut")
    args = parser.parse_args(argv[1:])

    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
    from fraud import config

    settings = config.load()
    return _ACTIONS[args.action](settings, args.root)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
