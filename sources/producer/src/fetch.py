"""Acquisition of the corpus: a local cache, filled from S3 when needed.

Block: B32.
Lot: B32-L1.
Competency: B32-C2, B32-C4.
Covers: B32-EC4-08A, B32-EI2-06.

DERIVED FROM ml4fd.fetch (project BC04), without its http path and its CSV
reader, which the producer does not use.

A LOCAL CACHE WITH A CHECKSUM: downloading 150 MB at every start is slow, and
makes runs irreproducible if the source changes. The checksum is not hard-coded
-- there is no authoritative value for it -- so the first sight of the file
records it in a sidecar file (<name>.sha256) and later starts verify against
that. An unexpected change is then reported rather than served silently.

TWO WAYS TO THE SAME CACHE, decided by PRODUCER_CORPUS_BUCKET:

  bucket set       the key is an S3 OBJECT KEY, fetched with boto3 when the
                   file is not in the cache yet (or when force is asked).
  bucket not set   the cache and only the cache: the file is placed by hand.

The bucket name carries an AWS account number: it lives in .env or in the
container's environment, never in a versioned file.

WHY THE CREDENTIALS ARE NOT READ HERE. boto3 finds them by itself -- the
profile named by AWS_PROFILE, or AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY and
AWS_DEFAULT_REGION -- so this module never names them, never logs them, and
cannot put one in an error message. A secret this file does not touch is a
secret it cannot leak.
"""
from __future__ import annotations

import hashlib
import io
import logging
import os
from pathlib import Path

# The public interface of this module: what app.py and the tests use.
__all__ = ["CHUNK", "download_s3", "fetch_csv", "sha256_of"]

log = logging.getLogger(__name__)

# Read and hashed by blocks of this size, so a 150 MB file is never held whole.
CHUNK = 1 << 20          # 1 MiB


def sha256_of(path: Path) -> str:
    """The SHA-256 of a file, as 64 hexadecimal characters, read by CHUNK.

    Lot: B32-L1.
    Competency: B32-C2.
    Covers: B32-EI2-06.
    """
    h = hashlib.sha256()
    with io.open(path, "rb") as fh:
        for block in iter(lambda: fh.read(CHUNK), b""):
            h.update(block)
    return h.hexdigest()


def fetch_csv(url: str, dest_dir: Path, force: bool = False) -> Path:
    """The CSV in the cache: downloaded from S3 if needed, checksum verified.

    `url` is the S3 object key (or a file name, without a bucket); the cached
    file takes its last segment as name. `force` downloads again even when
    the file is cached, and only with a bucket. Returns the local path, and
    logs which of the two ways was taken.

    Lot: B32-L1.
    Competency: B32-C2.
    Covers: B32-EC4-08A, B32-EI2-06.
    """
    dest_dir.mkdir(parents=True, exist_ok=True)
    target = dest_dir / url.rsplit("/", 1)[-1]
    sidecar = target.with_suffix(target.suffix + ".sha256")

    # NO URL: the http path of ml4fd.fetch is not kept, the corpus is in a
    # bucket or placed by hand. Refused here rather than read as a file name.
    if "://" in url:
        raise ValueError("%r is a URL: give an S3 object key or a file name "
                         "in the cache instead." % url)
    bucket = os.environ.get("PRODUCER_CORPUS_BUCKET", "").strip()
    is_key = bool(bucket)
    cache_only = not is_key
    # WITHOUT A BUCKET, THE CACHE AND ONLY THE CACHE: a missing file is
    # reported with the remedy. force is ignored, there is nowhere to
    # download from.
    if cache_only and not target.is_file():
        raise FileNotFoundError(
            "%r is not in the cache (%s) and no bucket is declared. Either "
            "set PRODUCER_CORPUS_BUCKET, with AWS credentials available to "
            "boto3, or place the file there by hand." % (url, target))

    # IN THE CACHE: verified against the recorded checksum, or the checksum
    # recorded if this is the first time the file is seen.
    if target.is_file() and (cache_only or not force):
        digest = sha256_of(target)
        log.info("cache hit: %s (%d bytes, sha256=%s)",
                 target, target.stat().st_size, digest)
        if sidecar.is_file():
            expected = sidecar.read_text(encoding="utf-8").split()[0]
            if digest != expected:
                raise ValueError(
                    "the cached file no longer matches its recorded checksum.\n"
                    "  recorded: %s\n  measured: %s\n"
                    "Delete %s to download it again." % (expected, digest, target)
                )
            log.info("checksum matches the recorded value")
        else:
            sidecar.write_text(digest + "  " + target.name + "\n", encoding="utf-8")
            log.info("checksum recorded in %s", sidecar.name)
        return target

    # NOT IN THE CACHE (or force): downloaded to a .part file and renamed once
    # complete, so an interrupted transfer never leaves a truncated file that
    # looks like a valid cache.
    part = target.with_suffix(target.suffix + ".part")
    announced, written = download_s3(bucket, url, part)
    if announced and written != announced:
        part.unlink(missing_ok=True)
        raise IOError("truncated transfer: %d bytes received, %d announced"
                      % (written, announced))
    os.replace(part, target)

    digest = sha256_of(target)
    sidecar.write_text(digest + "  " + target.name + "\n", encoding="utf-8")
    log.info("downloaded: %s (%d bytes, sha256=%s)", target, written, digest)
    return target


def download_s3(bucket: str, key: str, part: Path) -> tuple[int, int]:
    """Download one S3 object to `part`. Returns (announced, written) sizes.

    head_object FIRST, so the announced size is known before a byte is read
    and fetch_csv can detect a truncated transfer.

    THE ERROR IS TRANSLATED, because boto3's own is unhelpful here: a wrong key
    and a missing object both surface as a ClientError with a code, and an
    operator reading "An error occurred (403)" cannot tell a typo in the key
    from a credential that expired. A failed download leaves no .part file.

    Exported so the tests can replace it with a fake: they never reach S3.

    Lot: B32-L1.
    Competency: B32-C2.
    Covers: B32-EC4-08A.
    """
    try:
        import boto3
        from botocore.exceptions import BotoCoreError, ClientError
    except ImportError as problem:          # pragma: no cover
        raise RuntimeError(
            "boto3 is needed to read s3://%s/%s and is not installed. It is "
            "declared in requirements.txt; install it or rebuild the image, "
            "or place the file in the cache by hand."
            % (bucket, key)) from problem

    client = boto3.client("s3")
    log.info("downloading s3://%s/%s", bucket, key)
    try:
        head = client.head_object(Bucket=bucket, Key=key)
        announced = int(head.get("ContentLength") or 0)
        written = 0

        def progress(chunk: int) -> None:
            nonlocal written
            before = written
            written += chunk
            if written >> 25 != before >> 25:       # every 32 MiB
                log.info("  %d MiB received", written >> 20)

        with io.open(part, "wb") as fh:
            client.download_fileobj(bucket, key, fh, Callback=progress)
    except ClientError as problem:
        part.unlink(missing_ok=True)
        code = problem.response.get("Error", {}).get("Code", "?")
        raise IOError(
            "s3://%s/%s refused with %s. 404 or NoSuchKey: the key is wrong "
            "or the object is elsewhere. 403 or AccessDenied: the credentials "
            "(AWS_PROFILE or AWS_* variables) are wrong, expired, or lack "
            "s3:GetObject on this object. The bucket comes from "
            "PRODUCER_CORPUS_BUCKET."
            % (bucket, key, code)) from problem
    except BotoCoreError as problem:
        part.unlink(missing_ok=True)
        raise IOError("s3://%s/%s unreachable: %s" % (bucket, key, problem)
                      ) from problem
    return announced, written
