"""Copy the MLflow artifacts of the stack into the bucket (B32-L5I).

Block: B32.
Lot: B32-L5I.
Competency: B32-C2.
Covers: B32-EI2-05.

Run in the MLflow container, which holds the artifacts (/mlruns/artifacts, the
mlruns volume) and boto3 -- the only image with it, the one MLflow itself needs
to serve artifacts from a bucket:

    python /opt/tools/mlflow_artifacts_push.py s3://<bucket>

or through `.\\fd-manager.ps1 mlflow-migrate s3://<bucket>`.

Why a copy of the tree is enough. The server runs with --serve-artifacts and
--default-artifact-root mlflow-artifacts:/ : every run records its artifacts
as mlflow-artifacts:/<experiment>/<run>/artifacts, a path RELATIVE to
--artifacts-destination. Moving the destination from /mlruns/artifacts to
s3://<bucket>/mlflow-artifacts therefore rewrites no row of the registry,
provided the tree is copied as it is.

Replayable: a file the bucket holds with the same size is not sent again. The
keys are the system's (AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY), the endpoint
MLFLOW_S3_ENDPOINT_URL -- the variables the server itself reads.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

__all__ = ["main"]

# Internal, read by the unit tests, not exported:
#   _SOURCE, _bucket_of, _key_for

# --- local constants ---------------------------------------------------------

_SOURCE = Path("/mlruns/artifacts")
_PREFIX = "mlflow-artifacts"


def _bucket_of(root: str) -> str:
    """s3://<bucket> -> <bucket>. Anything else is refused, not guessed."""
    text = (root or "").strip().rstrip("/")
    if not text.startswith("s3://") or "/" in text[len("s3://"):] or text == "s3://":
        raise SystemExit("racine attendue : s3://<bucket> (recu : %r)" % root)
    return text[len("s3://"):]


def _key_for(path: Path, source: Path = _SOURCE) -> str:
    """The object key of one artifact: the tree under /mlruns/artifacts,
    unchanged, under mlflow-artifacts/."""
    return "%s/%s" % (_PREFIX, path.relative_to(source).as_posix())


def main(argv) -> int:
    if len(argv) != 2:
        raise SystemExit("usage : mlflow_artifacts_push.py s3://<bucket>")
    bucket = _bucket_of(argv[1])
    endpoint = os.environ.get("MLFLOW_S3_ENDPOINT_URL", "")
    if not endpoint:
        raise SystemExit("MLFLOW_S3_ENDPOINT_URL est vide : le serveur ne saurait pas "
                         "non plus joindre le bucket.")
    if not _SOURCE.is_dir():
        print("aucun artefact sous %s : rien a copier" % _SOURCE)
        return 0

    import boto3

    s3 = boto3.client("s3", endpoint_url=endpoint,
                      region_name=os.environ.get("AWS_DEFAULT_REGION") or None)
    sent = kept = 0
    for path in sorted(p for p in _SOURCE.rglob("*") if p.is_file()):
        key = _key_for(path)
        try:
            if s3.head_object(Bucket=bucket, Key=key)["ContentLength"] == path.stat().st_size:
                kept += 1
                continue
        except s3.exceptions.ClientError:
            pass                                  # absent: sent below
        s3.upload_file(str(path), bucket, key)
        sent += 1
    print("  %s -> s3://%s/%s : %d envoye(s), %d deja present(s)"
          % (_SOURCE, bucket, _PREFIX, sent, kept))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
