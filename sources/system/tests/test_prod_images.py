"""The production images (B32-L5H): the code inside, the lock, nothing secret.

Each directory's DEFAULT Dockerfile is the production image; the development
one is Dockerfile.local, built by docker-compose.yml.

Block: B32.
Lot: B32-L5H.
Competency: B32-C5.
Covers: B32-EI2-06, B32-EC0-02.

Read from the Dockerfiles, the .dockerignore and fd-manager.ps1: docker is
not run by the tests. What is checked is what an image must never miss (the
code it was tested with, the versions of the lock) and never carry (.env,
secrets/, runtime/), and what `publish` must do before anything leaves the PC.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
IMAGES = ("airflow", "mlflow", "dashboard")


def _dockerfile(image: str) -> str:
    return (ROOT / image / "Dockerfile").read_text(encoding="utf-8")


def _instructions(image: str) -> list[str]:
    return [line.strip() for line in _dockerfile(image).splitlines()
            if line.strip() and not line.lstrip().startswith("#")]


def _ignore() -> list[str]:
    return [line.strip() for line in
            (ROOT / ".dockerignore").read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.startswith("#")]


@pytest.mark.parametrize("image", IMAGES)
def test_each_image_installs_its_lock_and_not_its_declaration(image):
    code = "\n".join(_instructions(image))
    assert "COPY %s/requirements.lock /tmp/requirements.lock" % image in code
    assert "-r /tmp/requirements.lock" in code
    # The lock is the resolution: installed as it is, never solved again (the
    # Airflow base image carries a provider that a new resolution rejects).
    assert "--no-deps -r /tmp/requirements.lock" in code
    assert "requirements.txt" not in code


@pytest.mark.parametrize("image", IMAGES)
def test_no_image_copies_a_secret_or_the_runtime(image):
    copies = [line for line in _instructions(image) if line.startswith("COPY")]
    for line in copies:
        for forbidden in (".env", "secrets", "runtime", ".local_cache", "COPY . "):
            assert forbidden not in line, line


def test_the_context_is_an_allow_list():
    """Whatever is not named never reaches a build: the file nobody thought of
    included."""
    lines = _ignore()
    assert lines[0] == "*"
    allowed = {line[1:] for line in lines if line.startswith("!")}
    for never in (".env", "secrets/", "runtime/", ".local_cache/", "docs/", "tests/"):
        assert never not in allowed, never


def test_every_copied_path_is_allowed_by_the_context():
    allowed = [line[1:].rstrip("/") for line in _ignore() if line.startswith("!")]
    for image in IMAGES:
        for line in _instructions(image):
            if not line.startswith("COPY"):
                continue
            source = [w for w in line.split()[1:] if not w.startswith("--")][0]
            assert any(source == a or source.startswith(a + "/") or a.startswith(source)
                       for a in allowed), (image, source)


def test_the_airflow_image_carries_the_code_where_development_mounts_it():
    code = "\n".join(_instructions("airflow"))
    for target in ("/opt/airflow/dags", "/opt/project/fraud", "/opt/project/sql",
                   "/opt/project/tools", "/opt/project/governance.yml"):
        assert target in code, target
    assert "PYTHONPATH=/opt/project" in code


def test_the_dashboard_carries_only_what_it_imports_and_runs_unprivileged():
    code = "\n".join(_instructions("dashboard"))
    copied = re.findall(r"^COPY (?:--\S+ )*(\S+)", code, re.M)
    assert set(copied) == {"dashboard/requirements.lock", "dashboard", "fraud", "sql",
                           "governance.yml"}
    users = re.findall(r"^USER\s+(\S+)", code, re.M)
    assert users and users[-1] not in ("root", "0")


def test_the_mlflow_server_is_the_development_one():
    """Same command: a server that behaves otherwise in production is a defect
    found on the day of the cut-over."""
    dev = [line for line in (ROOT / "mlflow" / "Dockerfile.local").read_text(encoding="utf-8").splitlines() if line.startswith("CMD")]
    prod = [line for line in _dockerfile("mlflow").splitlines() if line.startswith("CMD")]
    assert dev == prod


# --- publish ------------------------------------------------------------------------

def _publish() -> str:
    text = (ROOT / "fd-manager.ps1").read_text(encoding="utf-8")
    start = text.index("    'publish' {")
    return text[start:text.index("\n    '", start + 10)]


def test_publish_builds_after_the_tests_and_the_commit_check():
    block = _publish()
    first = [line.strip() for line in block.splitlines()[1:] if line.strip()][0]
    assert first == "Assert-Publishable"
    assert block.index("Get-Revision") < block.index("docker build")


def test_publish_tags_the_three_images_alike_for_the_instance():
    block = _publish()
    assert "foreach ($image in @('airflow', 'mlflow', 'dashboard'))" in block
    assert "--platform linux/amd64" in block
    assert '--label "org.opencontainers.image.revision=$revision"' in block
    assert '$file = "$image/Dockerfile"' in block
    assert "rg.fr-par.scw.cloud/aia-fraud-2" in block


def test_an_uncommitted_change_is_refused_unless_said():
    text = (ROOT / "fd-manager.ps1").read_text(encoding="utf-8")
    revision = text[text.index("function Get-Revision {"):]
    revision = revision[:revision.index("\nfunction ")]
    assert "status --porcelain -- @paths" in revision
    assert "if (-not $AllowDirty)" in revision
    assert '"$sha-dirty"' in revision
    assert "[switch]$AllowDirty" in text


@pytest.mark.parametrize("image", IMAGES)
def test_the_default_dockerfile_is_production_and_compose_builds_the_local_one(image):
    """The default is production: a bare `docker build -f <dir>/Dockerfile` makes
    what the instance runs, and development names its own file."""
    assert (ROOT / image / "Dockerfile.local").is_file()
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "context: ./%s\n" % image in compose.replace("\r\n", "\n")
    assert compose.count("dockerfile: Dockerfile.local") == 3
    assert "Dockerfile.prod" not in compose

