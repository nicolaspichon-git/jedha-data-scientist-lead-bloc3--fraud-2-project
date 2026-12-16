"""The MLflow server image: no code, no secret, not root, same version as its client.

Block: B3.
Lot: B32-L5H.
Competency: B32-C1, B32-C4.
Covers: B32-EC4-06.

Read from the files, as tests/test_dashboard_service.py reads the dashboard's:
Docker is not available where the tests run.
"""
from __future__ import annotations

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOCKERFILE = ROOT / "mlflow" / "Dockerfile.local"


def _instructions() -> list[str]:
    """The Dockerfile without its comments and blank lines."""
    return [line.strip() for line in DOCKERFILE.read_text(encoding="utf-8").splitlines()
            if line.strip() and not line.strip().startswith("#")]


def _pin(path: Path) -> str | None:
    for line in path.read_text(encoding="utf-8").splitlines():
        found = re.match(r"\s*mlflow\s*==\s*([0-9][0-9.]*)", line)
        if found:
            return found.group(1)
    return None


def test_the_image_copies_nothing_but_its_requirements():
    """A `COPY . .` would one day carry a .env into the image and the registry."""
    copies = [line for line in _instructions() if line.upper().startswith("COPY")]
    assert copies == ["COPY requirements.txt /tmp/requirements.txt"]


def test_no_secret_is_baked_into_the_image():
    """The backend store holds a password: it comes from the runtime environment."""
    for line in _instructions():
        if line.upper().startswith(("ENV", "ARG")):
            assert not re.search(r"BACKEND_STORE_URI|PASSWORD|SECRET|ACCESS_KEY",
                                 line), line


def test_the_server_does_not_run_as_root():
    users = [line.split()[1] for line in _instructions()
             if line.upper().startswith("USER ")]
    assert users and users[-1] not in ("root", "0")


def _command() -> str:
    """The server's CMD -- the last one, in exec form. The HEALTHCHECK's own
    continuation line also starts with CMD, which is why the form is checked."""
    commands = [line for line in _instructions() if line.startswith("CMD [")]
    assert commands, "no CMD in exec form"
    return commands[-1]


def test_the_server_accepts_only_the_hosts_it_is_reached_by():
    command = _command()
    assert "--allowed-hosts" in command
    assert '--allowed-hosts \\"*\\"' not in command
    assert "mlflow:5000" in command


def test_the_server_is_pid_1_and_proxies_the_artifacts():
    command = _command()
    assert command.startswith('CMD ["sh", "-c", "exec mlflow server')
    assert "--serve-artifacts" in command


def test_client_and_server_use_the_same_mlflow():
    server = _pin(ROOT / "mlflow" / "requirements.txt")
    client = _pin(ROOT / "airflow" / "requirements.txt")
    assert server is not None and server == client
