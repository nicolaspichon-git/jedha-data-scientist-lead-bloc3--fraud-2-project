"""The Scaleway CLI of fd-producer.ps1 when its Windows binary cannot run.

Block: B32.
Lot: B32-L5H.
Competency: B32-C2.

Smart App Control blocked scaleway-cli.exe on 21 December 2026. Assert-Scw then
runs the pinned official image, the operator's profile mounted read-only, and
`deploy` logs docker into the registry itself, the secret key through a pipe.
"""
from __future__ import annotations

import re
from pathlib import Path

SCRIPT = (Path(__file__).resolve().parents[1] / "fd-producer.ps1").read_text(encoding="utf-8")


def _function(name: str) -> str:
    start = SCRIPT.index(f"function {name} {{")
    return SCRIPT[start:SCRIPT.index("\nfunction ", start + 1)]


def test_the_image_is_pinned():
    assert re.search(r"\$ScwImage\s*= 'scaleway/cli:v\d+\.\d+\.\d+'", SCRIPT)


def test_a_blocked_binary_falls_back_to_the_container():
    body = _function("Assert-Scw")
    assert "catch" in body, "a blocked binary throws instead of failing"
    assert "/scw/config.yaml:ro" in body
    assert "SCW_CONFIG_PATH=/scw/config.yaml" in body
    assert "$script:ScwInContainer = $true" in body


def test_the_registry_login_never_shows_the_secret_key():
    assert "config get secret-key" in SCRIPT
    assert "--password-stdin" in SCRIPT
    assert "registry login region=$Region" in SCRIPT, "the native CLI keeps its own login"


def test_a_push_is_retried_once():
    """The registry timed out on 21 December 2026: one retry after 10 s."""
    assert SCRIPT.count("& docker push $remote") == 2
    assert "Start-Sleep -Seconds 10" in SCRIPT


def test_the_script_reads_nothing_outside_the_producer():
    """The producer works when its repository is cloned alone."""
    assert "..\\" not in SCRIPT and "../" not in SCRIPT


def test_run_keeps_the_access_key_out_of_the_container():
    """run passes .env whole: the key, there for cloud-status, is emptied."""
    assert "'-e', 'PRODUCER_AUTH_TOKEN='" in SCRIPT


def test_a_plain_deploy_ends_a_load_test():
    """The factor is always sent, and is 1 unless asked for (B32-L4E)."""
    assert re.search(r"\[int\]\$LoadFactor = 1,", SCRIPT)
    assert '"environment-variables.PRODUCER_LOAD_FACTOR=$LoadFactor"' in SCRIPT
