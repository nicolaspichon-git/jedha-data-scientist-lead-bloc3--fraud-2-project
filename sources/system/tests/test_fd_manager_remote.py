"""fd-manager on the instance (B32-L5L): -Target scw, one door to docker
compose, the tasks allowed there, deploy and tunnel, and the rule of a single
scheduler.

Block: B32.
Lot: B32-L5L.
Competency: B32-C5.
Covers: B32-EC0-02.

Read from fd-manager.ps1 as text: PowerShell is not run by the tests. The
quoting of a remote argument, which is where such a layer usually breaks, is
re-implemented below from the script's own pattern and exercised on the
arguments the tasks actually pass.
"""
from __future__ import annotations

import base64
import re
import shlex
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
TEXT = (ROOT / "fd-manager.ps1").read_text(encoding="utf-8").replace("\r\n", "\n")


def _function(name: str) -> str:
    start = TEXT.index("function %s {" % name)
    return TEXT[start:TEXT.index("\n}\n", start) + 2]


def _branch(name: str) -> str:
    start = TEXT.index("\n    '%s' {" % name)
    following = re.search(r"\n    '[a-z-]+' \{", TEXT[start + 10:])
    return TEXT[start:start + 10 + following.start()] if following else TEXT[start:]


def _remote_tasks() -> set[str]:
    block = re.search(r"\$RemoteTasks = @\((.*?)\)", TEXT, re.S).group(1)
    return set(re.findall(r"'([a-z-]+)'", block))


# --- one door ----------------------------------------------------------------------

def test_the_target_is_a_closed_list_defaulting_to_the_pc():
    assert re.search(r"\[ValidateSet\('pc', 'scw'\)\]\s*\[string\]\$Target = 'pc'", TEXT)


def test_every_compose_call_goes_through_invoke_compose():
    """A task that called docker compose directly would act on the PC's
    stack even with -Target scw. Two exceptions, both meant to be local:
    the door itself, and the check of the PC's own scheduler."""
    direct = [line.strip() for line in TEXT.splitlines()
              if re.search(r"(?<!&)& docker compose", line)]
    assert direct == ["& docker compose @args",
                      "$id = @(& docker compose ps -q airflow-scheduler 2>$null) -join ''"]
    assert TEXT.count("Invoke-Compose ") > 60


def test_on_the_instance_compose_reads_the_production_file_in_its_directory():
    door = _function("Invoke-Compose")
    assert "'compose', '-f', 'compose.prod.yml'" in door
    assert "'cd ' + $RemoteDir" in door
    assert "$RemoteDir    = '/opt/aia-fraud-2'" in TEXT


def test_the_remote_line_travels_in_base64_without_a_double_quote():
    """Windows PowerShell eats the double quotes of native arguments."""
    remote = _function("Invoke-Remote")
    assert "ToBase64String" in remote
    call = [line for line in remote.splitlines() if "& ssh" in line][0]
    assert call.strip() == '& ssh @sshArgs $RemoteHost "bash <(echo $b64 | base64 -d)"'


def _shell_word(word: str) -> str:
    """ConvertTo-ShellWord, as the script writes it."""
    function = _function("ConvertTo-ShellWord")
    safe = re.search(r"-match '(\^\[[^']+\]\+\$)'", function).group(1)
    assert "\"'\" + ($Word -replace \"'\", \"'\\''\") + \"'\"" in function
    if re.match(safe, word):
        return word
    return "'" + word.replace("'", "'\\''") + "'"


@pytest.mark.parametrize("words", [
    ["exec", "-T", "airflow-scheduler", "bash", "-c",
     'airflow dags trigger dag_train --conf $(cat /opt/project/.local_cache/train-conf.json)'],
    ["exec", "-T", "airflow-scheduler", "python3", "/opt/project/tools/daily_report.py",
     "--date", "2026-12-22"],
    ["logs", "--tail", "200", "--follow", "proxy"],
    ["exec", "-T", "x", "echo", "it's $HOME and \"quoted\""],
])
def test_the_remote_shell_receives_exactly_the_arguments_given(words):
    line = " ".join(_shell_word(w) for w in words)
    assert shlex.split(line) == words
    # and the line survives its trip through base64, quote-free
    encoded = base64.b64encode(line.encode()).decode()
    assert '"' not in encoded and " " not in encoded
    assert base64.b64decode(encoded).decode() == line


def test_a_following_log_gets_a_terminal():
    door = _function("Invoke-Compose")
    assert "-contains '--follow'" in door and "-Tty:$tty" in door


# --- what may run on the instance ----------------------------------------------

def test_the_instance_accepts_the_operation_and_cut_over_tasks_only():
    assert _remote_tasks() == {
        "up", "down", "status", "logs", "realtime", "ingest", "train", "report",
        "health", "alerts", "abandoned", "tasklog", "storage", "replay",
        "forget", "set-aside", "purge", "digests", "compare-recipes"}


@pytest.mark.parametrize("task", ["load", "init", "reset", "cleanup", "publish",
                                  "mlflow-reset", "mlflow-migrate", "airflow-user",
                                  "release", "rollback",
                                  "dag-test", "setup", "lock", "terraform"])
def test_tasks_that_must_never_reach_the_instance_are_refused(task):
    assert task not in _remote_tasks()



def test_the_comparison_runs_where_the_models_were_trained():
    """A model trained on the instance is not on the PC. Without a candidate,
    the task lists the versions instead of asking for a folder name nobody can
    see; and a comparison the tool refused does not end as a success."""
    branch = _branch("compare-recipes")
    assert "Invoke-Compose exec -T airflow-scheduler" in branch
    assert "FROM fd_datasets" in branch and "model_version" in branch
    assert 'throw "compare-recipes : code' in branch


def test_the_refusal_happens_before_any_task_and_checks_ssh():
    guard = TEXT[TEXT.index("if ($Remote) {\n    if ($Task -notin $RemoteTasks)"):
                 TEXT.index("switch ($Task) {")]
    assert "exit 1" in guard and "Assert-Ssh" in guard


def test_a_conf_file_is_copied_where_the_instances_container_reads_it():
    conf = _function("Write-ConfFile")
    assert "if ($Remote)" in conf
    assert "$RemoteVolume + '/local_cache/' + $Name" in conf
    assert "return '/opt/project/.local_cache/' + $Name" in conf


def test_the_proxy_can_be_named_to_logs():
    block = re.search(r"\[ValidateSet\(([^)]*)\)\]\s*\[string\]\$Service", TEXT).group(1)
    assert "'proxy'" in block


# --- never two schedulers --------------------------------------------------------

def test_starting_the_instances_scheduler_requires_the_pcs_stopped():
    up = _branch("up")
    remote = up[up.index("if ($Remote) {"):up.index("return")]
    assert "$services -contains 'airflow-scheduler') { Assert-SingleScheduler }" in remote
    guard = _function("Assert-SingleScheduler")
    assert "& docker compose ps -q airflow-scheduler" in guard


def test_starting_the_pcs_stack_or_stream_checks_the_instance():
    up = _branch("up")
    local = up[up.index("return", up.index("if ($Remote) {")):]
    assert "Assert-SingleScheduler" in local
    start = _branch("realtime")
    start = start[start.index("if ($Start) {"):]
    assert start.index("Assert-SingleScheduler") < start.index("unpause")


def test_the_line_that_asks_the_instance_is_a_bash_line():
    """From 16 to 22 December it read "cd /opt/aia-fraud-2 &Invoke-Compose ...":
    a replacement meant for PowerShell had reached inside the bash string. The
    instance answered 127, taken for "cannot be asked", and the guard against a
    second scheduler let the PC's start with a mere warning."""
    guard = _function("Assert-SingleScheduler")
    assert ("' && docker compose -f compose.prod.yml ps -q airflow-scheduler')"
            in guard)
    assert "&Invoke-Compose" not in TEXT


def test_an_instance_that_cannot_be_asked_is_said_not_taken_as_a_yes():
    guard = _function("Assert-SingleScheduler")
    assert "-Batch" in guard
    assert "verifiez vous-meme" in guard


def test_mlflow_starts_on_the_instance_only_once_its_registry_is_copied():
    up = _branch("up")
    assert "$services -contains 'mlflow') { Assert-MlflowMigrated }" in up
    probe = _function("Assert-MlflowMigrated")
    assert "to_regclass(''public.experiments'')" in probe
    assert "mlflow-migrate" in probe


def test_remote_up_builds_nothing():
    up = _branch("up")
    remote = up[up.index("if ($Remote) {"):up.index("return")]
    assert "Invoke-Compose up -d --remove-orphans @services" in remote
    assert "--build" not in remote


# --- deploy and tunnel ------------------------------------------------------------

def test_deploy_copies_what_the_instance_needs_and_starts_nothing():
    deploy = _branch("deploy")
    for src in ("compose.prod.yml", "proxy/Caddyfile", "sql/initdb/010_databases.sh",
                "secrets/$cert", ".env.prod"):
        assert "src = '%s'" % src in deploy or 'src = "%s"' % src in deploy, src
    assert 'dst = "$RemoteDir/.env"' in deploy
    assert "Invoke-Compose pull" in deploy
    code = "\n".join(line for line in deploy.splitlines()
                     if not line.strip().startswith(("#", "Write-Host")))
    assert " up " not in code and "restart" not in code


def test_deploy_sets_the_rights_learnt_on_16_december():
    deploy = _branch("deploy")
    assert "chmod 600 .env && chmod 711 secrets && chmod 644 secrets/$cert" in deploy
    assert "dashboard_users" in deploy


def test_the_tunnel_avoids_the_pcs_own_ports():
    tunnel = _branch("tunnel")
    assert "-L 18081:127.0.0.1:8081 -L 18001:127.0.0.1:8001" in tunnel


def test_ssh_never_waits_for_a_question():
    """The hang of 16 December: `status -Target scw` never ended, ssh waiting
    for a passphrase whose prompt nobody saw. Batch mode everywhere: the key
    comes from the agent, or ssh fails at once and the message says why."""
    assert "$sshArgs = @('-o', 'BatchMode=yes', '-o', $timeout)" in _function("Invoke-Remote")
    assert "& ssh -n -o BatchMode=yes -o ConnectTimeout=10 $RemoteHost true" in _function("Assert-Ssh")
    assert "ssh-add" in _function("Assert-Ssh")
    for line in TEXT.splitlines():
        if "& scp " in line:
            assert "-o BatchMode=yes" in line, line


def test_without_a_terminal_ssh_leaves_the_console_alone():
    assert "@('-T', '-n')" in _function("Invoke-Remote")


def test_status_always_ends_with_a_verdict():
    """16 December: the output stopped on the logs of a service never started,
    and read as frozen."""
    status = _branch("status")
    assert "service(s) sur {1} tournent" in status


def test_status_counts_a_service_only_when_healthy():
    """17 December: MLflow, killed every eleven seconds, was counted as
    running -- a restarting container exists most of the time."""
    status = _branch("status")
    assert "ps -a --format '{{.Service}}|{{.State}}|{{.Health}}'" in status
    assert "$r.state -eq 'running'" in status
    assert "($r.health -in @('', 'healthy'))" in status
    assert "ps -q $svc" not in status


def test_empty_arguments_are_dropped_as_powershell_drops_them_locally():
    """17 December: `health -Target scw` sent '' to ops_check.py, which
    refused it. Locally, Windows PowerShell never passes an empty argument to
    a native command; the instance must see the same words."""
    door = _function("Invoke-Compose")
    assert "Where-Object { $null -ne $_ -and \"$_\" -ne '' }" in door
    assert "+ $kept" in door
