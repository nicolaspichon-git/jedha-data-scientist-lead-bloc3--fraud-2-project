"""One command from a commit to a verified deployment (tools/release.py).

Block: B32.
Lot: B32-L5H.
Competency: B32-C2, B32-C5.

The instance is played by _World: it answers the bash lines the tool sends, and
keeps what was done, in order. What is held: the decision (which services,
init, pause), the order of the steps, what a failure leaves behind and says,
and that nothing at all happens without --apply.
"""
from __future__ import annotations

import base64
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tools"))

import release as tool  # noqa: E402

OLD, NEW = "20261221-2031-bb282c7", "20261222-1530-ac714c6"
SECRET = "POSTGRES_PASSWORD=ne-doit-jamais-sortir"


# --- the decision -------------------------------------------------------------------

def _decide(*files, force=False):
    return tool._decide({"airflow": list(files), "mlflow": list(files),
                         "dashboard": list(files)}, force)


def test_a_change_of_the_dashboard_alone_leaves_the_stream_running():
    plan = _decide("fraud/dashboard.py", "dashboard/pages/operations.py",
                   "sql/dashboard/run_history.sql", "tests/test_dashboard.py")
    assert plan.services == ("dashboard",)
    assert not plan.pause and not plan.init and not plan.full


def test_shared_code_restarts_airflow_and_the_dashboard():
    plan = _decide("fraud/health.py")
    assert plan.services == ("airflow-scheduler", "airflow-webserver", "dashboard")
    assert plan.pause and not plan.init


def test_a_schema_change_runs_init_with_the_stream_paused():
    plan = _decide("sql/ddl/050_pipeline_runs.sql")
    assert plan.init and plan.pause
    assert set(tool._AIRFLOW + ("dashboard",)) <= set(plan.services)
    assert "mlflow" not in plan.services


@pytest.mark.parametrize("path", ["compose.prod.yml", "proxy/Caddyfile",
                                  "airflow/requirements.lock"])
def test_the_configuration_and_airflow_itself_concern_every_service(path):
    plan = _decide(path)
    assert plan.full and plan.services == tool._SERVICES
    assert plan.proxy == path.startswith("proxy/")


def test_documents_tests_and_local_files_deploy_nothing():
    plan = _decide("README.md", "docs/d1.md", "tests/test_x.py", "fd-manager.ps1",
                   "dashboard/README.md", "airflow/Dockerfile.local",
                   "tools/release.py")
    assert plan.empty


def test_an_unknown_running_commit_redeploys_everything():
    plan = tool._decide({"airflow": None, "mlflow": [], "dashboard": []})
    assert plan.full and plan.init and plan.pause


def test_the_schema_is_judged_from_the_oldest_service():
    """A dashboard released alone leaves the scheduler older: a schema change
    between the two must still be seen."""
    plan = tool._decide({"airflow": ["sql/ddl/010_x.sql"], "mlflow": [],
                         "dashboard": []})
    assert plan.init


def test_the_commit_is_read_in_the_tag_and_a_dirty_one_is_unknown():
    image = "rg.fr-par.scw.cloud/aia-fraud-2/aia-fraud-2-airflow:"
    assert tool._commit_of(image + OLD) == "bb282c7"
    assert tool._commit_of(image + OLD + "-dirty") is None
    assert tool._commit_of("postgres:16") is None and tool._commit_of("") is None


def test_the_tag_is_replaced_and_nothing_else():
    text = "A=1\nFRAUD_IMAGE_TAG=%s\n%s\n" % (OLD, SECRET)
    assert tool._with_tag(text, NEW) == text.replace(OLD, NEW)
    for bad in ("A=1\n", text + "FRAUD_IMAGE_TAG=x\n"):
        with pytest.raises(tool._Refused):
            tool._with_tag(bad, NEW)
    with pytest.raises(tool._Refused):
        tool._with_tag(text, "latest")


def test_what_each_image_holds_is_what_its_dockerfile_copies():
    for image, held in tool._CONTENT.items():
        for line in (ROOT / image / "Dockerfile").read_text("utf-8").splitlines():
            if line.startswith("COPY "):
                source = [w for w in line.split()[1:] if not w.startswith("--")][0]
                assert tool._under(source, held) or tool._under(source + "/", held), (
                    image, source)


# --- a whole deployment -------------------------------------------------------------

class _World(tool.World):
    def __init__(self, changed="fraud/health.py", fail=None, busy="",
                 active="dag_ingest\ndag_watch\ndag_daily", states="success",
                 journal=""):
        self.host, self.done, self.said, self.now = "fd-scw", [], [], 0.0
        self.env = "X=1\nFRAUD_IMAGE_TAG=%s\n%s\n" % (OLD, SECRET)
        self.tag, self.journal = None, journal
        self.changed, self.fail, self.busy = changed, fail, busy
        self.active, self.states = active, states

    def say(self, text=""):
        self.said.append(text)

    def sleep(self, seconds):
        self.now += seconds

    def clock(self):
        return self.now

    def read_env(self):
        return self.env

    def published(self):
        return self.tag

    def write_env(self, text):
        self.env = text
        self.done.append("etiquette")

    def git(self, *args):
        return 0, "" if args[0] == "status" else self.changed + "\n"

    def manager(self, task):
        self.done.append(task)
        if task == self.fail:
            return 1
        if task == "publish":
            self.tag = NEW
        return 0

    def remote(self, line):
        def act(name):
            self.done.append(name)
            return (1, "") if name == self.fail else (0, "")
        if "{{.Image}}" in line:
            return 0, "".join("%s|reg/%s:%s\n" % (s, s, OLD) for s in tool._SERVICES)
        if "{{.Health}}" in line:
            return 0, "".join("%s|running|\n" % s for s in tool._SERVICES)
        if "NOT IN" in line:
            return 0, self.busy
        if "is_paused" in line:
            return 0, self.active
        if "count(*)" in line:
            return 0, "0\n"
        if "SELECT now()" in line:
            return 0, "2026-12-22 14:30:00+00\n"
        if "SELECT state" in line:
            return 0, self.states
        for verb in ("unpause ", "pause "):
            if "airflow dags " + verb in line:
                return act(verb + line.rsplit(" ", 1)[-1])
        if " up -d" in line:
            return act("up" + line.split(" up -d", 1)[1])
        if "restart proxy" in line:
            return act("restart proxy")
        if "list-import-errors" in line:
            return 0, "boom" if self.fail == "import" else "No data found\n"
        if "ops_check" in line:
            return 0, "INFO  [ok    ] freshness  x\n"
        if "sed -n" in line:
            return 0, OLD + "\n"
        if "printf" in line:
            self.journal += line.split("printf '%s\\n' '", 1)[1].rsplit("' >>", 1)[0] + "\n"
            return act("journal")
        if "cat " in line:
            return 0, self.journal
        if "date -u" in line:
            return 0, "2026-12-22T14:29:00Z\n"
        raise AssertionError("ligne inattendue : " + line)


def _run(world, *argv):
    code = tool.main(list(argv), world)
    text = "\n".join(world.said)
    assert "ne-doit-jamais-sortir" not in text, "a secret on the screen"
    return code, text


def test_without_apply_nothing_is_done():
    world = _World("sql/ddl/x.sql")
    code, text = _run(world, "release")
    assert code == 0 and world.done == []
    assert "init     : oui" in text and "Rien n'a ete fait" in text


def test_a_release_in_its_order():
    world = _World("sql/ddl/x.sql")
    code, text = _run(world, "release", "--apply")
    assert code == 0, text
    assert world.done == [
        "publish", "etiquette", "deploy", "pause dag_watch", "pause dag_ingest",
        "journal", "init",
        "up --no-deps airflow-scheduler airflow-webserver dashboard",
        "unpause dag_ingest", "unpause dag_watch"]
    assert "FRAUD_IMAGE_TAG=%s\n%s" % (NEW, SECRET) in world.env
    entry = json.loads(world.journal)
    assert (entry["tag"], entry["previous"], entry["init"]) == (NEW, OLD, True)


def test_the_dashboard_alone_is_released_without_touching_the_stream():
    world = _World("fraud/dashboard.py")
    assert _run(world, "release", "--apply")[0] == 0
    assert world.done == ["publish", "etiquette", "deploy", "journal",
                          "up --no-deps dashboard"]


def test_nothing_to_deploy_publishes_nothing():
    world = _World("docs/d1.md")
    code, text = _run(world, "release", "--apply")
    assert code == 0 and world.done == [] and "rien a deployer" in text


def test_a_refused_publication_changes_nothing_on_the_instance():
    world = _World(fail="publish")
    code, text = _run(world, "release", "--apply")
    assert code == 1 and world.done == ["publish"]
    assert "EN PAUSE" not in text and "rollback" not in text


@pytest.mark.parametrize("step", ["init", "import"])
def test_a_failure_after_the_pause_leaves_the_stream_paused_and_says_so(step):
    world = _World("sql/ddl/x.sql", fail=step)
    code, text = _run(world, "release", "--apply")
    assert code == 1
    assert not any(d.startswith("unpause") for d in world.done)
    assert "EN PAUSE (dag_watch, dag_ingest)" in text
    assert "realtime -Start -Target scw" in text
    assert ("rollback" in text) == (step == "import"), "only once containers changed"


def test_a_first_red_run_is_not_a_deployment_that_succeeded():
    world = _World(states="failed")
    code, text = _run(world, "release", "--apply")
    assert code == 1 and "a echoue" in text and "rollback" in text


def test_no_run_after_the_resumption_is_a_failure_too():
    world = _World(states="")
    code, text = _run(world, "release", "--apply")
    assert code == 1 and "toujours pas" in text


def test_a_stream_already_paused_stays_paused():
    world = _World(active="dag_daily")
    assert _run(world, "release", "--apply")[0] == 0
    assert not any("pause" in d for d in world.done)


def test_a_training_in_progress_is_not_cut():
    world = _World(busy="dag_train\n")
    code, text = _run(world, "release", "--apply")
    assert code == 2 and world.done == [] and "dag_train" in text
    assert _run(_World(busy="dag_train\n"), "release", "--apply", "--force")[0] == 0


# --- the way back ---------------------------------------------------------------------

def _entry(**over):
    return json.dumps({"kind": "release", "tag": NEW, "previous": OLD,
                       "services": list(tool._AIRFLOW), "init": False,
                       "full": False, **over}) + "\n"


def test_a_rollback_puts_the_previous_tag_back_without_publishing():
    world = _World(journal=_entry())
    world.env = world.env.replace(OLD, NEW)
    assert _run(world, "rollback")[0] == 0 and world.done == []
    assert _run(world, "rollback", "--apply")[0] == 0
    assert "publish" not in world.done and "init" not in world.done
    assert "FRAUD_IMAGE_TAG=" + OLD in world.env


def test_a_rollback_over_a_changed_schema_needs_force():
    world = _World(journal=_entry(init=True))
    code, text = _run(world, "rollback", "--apply")
    assert code == 2 and world.done == [] and "schema" in text
    assert _run(_World(journal=_entry(init=True)), "rollback", "--apply",
                "--force")[0] == 0


def test_a_rollback_with_no_history_is_refused():
    assert _run(_World(), "rollback", "--apply")[0] == 2


# --- the two sides agree ----------------------------------------------------------------

def test_the_remote_line_travels_in_base64_without_a_double_quote(monkeypatch):
    sent = []

    class Done:
        returncode, stdout, stderr = 0, "", ""
    monkeypatch.setattr(tool.subprocess, "run",
                        lambda args, **k: sent.append(args) or Done())
    tool.World().remote('echo "a b" $X')
    assert '"' not in sent[0][-1] and "BatchMode=yes" in sent[0]
    encoded = sent[0][-1].split("echo ", 1)[1].split(" |", 1)[0]
    assert base64.b64decode(encoded).decode() == 'echo "a b" $X'


def test_fd_manager_hands_over_and_publish_leaves_its_tag():
    manager = (ROOT / "fd-manager.ps1").read_text(encoding="utf-8")
    assert "& python tools/release.py @releaseArgs" in manager
    assert ".local_cache/last_publish.txt" in manager
    assert tool._PUBLISHED == ROOT / ".local_cache" / "last_publish.txt"
