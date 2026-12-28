"""One command from a commit to a verified deployment on the instance.

Block: B32.
Lot: B32-L5H.
Competency: B32-C2, B32-C4.

WHY. A deployment was ten commands typed in the right order (README, "Redeployer").
Each one is sound; the incidents of December came from BETWEEN them: a tag
copied under the wrong name, images published and never deployed, a schema
change that needed the stream paused. This tool holds the order, and stops at
the first failure with the state it leaves behind.

Runs on the PC, never in a container: it drives fd-manager.ps1 (publish, deploy,
init) and the instance over SSH. Python and not PowerShell because the
decisions -- which services restart, whether the schema changed, what to do
when a step fails -- are what must be tested, and pytest holds them here
(tests/test_release.py) without an instance.

What it decides, from the commit each running container was built from (the tag
says it) and the files changed since:
  - the services to restart: only those whose image content changed;
  - `init`, when sql/ddl, functions, maintenance or roles changed;
  - the pause of the stream, when Airflow restarts or `init` runs. A change of
    the dashboard alone leaves the ingestion running.

Nothing is done without --apply: the plan is printed, and that is all.

No automatic rollback. A failure after the pause leaves the stream paused and
says so: the producer keeps the transactions, so a pause loses nothing, while
undoing blindly could put old code over a new schema. `rollback` is the
operator's decision, and refuses that very case without --force.

Usage (fd-manager.ps1 release | rollback [-Apply] [-Force]):
    python tools/release.py release  [--apply] [--force]
    python tools/release.py rollback [--apply] [--force]
Exit: 0 done (or plan shown), 1 stopped, 2 refused.
"""
from __future__ import annotations

import argparse
import base64
import json
import os
import re
import shlex
import subprocess
import sys
import time
from dataclasses import dataclass, field
from pathlib import Path

__all__ = ["World", "main"]

# Internal, read by the unit tests, not exported:
#   _PUBLISHED, _AIRFLOW, _SERVICES, _CONTENT, _Refused, _commit_of, _under,
#   _decide, _with_tag

# --- local constants ---------------------------------------------------------

_ROOT = Path(__file__).resolve().parents[1]
_ENV_PROD = _ROOT / ".env.prod"
_PUBLISHED = _ROOT / ".local_cache" / "last_publish.txt"      # written by publish
_REMOTE_DIR = "/opt/aia-fraud-2"
_JOURNAL = _REMOTE_DIR + "/releases.jsonl"

_AIRFLOW = ("airflow-scheduler", "airflow-webserver")
_SERVICES = _AIRFLOW + ("mlflow", "dashboard")

# The stream first, its watch second: resumed in this order, paused in the
# reverse one, as `realtime` does -- a watch left alone announces an outage.
_STREAM_DAGS = ("dag_ingest", "dag_watch")

# What each image HOLDS (the COPY lines of its Dockerfile). A file listed in
# _NOT_AIRFLOW is copied into the Airflow image too, but only the dashboard or
# the PC reads it: restarting the scheduler for it would pause the stream for
# nothing.
_SHARED = ("fraud/", "sql/", "governance.yml")
_CONTENT = {"airflow": ("airflow/", "tools/") + _SHARED,
            "mlflow": ("mlflow/",),
            "dashboard": ("dashboard/",) + _SHARED}
_NOT_AIRFLOW = ("fraud/dashboard.py", "sql/dashboard/", "tools/release.py")
_NEVER_IN_AN_IMAGE = re.compile(r"(\.md|\.pdf|Dockerfile\.local|requirements\.txt)$")

# Copied by `deploy`, read by compose or by a container: every service.
_CONFIGURATION = ("compose.prod.yml", "proxy/", "sql/initdb/", ".dockerignore")

# A new Airflow version migrates its metadata in airflow-init, which only a
# full `up` runs.
_FULL_UP = ("airflow/requirements.lock", "airflow/Dockerfile")
_SCHEMA = ("sql/ddl/", "sql/functions/", "sql/maintenance/", "sql/roles/")

_TAG = re.compile(r"^\d{8}-\d{4}-([0-9a-f]{7,40})$")
_TAG_LINE = re.compile(r"(?m)^FRAUD_IMAGE_TAG=.*$")


class _Stop(Exception):
    """A step failed: nothing after it runs."""


class _Refused(Exception):
    """Nothing was done, and why."""


# --- the decision, on plain values ------------------------------------------------

@dataclass(frozen=True)
class _Plan:
    services: tuple[str, ...]
    init: bool = False
    full: bool = False              # `up` of the whole stack
    proxy: bool = False             # its configuration is a mounted file
    reasons: tuple[str, ...] = field(default=())

    @property
    def pause(self) -> bool:
        return self.init or bool(set(self.services) & set(_AIRFLOW))

    @property
    def empty(self) -> bool:
        return not self.services


def _commit_of(image: str) -> str | None:
    """The commit in an image reference, or None for a tag that names none
    (another registry's image, or a -dirty tag, which a commit cannot say)."""
    match = _TAG.match(image.rsplit(":", 1)[-1])
    return match.group(1) if match else None


def _under(path: str, prefixes) -> bool:
    return any(path == p or (p.endswith("/") and path.startswith(p))
               for p in prefixes)


def _decide(changed: dict[str, list[str] | None], force: bool = False) -> _Plan:
    """The plan, from the files changed since each image's running commit.

    `changed` maps airflow, mlflow and dashboard to that list, or to None when
    the running commit is unknown: everything is then assumed changed. The
    schema and the configuration are judged from the OLDEST point of view,
    Airflow's included: `init` is replayable, so running it once too often
    costs a pause, and once too few costs a broken deployment.
    """
    reasons, services = [], []
    unknown = [name for name, files in changed.items() if files is None]
    everything = {f for files in changed.values() if files for f in files}
    full = force or bool(unknown)
    if force:
        reasons.append("--force : tous les services")
    for name in unknown:
        reasons.append("%s : commit en service inconnu, tout est redeploye" % name)
    config = sorted(f for f in everything if _under(f, _CONFIGURATION))
    if config:
        full = True
        reasons.append("configuration modifiee : %s" % ", ".join(config))
    heavy = sorted(f for f in everything if _under(f, _FULL_UP))
    if heavy:
        full = True
        reasons.append("version d'Airflow ou de ses dependances : %s"
                       % ", ".join(heavy))
    schema = sorted(f for f in everything if _under(f, _SCHEMA))
    init = bool(schema) or bool(unknown)
    if schema:
        reasons.append("schema modifie, init necessaire : %s" % ", ".join(schema))
    for name, own in _CONTENT.items():
        files = [f for f in changed.get(name) or []
                 if _under(f, own) and not _NEVER_IN_AN_IMAGE.search(f)
                 and not (name == "airflow" and _under(f, _NOT_AIRFLOW))]
        if files:
            services += _AIRFLOW if name == "airflow" else (name,)
            reasons.append("%s : %d fichier(s), dont %s" % (name, len(files),
                                                           files[0]))
    if init and not full:
        # New schema, old code: every reader of the database restarts.
        services += [s for s in _AIRFLOW + ("dashboard",) if s not in services]
    if full:
        services = list(_SERVICES)
    ordered = tuple(s for s in _SERVICES if s in services)
    return _Plan(ordered, init, full, any(_under(f, ("proxy/",)) for f in config)
                 or force, tuple(reasons))


def _with_tag(text: str, tag: str) -> str:
    """.env.prod with its image tag replaced, and NOTHING ELSE touched."""
    if len(_TAG_LINE.findall(text)) != 1:
        raise _Refused("FRAUD_IMAGE_TAG doit figurer exactement une fois dans "
                       ".env.prod")
    if not _TAG.match(tag):
        raise _Refused("etiquette inattendue : %r" % tag)
    return _TAG_LINE.sub("FRAUD_IMAGE_TAG=" + tag, text)


def _last_release(journal: str) -> dict | None:
    entries = [json.loads(line) for line in journal.splitlines() if line.strip()]
    return entries[-1] if entries else None


# --- the outside world --------------------------------------------------------------

class World:
    """Everything that leaves this process, so that a test can stand in for it."""

    def __init__(self):
        self.host = os.environ.get("FD_SSH_HOST") or "fd-scw"

    def say(self, text: str = "") -> None:
        print(text, flush=True)

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)

    def clock(self) -> float:
        return time.monotonic()

    def git(self, *args: str) -> tuple[int, str]:
        done = subprocess.run(["git", "-C", str(_ROOT), *args],
                              capture_output=True, text=True, encoding="utf-8",
                              errors="replace")
        return done.returncode, done.stdout

    def manager(self, task: str) -> int:
        """A task of fd-manager.ps1, its output on the screen as usual."""
        return subprocess.run(
            ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
             str(_ROOT / "fd-manager.ps1"), task], cwd=str(_ROOT)).returncode

    def remote(self, line: str) -> tuple[int, str]:
        """One bash line on the instance, in base64 like Invoke-Remote's."""
        encoded = base64.b64encode(line.encode("utf-8")).decode("ascii")
        done = subprocess.run(
            ["ssh", "-n", "-T", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
             self.host, "bash <(echo %s | base64 -d)" % encoded],
            capture_output=True, text=True, encoding="utf-8", errors="replace")
        if done.returncode:
            self.say(done.stderr.strip()[-800:])
        return done.returncode, done.stdout

    def read_env(self) -> str:
        return _ENV_PROD.read_bytes().decode("utf-8")

    def write_env(self, text: str) -> None:
        # Bytes: no BOM and the file's own line endings, which bash reads.
        _ENV_PROD.write_bytes(text.encode("utf-8"))

    def published(self) -> str | None:
        return (_PUBLISHED.read_text(encoding="ascii").strip()
                if _PUBLISHED.is_file() else None)


# --- the steps ----------------------------------------------------------------------

class _Release:
    WAIT_RUNS_S = 180           # dag_ingest and dag_watch are cut at 2 minutes
    WAIT_HEALTHY_S = 300
    WAIT_SUCCESS_S = 300
    POLL_S = 10

    def __init__(self, world: World):
        self.w = world
        self.paused: list[str] = []     # the DAGs this run paused
        self.changing = False           # the containers are being replaced

    # small doors ....................................................................

    def _remote(self, line: str, what: str) -> str:
        code, out = self.w.remote("cd %s && %s" % (_REMOTE_DIR, line))
        if code:
            raise _Stop("%s (code %d)" % (what, code))
        return out

    def _compose(self, args: str, what: str) -> str:
        return self._remote("docker compose -f compose.prod.yml " + args, what)

    def _metadata(self, sql: str, what: str) -> str:
        """One value or column from Airflow's own database, on the instance."""
        inner = 'psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d airflow -tAc '
        return self._compose("exec -T postgres sh -c %s"
                             % shlex.quote(inner + shlex.quote(sql)), what).strip()

    def _manager(self, task: str) -> None:
        if self.w.manager(task):
            raise _Stop("fd-manager %s a echoue" % task)

    def _step(self, title: str) -> None:
        self.w.say("\n=== %s" % title)

    def _wait(self, done, seconds: int, what: str) -> None:
        limit = self.w.clock() + seconds
        while not done():
            if self.w.clock() >= limit:
                raise _Stop("%s : toujours pas au bout de %d s" % (what, seconds))
            self.w.sleep(self.POLL_S)

    # the plan .......................................................................

    def running(self) -> dict[str, str]:
        out = self._compose("ps --format '{{.Service}}|{{.Image}}'",
                            "lecture des services en marche")
        return dict(line.split("|", 1) for line in out.splitlines() if "|" in line)

    def changed_since(self, commit: str | None) -> list[str] | None:
        if commit is None:
            return None
        code, out = self.w.git("diff", "--name-only", commit, "HEAD")
        return out.split("\n")[:-1] if code == 0 else None

    def plan(self, force: bool) -> _Plan:
        images = self.running()
        name_of = {"airflow": "airflow-scheduler", "mlflow": "mlflow",
                   "dashboard": "dashboard"}
        commits = {name: _commit_of(images.get(service, ""))
                   for name, service in name_of.items()}
        for name, commit in commits.items():
            self.w.say("  en service  %-10s %s" % (name, commit or "inconnu"))
        return _decide({name: self.changed_since(commit)
                        for name, commit in commits.items()}, force)

    def show(self, plan: _Plan) -> None:
        for reason in plan.reasons:
            self.w.say("  - " + reason)
        self.w.say("  services : %s" % ", ".join(plan.services))
        self.w.say("  init     : %s" % ("oui" if plan.init else "non"))
        self.w.say("  flux     : %s" % ("en pause le temps du redemarrage"
                                       if plan.pause else "non interrompu"))

    def refuse_if_busy(self, force: bool) -> None:
        """A training or a report in progress would be cut by the restart."""
        names = ", ".join("'%s'" % d for d in _STREAM_DAGS)
        busy = self._metadata("SELECT DISTINCT dag_id FROM dag_run WHERE state = "
                              "'running' AND dag_id NOT IN (%s)" % names,
                              "lecture des executions en cours").split()
        if busy and not force:
            raise _Refused("execution en cours : %s. Attendre sa fin, ou -Force"
                           % ", ".join(busy))

    # the stream .....................................................................

    def pause(self) -> None:
        self._step("pause du flux")
        active = self._metadata("SELECT dag_id FROM dag WHERE NOT is_paused",
                                "lecture de l'etat des DAG").split()
        for dag in reversed(_STREAM_DAGS):
            if dag in active:
                # Noted before the call: a pause that half failed is told too.
                self.paused.append(dag)
                self._compose("exec -T airflow-scheduler airflow dags pause " + dag,
                              "pause de " + dag)
        names = ", ".join("'%s'" % d for d in _STREAM_DAGS)
        self._wait(lambda: self._metadata(
            "SELECT count(*) FROM dag_run WHERE state = 'running' AND dag_id IN "
            "(%s)" % names, "lecture des executions en cours") == "0",
            self.WAIT_RUNS_S, "fin des executions en cours")

    def resume(self) -> None:
        self._step("reprise du flux")
        since = self._metadata("SELECT now()", "lecture de l'heure")
        for dag in _STREAM_DAGS:
            if dag in self.paused:
                self._compose("exec -T airflow-scheduler airflow dags unpause " + dag,
                              "reprise de " + dag)
        ingest = "dag_ingest" in self.paused
        self.paused.clear()
        if not ingest:
            self.w.say("  dag_ingest etait deja en pause : il y reste")
            return

        def succeeded() -> bool:
            states = self._metadata(
                "SELECT state FROM dag_run WHERE dag_id = 'dag_ingest' AND "
                "start_date > '%s'" % since, "lecture des executions").split()
            if "failed" in states:
                raise _Stop("la premiere execution de dag_ingest a echoue")
            return "success" in states
        self._wait(succeeded, self.WAIT_SUCCESS_S, "un dag_ingest vert")
        self.w.say("  dag_ingest : une execution verte depuis la reprise")

    # putting a tag in service .......................................................

    def roll_out(self, kind: str, tag: str, plan: _Plan) -> None:
        previous = self._remote("sed -n 's/^FRAUD_IMAGE_TAG=//p' .env",
                                "lecture de l'etiquette en service").strip()
        self._step("etiquette %s (precedente : %s)" % (tag, previous))
        self.w.write_env(_with_tag(self.w.read_env(), tag))
        self._manager("deploy")
        if plan.pause:
            self.pause()
        # Before the containers change: a rollback needs it even if what
        # follows fails.
        entry = {"at": self._remote("date -u +%FT%TZ", "lecture de l'heure").strip(),
                 "kind": kind, "tag": tag, "previous": previous,
                 "services": list(plan.services), "init": plan.init,
                 "full": plan.full}
        self._remote("printf '%%s\\n' %s >> %s" % (shlex.quote(json.dumps(entry)),
                                                   _JOURNAL), "journal des versions")
        if plan.init and kind == "release":
            self._step("init : schema de la base")
            self._manager("init")
        self._step("redemarrage : %s" % ", ".join(plan.services))
        self.changing = True
        if plan.full:
            self._compose("up -d --remove-orphans", "up")
        else:
            # --no-deps: the scheduler's dependencies did not change.
            self._compose("up -d --no-deps " + " ".join(plan.services), "up")
        if plan.proxy:
            # Its Caddyfile is a mounted file: a new content alone does not
            # recreate the container.
            self._compose("restart proxy", "redemarrage du proxy")
        self._wait(lambda: self.healthy(plan.services), self.WAIT_HEALTHY_S,
                   "services en bonne sante")
        if set(plan.services) & set(_AIRFLOW):
            self._wait(self.dags_loaded, 120, "lecture des DAG par Airflow")
        if self.paused:
            self.resume()
        self.controls()

    def healthy(self, services) -> bool:
        rows = {}
        for line in self._compose("ps -a --format '{{.Service}}|{{.State}}|{{.Health}}'",
                                  "etat des services").splitlines():
            name, state, health = (line.split("|") + ["", ""])[:3]
            rows[name] = state == "running" and health in ("", "healthy")
        return all(rows.get(s) for s in services)

    def dags_loaded(self) -> bool:
        code, out = self.w.remote(
            "cd %s && docker compose -f compose.prod.yml exec -T airflow-scheduler "
            "airflow dags list-import-errors" % _REMOTE_DIR)
        if code:
            return False                # the scheduler is still starting
        if "No data found" not in out:
            self.w.say(out.strip()[-1500:])
            raise _Stop("un DAG ne s'importe pas")
        return True

    def controls(self) -> None:
        self._step("controles d'exploitation")
        out = self._compose("exec -T airflow-scheduler python3 "
                            "/opt/project/tools/ops_check.py 2>&1", "controles")
        lines = [line for line in out.splitlines()
                 if "[ok" in line or "[ALERTE" in line]
        for line in lines:
            self.w.say(line)
        if any("[ALERTE" in line for line in lines):
            self.w.say("  ATTENTION : un controle est en alerte. La version est en "
                       "service ; a examiner.")

    # the two commands ...............................................................

    def release(self, apply: bool, force: bool) -> int:
        self._step("plan")
        code, dirty = self.w.git("status", "--porcelain")
        if code:
            raise _Refused("pas de depot git ici")
        plan = self.plan(force)
        if plan.empty:
            self.w.say("  rien a deployer : les images en service sont a jour.")
            return 0
        self.show(plan)
        if dirty.strip():
            self.w.say("  ATTENTION : modifications non commitees ; elles ne "
                       "seraient pas deployees, et publish peut les refuser.")
        if not apply:
            self.w.say("\nRien n'a ete fait. Pour deployer : "
                       ".\\fd-manager.ps1 release -Apply")
            return 0
        if plan.pause:
            self.refuse_if_busy(force)
        before = self.w.published()
        self._step("publication (tests, ruff, images)")
        self._manager("publish")
        tag = self.w.published()
        if not tag or tag == before:
            raise _Stop("publish n'a pas laisse d'etiquette")
        self.roll_out("release", tag, plan)
        self.w.say("\nEn service : %s" % tag)
        return 0

    def rollback(self, apply: bool, force: bool) -> int:
        self._step("plan")
        entry = _last_release(self._remote("cat %s 2>/dev/null || true" % _JOURNAL,
                                           "journal des versions"))
        if entry is None or not _TAG.match(entry["previous"]):
            raise _Refused("aucune version precedente dans le journal de l'instance")
        plan = _Plan(tuple(entry["services"]), entry["init"], entry["full"],
                     entry["full"])
        self.w.say("  retour de %s a %s" % (entry["tag"], entry["previous"]))
        self.w.say("  services : %s" % ", ".join(plan.services))
        if entry["init"]:
            text = ("cette version a modifie le schema, et init ne s'annule pas : "
                    "l'ancien code peut ne pas marcher sur le nouveau schema")
            if apply and not force:
                raise _Refused(text + ". Verifier, puis -Force")
            self.w.say("  ATTENTION : " + text)
        if entry["full"]:
            self.w.say("  ATTENTION : compose.prod.yml et le proxy ne reviennent "
                       "pas en arriere : ce sont ceux du PC.")
        if not apply:
            self.w.say("\nRien n'a ete fait. Pour revenir en arriere : "
                       ".\\fd-manager.ps1 rollback -Apply")
            return 0
        if plan.pause:
            self.refuse_if_busy(force)
        self.roll_out("rollback", entry["previous"], plan)
        self.w.say("\nEn service : %s" % entry["previous"])
        return 0


def main(argv=None, world: World | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("release", "rollback"))
    parser.add_argument("--apply", action="store_true")
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args(argv)
    world = world or World()
    run = _Release(world)
    try:
        return getattr(run, args.command)(args.apply, args.force)
    except _Refused as why:
        world.say("\nRefuse : %s." % why)
        return 2
    except (_Stop, KeyboardInterrupt) as why:
        world.say("\nARRET : %s." % (why if str(why) else "interrompu"))
        if run.paused:
            world.say("Le flux est EN PAUSE (%s). Rien n'est perdu : le producteur "
                      "garde les transactions." % ", ".join(run.paused))
            world.say("  corriger, puis reprendre :  .\\fd-manager.ps1 realtime "
                      "-Start -Target scw")
        if run.changing:
            world.say("La nouvelle version est peut-etre deja en service. Revenir "
                      "en arriere :  .\\fd-manager.ps1 rollback")
        return 1


if __name__ == "__main__":
    sys.exit(main())
