"""The stack of the instance (B32-L5D): published images, one open port, no key
in the dashboard, a ceiling on every service.

Block: B32.
Lot: B32-L5D, B32-L5E.
Competency: B32-C5.
Covers: B32-EC0-02, B32-EC4-08A.

Read from compose.prod.yml and proxy/Caddyfile as docker compose and Caddy
read them: docker is not run by the tests. What is held is what the instance
must never do (expose Airflow, MLflow or postgres; give the dashboard a key;
build or mount code) and what must stay as in development (the declared paths
mounted, the reports at the same path in Airflow and in the dashboard).
"""
from __future__ import annotations

import fnmatch
import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
RAW = (ROOT / "compose.prod.yml").read_text(encoding="utf-8")
COMPOSE = yaml.safe_load(RAW)
SERVICES = COMPOSE["services"]
AIRFLOW = ("airflow-init", "airflow-scheduler", "airflow-webserver")
LONG_RUNNING = tuple(name for name in SERVICES if name != "airflow-init")
REGISTRY = "rg.fr-par.scw.cloud/aia-fraud-2/aia-fraud-2-"
TAG = "${FRAUD_IMAGE_TAG:?"
VOLUME = "${FRAUD_VOLUME:-/srv/aia-fraud-2}"
CADDYFILE = (ROOT / "proxy" / "Caddyfile").read_text(encoding="utf-8")


def _env(name: str) -> dict:
    return SERVICES[name].get("environment", {}) or {}


def _mounts(name: str) -> list[tuple[str, str, str]]:
    """(source, target, mode) of each mount, the volume's root normalised."""
    found = []
    for mount in SERVICES[name].get("volumes", []) or []:
        mount = mount.replace(VOLUME, "@volume")
        parts = mount.split(":")
        found.append((parts[0], parts[1], parts[2] if len(parts) > 2 else "rw"))
    return found


# --- the images ------------------------------------------------------------------

@pytest.mark.parametrize("name", sorted(SERVICES))
def test_nothing_is_built_on_the_instance(name):
    assert "build" not in SERVICES[name]


@pytest.mark.parametrize("name", AIRFLOW + ("mlflow", "dashboard"))
def test_the_three_images_run_under_one_tag(name):
    """One tag, given by publish: what runs is what was tested, commit for
    commit, and the three images come from the same commit."""
    image = SERVICES[name]["image"]
    assert image.startswith(REGISTRY), image
    assert TAG in image, image


def test_no_code_is_mounted():
    for name in SERVICES:
        for source, _, _ in _mounts(name):
            for code in ("./fraud", "./airflow", "./dashboard", "./tools",
                         "./governance.yml", "./sql/ddl"):
                assert not source.startswith(code), (name, source)


# --- what is open ----------------------------------------------------------------

def test_only_the_proxy_publishes_a_port_to_the_network():
    for name, service in SERVICES.items():
        for port in service.get("ports", []) or []:
            if name == "proxy":
                assert port == "443:443"
            else:
                assert port.startswith("127.0.0.1:"), (name, port)


def test_postgres_and_the_dashboard_publish_nothing():
    """The dashboard is reached through the proxy only, on the compose network;
    postgres, not at all."""
    assert "ports" not in SERVICES["postgres"]
    assert "ports" not in SERVICES["dashboard"]


def test_airflow_and_mlflow_answer_on_the_instance_only():
    """Reached through an SSH tunnel (D1, 1.1.5): Airflow 2 receives no more
    security fixes and is not exposed."""
    assert SERVICES["airflow-webserver"]["ports"] == ["127.0.0.1:8081:8080"]
    assert SERVICES["mlflow"]["ports"] == ["127.0.0.1:8001:5000"]


# --- the dashboard ---------------------------------------------------------------

def test_the_dashboard_holds_no_cloud_key_and_no_owner_secret():
    """Decision of 16 December: the one container open to Internet, through
    the proxy, can reach neither the bucket nor the owner's rights."""
    env = _env("dashboard")
    for absent in ("FRAUD_STORAGE_ROOT", "AWS_ACCESS_KEY_ID",
                   "AWS_SECRET_ACCESS_KEY", "FRAUD_PEPPER", "MLFLOW_TRACKING_URI"):
        assert absent not in env, absent
    assert env["POSTGRES_USER"] == "fd_dashboard"
    assert env["POSTGRES_PASSWORD"] == "${DASHBOARD_PASSWORD:?}"
    assert "${POSTGRES_PASSWORD" not in str(env)
    block = RAW[RAW.index("\n  dashboard:"):RAW.index("\n  proxy:")]
    assert "<<:" not in block and "*airflow" not in block


def test_the_dashboard_mounts_only_the_reports_and_the_certificate_read_only():
    mounts = _mounts("dashboard")
    assert {source for source, _, _ in mounts} == {"@volume/runtime/reports", "./secrets"}
    assert all(mode == "ro" for _, _, mode in mounts)


def test_reports_are_read_where_airflow_writes_them():
    """report.path_for() must name the same file in both containers (the
    defect that cost 28 observations and a dataset), on the instance too."""
    def container_path(name, host):
        best = None
        for source, target, _ in _mounts(name):
            if host == source:
                return target
            if host.startswith(source + "/"):
                best = target + host[len(source):]
        assert best, "%s not mounted in %s" % (host, name)
        return best
    for host in ("@volume/runtime/reports", "@volume/runtime/reports/2026-12-22.md"):
        assert container_path("dashboard", host) == container_path("airflow-scheduler", host)


def test_the_dashboard_and_the_proxy_hold_no_privilege():
    for name in ("dashboard", "proxy"):
        assert SERVICES[name]["cap_drop"] == ["ALL"], name
        assert "no-new-privileges:true" in SERVICES[name]["security_opt"], name
    # Binding 443 is the one capability the proxy keeps.
    assert SERVICES["proxy"]["cap_add"] == ["NET_BIND_SERVICE"]


# --- Airflow ---------------------------------------------------------------------

def test_every_declared_path_is_mounted_in_airflow():
    """As tests/test_mounts.py for development: declared is not mounted."""
    governance = yaml.safe_load((ROOT / "governance.yml").read_text(encoding="utf-8"))
    targets = [target for _, target, _ in _mounts("airflow-scheduler")]
    for section, key in (("notifications", "file"), ("ops", "file"),
                         ("report", "root"), ("datasets", "root")):
        path = "/opt/project/%s" % governance[section][key]
        assert any(path == t or path.startswith(t + "/") for t in targets), path


@pytest.mark.parametrize("name", AIRFLOW)
def test_airflow_uses_the_bucket_and_the_managed_database(name):
    env = _env(name)
    assert env["FRAUD_STORAGE_ROOT"].startswith("${FRAUD_STORAGE_ROOT:?")
    assert env["POSTGRES_HOST"].startswith("${POSTGRES_HOST:?")
    assert env["MLFLOW_TRACKING_URI"] == "http://mlflow:5000"
    assert "@postgres/airflow" in env["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"]


def test_the_dags_arrive_paused():
    """Never two orchestrators on the same database (D1, 1.7): the PC's are
    stopped before the instance's are unpaused."""
    assert _env("airflow-scheduler")["AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION"] == "true"


def test_no_demonstration_secret_reaches_the_instance():
    env = _env("airflow-webserver")
    assert env["AIRFLOW__WEBSERVER__SECRET_KEY"].startswith("${AIRFLOW_SECRET_KEY:?")
    command = "\n".join(SERVICES["airflow-init"]["command"])
    assert "--password admin" not in command
    assert '"$$AIRFLOW_ADMIN_PASSWORD"' in command
    assert "AIRFLOW_ADMIN_PASSWORD" in _env("airflow-init")
    # Only the service that creates the user receives its password.
    assert "AIRFLOW_ADMIN_PASSWORD" not in _env("airflow-scheduler")


# --- MLflow ----------------------------------------------------------------------

def test_mlflow_reads_the_managed_registry_and_the_bucket():
    env = _env("mlflow")
    uri = env["MLFLOW_BACKEND_STORE_URI"]
    assert uri.startswith("postgresql+psycopg2://fd_mlflow:")
    assert "@${POSTGRES_HOST:?}:${POSTGRES_PORT:?}/mlflow?" in uri
    assert "sslrootcert=${POSTGRES_SSLROOTCERT:?}" in uri
    assert env["MLFLOW_ARTIFACT_ROOT"] == "${FRAUD_STORAGE_ROOT:?}/mlflow-artifacts"


def test_mlflow_runs_one_process_and_the_image_reads_the_count():
    """2.26 GB at rest with MLflow's four processes (B32-L5H, 16 December)."""
    assert _env("mlflow")["MLFLOW_WORKERS"] == "1"
    for dockerfile in ("Dockerfile", "Dockerfile.local"):
        code = (ROOT / "mlflow" / dockerfile).read_text(encoding="utf-8")
        assert '--workers \\"${MLFLOW_WORKERS:-4}\\"' in code, dockerfile


def test_the_webserver_runs_two_processes():
    assert _env("airflow-webserver")["AIRFLOW__WEBSERVER__WORKERS"] == "2"


# --- memory and restarts -------------------------------------------------------

def _bytes(limit: str) -> int:
    number, unit = re.fullmatch(r"(\d+)([mg])", limit).groups()
    return int(number) * (1024 if unit == "g" else 1)


@pytest.mark.parametrize("name", LONG_RUNNING)
def test_every_service_has_a_ceiling_and_comes_back(name):
    assert "mem_limit" in SERVICES[name], name
    assert SERVICES[name]["restart"] == "unless-stopped", name


def test_the_ceilings_fit_a_dev1_l():
    """8 GB, of which about 0.5 GB for the system and docker. Ceilings, not
    reservations: their sum may approach the machine because the services
    never all peak together (3.3 GB used at rest on 17 December). The
    scheduler's ceiling stays above the 2 GB measured during the fit."""
    total = sum(_bytes(SERVICES[name]["mem_limit"]) for name in LONG_RUNNING)
    assert total <= 7.5 * 1024, total
    assert _bytes(SERVICES["airflow-scheduler"]["mem_limit"]) >= 3 * 1024


# --- the proxy -------------------------------------------------------------------

def test_the_proxy_authenticates_and_publishes_the_dashboard_only():
    code = "\n".join(line for line in CADDYFILE.splitlines()
                     if not line.lstrip().startswith("#"))
    assert "{$DASHBOARD_HOST} {" in code
    assert re.search(r"basic_auth \{\s*import /etc/caddy/users\s*\}", code)
    assert re.findall(r"reverse_proxy (\S+)", code) == ["dashboard:8501"]
    # 80 is closed: the certificate comes by the TLS-ALPN challenge on 443.
    assert "auto_https disable_redirects" in code


def test_the_accounts_come_from_secrets_which_git_ignores():
    assert ("./secrets/dashboard_users", "/etc/caddy/users", "ro") in _mounts("proxy")
    ignore = (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    assert "secrets/*" in ignore


def test_the_certificates_survive_a_restart():
    """Let's Encrypt limits how often a name gets a certificate."""
    targets = {target for _, target, _ in _mounts("proxy")}
    assert {"/data", "/config"} <= targets


def test_the_production_variables_are_declared_empty():
    example = (ROOT / ".env-example").read_text(encoding="utf-8")
    for name in ("FRAUD_IMAGE_TAG", "DASHBOARD_HOST", "AIRFLOW_ADMIN_PASSWORD",
                 "AIRFLOW_SECRET_KEY"):
        assert re.search(r"^%s=$" % name, example, re.MULTILINE), name


# --- the instance's .env ---------------------------------------------------------

def _env_prod() -> str:
    manager = (ROOT / "fd-manager.ps1").read_text(encoding="utf-8")
    return manager[manager.index("    'env-prod' {"):manager.index("    'deploy' {")]


def _ignored(name: str) -> bool:
    """As git decides for a file of the root: the last rule that matches wins."""
    ignored = False
    for rule in (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines():
        if rule and not rule.startswith("#") and fnmatch.fnmatchcase(
                name, rule.lstrip("!").rstrip()):
            ignored = not rule.startswith("!")
    return ignored


def test_the_instances_env_is_never_versioned():
    """The effect, not the wording: .env.* covers .env.prod as well as its own
    name did. The template must stay versioned, hence its dash."""
    assert _ignored(".env") and _ignored(".env.prod")
    assert not _ignored(".env-example")


def test_the_instance_gets_its_own_local_passwords_and_keeps_the_managed_ones():
    """Its postgres is a new server: nothing shared with the PC's. fd_mlflow
    and fd_dashboard live on the managed server: their passwords are kept."""
    branch = _env_prod()
    generated = re.search(r"\$generated = @\((.*?)\)", branch, re.S).group(1)
    for name in ("LOCAL_PG_PASSWORD", "AIRFLOW_DB_PASSWORD",
                 "AIRFLOW_ADMIN_PASSWORD", "AIRFLOW_SECRET_KEY"):
        assert "'%s'" % name in generated, name
    for kept in ("MLFLOW_DB_PASSWORD", "DASHBOARD_PASSWORD", "FRAUD_PEPPER"):
        assert kept not in generated, kept


def test_the_instances_env_is_written_for_linux_and_shows_no_value():
    branch = _env_prod()
    assert '-join "`n"' in branch
    assert "UTF8Encoding($false)" in branch
    # Only names reach the screen.
    for line in branch.splitlines():
        if "Write-Host" in line:
            assert "$values" not in line and "$out" not in line, line


def test_an_existing_env_prod_is_never_overwritten():
    assert "if (Test-Path $target)" in _env_prod()


def test_every_variable_compose_prod_requires_is_checked_or_set():
    branch = _env_prod()
    required = set(re.findall(r"\$\{([A-Z_]+):\?", RAW))
    for name in required:
        assert "'%s'" % name in branch or "%s " % name in branch, name


# --- Airflow's metadata on the instance (B32-L5E) -------------------------------

def test_airflows_metadata_live_on_the_volume():
    """Rebuildable, but kept across a recreated instance: on the volume, not
    in a Docker volume of the instance's own disk."""
    assert ("@volume/postgres", "/var/lib/postgresql/data", "rw") in _mounts("postgres")
    assert ("./sql/initdb", "/docker-entrypoint-initdb.d", "ro") in _mounts("postgres")


def test_the_instances_postgres_holds_no_business_data():
    """APP_DB_HOST is the managed host, so 010_databases.sh creates no business
    database here: the record stays on the managed server."""
    assert _env("postgres")["APP_DB_HOST"] == "${POSTGRES_HOST:?}"
    for absent in ("APP_DB_USER", "APP_DB_PASSWORD", "APP_DB_NAME"):
        assert absent not in _env("postgres"), absent


def test_airflow_reaches_its_metadata_on_the_compose_network_only():
    conn = _env("airflow-scheduler")["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"]
    assert conn.startswith("postgresql+psycopg2://fd_airflow:")
    assert conn.endswith("@postgres/airflow")
    assert SERVICES["airflow-init"]["depends_on"]["postgres"]["condition"] == "service_healthy"


def test_mlflow_has_room_to_start():
    """The outage of 17 December: under 1 GB the server was killed by the
    kernel about ten seconds after each start, 115 times in a row."""
    assert _bytes(SERVICES["mlflow"]["mem_limit"]) >= 2.5 * 1024


def test_publish_names_the_variable_compose_prod_reads():
    """publish printed FD_IMAGE_TAG=<tag> while compose.prod.yml reads
    FRAUD_IMAGE_TAG: copied as printed, the line would have been ignored and
    the instance kept its old images (found 17 December 2026)."""
    script = (ROOT / "fd-manager.ps1").read_text(encoding="ascii")
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert '"  FRAUD_IMAGE_TAG=$tag"' in script
    for text in (script, readme):
        assert "FD_IMAGE_TAG" not in text


def test_a_registry_that_does_not_answer_fails_fast():
    """B32-L4F: the client's defaults (120 s, 7 retries) held score_batch
    silent until the run was killed (17 December 2026)."""
    for name in ("compose.prod.yml", "docker-compose.yml"):
        text = (ROOT / name).read_text(encoding="utf-8")
        assert 'MLFLOW_HTTP_REQUEST_TIMEOUT: "20"' in text, name
        assert 'MLFLOW_HTTP_REQUEST_MAX_RETRIES: "2"' in text, name


def test_the_bucket_is_opened_without_waiting_for_an_aws_metadata_service():
    """B32-L4F: 6.2 s per opening of the S3 filesystem on Scaleway, 0.3 s with
    the variable (measured 18 December 2026)."""
    for name in ("compose.prod.yml", "docker-compose.yml"):
        text = (ROOT / name).read_text(encoding="utf-8")
        assert 'AWS_EC2_METADATA_DISABLED: "true"' in text, name
