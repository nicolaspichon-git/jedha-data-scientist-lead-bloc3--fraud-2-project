"""The instance as Terraform declares it (B32-L5G): what is open, where the data
lives, and that nothing secret passes through the cloud-init.

Block: B32.
Lot: B32-L5G.
Competency: B32-C5.
Covers: B32-EC0-02.

Read from infra/ as text: Terraform is not run by the tests. The files are held
to compose.prod.yml where the two must agree (the volume's mount, the uid of
Airflow).
"""
from __future__ import annotations

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
INFRA = ROOT / "infra"
MAIN = (INFRA / "main.tf").read_text(encoding="utf-8")
VARIABLES = (INFRA / "variables.tf").read_text(encoding="utf-8")
CLOUD_INIT = (INFRA / "cloud-init.yaml").read_text(encoding="utf-8")
COMPOSE = (ROOT / "compose.prod.yml").read_text(encoding="utf-8")


def _block(text: str, header: str) -> str:
    start = text.index(header)
    depth, i = 0, text.index("{", start)
    for j in range(i, len(text)):
        depth += {"{": 1, "}": -1}.get(text[j], 0)
        if depth == 0:
            return text[start:j + 1]
    raise AssertionError(header)


def test_only_443_and_the_pcs_ssh_are_open():
    group = _block(MAIN, 'resource "scaleway_instance_security_group" "this"')
    assert 'inbound_default_policy  = "drop"' in group
    rules = re.findall(r"inbound_rule \{(.*?)\}", group, re.S)
    found = {(re.search(r"port\s*=\s*(\d+)", r).group(1),
              re.search(r"ip_range\s*=\s*(\S+)", r).group(1)) for r in rules}
    assert found == {("22", "var.admin_cidr"), ("443", '"0.0.0.0/0"')}


def test_ssh_is_open_to_one_address_only():
    assert 'endswith(var.admin_cidr, "/32")' in VARIABLES


def test_the_data_volume_outlives_the_instance():
    volume = _block(MAIN, 'resource "scaleway_block_volume" "data"')
    assert "prevent_destroy = true" in volume
    assert "additional_volume_ids = [scaleway_block_volume.data.id]" in MAIN


def test_the_volume_is_mounted_where_compose_prod_writes():
    default = re.search(r'variable "data_mount" \{.*?default\s*=\s*"([^"]+)"',
                        VARIABLES, re.S).group(1)
    assert "${FRAUD_VOLUME:-%s}" % default in COMPOSE


def test_the_directories_of_compose_prod_are_created_for_airflow():
    for directory in ("runtime", "runtime/reports", "runtime/datasets",
                      "airflow-logs", "local_cache"):
        assert "${mount}/%s" % directory in CLOUD_INIT, directory
    assert "-o 50000 -g 0" in CLOUD_INIT
    for directory in ("postgres", "caddy/data", "caddy/config"):
        assert "${mount}/%s" % directory in CLOUD_INIT, directory


def test_the_docker_repository_follows_the_installed_release():
    """No release name written down: the image label can change alone."""
    assert "$(. /etc/os-release && echo $VERSION_CODENAME)" in CLOUD_INIT
    assert re.search(r'variable "image" \{.*?default\s*=\s*"ubuntu_resolute"', VARIABLES, re.S)
    assert "image             = var.image" in MAIN


def test_an_existing_filesystem_is_never_formatted_again():
    assert 'blkid "$dev" >/dev/null 2>&1 || mkfs.ext4' in CLOUD_INIT
    assert "/dev/disk/by-id/scsi-0SCW_sbs_volume-${volume_id}" in CLOUD_INIT


def test_no_secret_passes_through_the_cloud_init():
    """The user data is readable from the metadata service by any process of
    the instance, containers included."""
    for name in re.findall(r"^([A-Z][A-Z0-9_]+)=", (ROOT / ".env-example").read_text(
            encoding="utf-8"), re.M):
        assert name not in CLOUD_INIT, name
        assert name not in MAIN, name
    assert re.findall(r"\$\{(\w+)\}", CLOUD_INIT) and \
        set(re.findall(r"\$\{(\w+)\}", CLOUD_INIT)) == {"mount", "volume_id"}


def test_the_cloud_init_is_valid_yaml_once_filled():
    filled = CLOUD_INIT.replace("${mount}", "/srv/aia-fraud-2").replace(
        "${volume_id}", "00000000-0000-0000-0000-000000000000")
    assert filled.startswith("#cloud-config")
    data = yaml.safe_load(filled)
    assert "runcmd" in data and "write_files" in data


def test_the_database_acl_is_off_unless_asked():
    """J2.4: the ACL replaces every rule; applied with a wrong PC address, the
    stream stops without an alert."""
    assert re.search(r'variable "restrict_database" \{.*?default\s*=\s*false', VARIABLES, re.S)
    assert "count       = var.restrict_database ? 1 : 0" in MAIN


def test_the_state_and_the_variables_stay_out_of_the_repository():
    ignore = (ROOT / ".gitignore").read_text(encoding="utf-8").splitlines()
    for pattern in ("*.tfstate", "*.tfvars", ".terraform/"):
        assert pattern in ignore, pattern
    assert (INFRA / "terraform.tfvars.example").is_file()


def test_terraform_runs_in_a_pinned_container_with_the_profile_read_only():
    """Smart App Control blocks the Windows binary (16 December)."""
    manager = (ROOT / "fd-manager.ps1").read_text(encoding="utf-8")
    assert re.search(r"\$TerraformImage = 'hashicorp/terraform:\d+\.\d+\.\d+'", manager)
    branch = manager[manager.index("    'terraform' {"):manager.index("    'mlflow-migrate' {")]
    assert "/root/.config/scw/config.yaml:ro" in branch
    assert "${infra}:/infra" in branch



def test_a_blocked_scaleway_cli_falls_back_to_a_pinned_container():
    """Smart App Control blocked scaleway-cli.exe (21 December): Assert-Scw
    then runs the official image, the profile read-only, and publish logs
    docker into the registry itself, the secret key through a pipe."""
    manager = (ROOT / "fd-manager.ps1").read_text(encoding="utf-8")
    assert re.search(r"\$ScwImage = 'scaleway/cli:v\d+\.\d+\.\d+'", manager)
    start = manager.index("function Assert-Scw {")
    assert_scw = manager[start:manager.index("\nfunction ", start + 1)]
    assert "catch" in assert_scw, "a blocked binary throws instead of failing"
    assert "/scw/config.yaml:ro" in assert_scw
    assert "SCW_CONFIG_PATH=/scw/config.yaml" in assert_scw
    assert "$script:ScwInContainer = $true" in assert_scw
    publish = manager[manager.index("    'publish' {"):]
    publish = publish[:publish.index("docker build")]
    assert "config get secret-key" in publish
    assert "--password-stdin" in publish
    assert "registry login region=fr-par" in publish, "the native CLI keeps its own login"


def test_publish_retries_a_push_once():
    """21 December: the registry timed out on a few-kB blob and stopped the
    whole chain. One retry; layers already sent are not sent again."""
    manager = (ROOT / "fd-manager.ps1").read_text(encoding="utf-8")
    publish = manager[manager.index("    'publish' {"):manager.index("    'env-prod' {")]
    assert publish.count("& docker push $ref") == 2
    assert "Start-Sleep -Seconds 10" in publish

def test_the_dns_name_is_the_instances_and_not_the_reverse_of_its_address():
    """d-c-b-a.instances.scw.cloud is only a PTR name: NXDOMAIN for Let's
    Encrypt (16 December). <uuid>.pub.instances.scw.cloud resolves."""
    outputs = (INFRA / "outputs.tf").read_text(encoding="utf-8")
    code = "\n".join(line for line in outputs.splitlines() if not line.lstrip().startswith("#"))
    assert 'split("/", scaleway_instance_server.this.id)[1]}.pub.instances.scw.cloud' in code
    assert "reverse(" not in code and ".reverse" not in code


def test_the_system_disk_is_sized_for_the_images():
    """The default system disk filled up on 2026-12-17 (Errno 28 in MLflow)."""
    block = re.search(r"root_volume\s*\{(.*?)\}", MAIN, re.S)
    assert block, "the system disk must be sized, not left to Scaleway's default"
    assert "var.root_volume_size_gb" in block.group(1)
    assert '"sbs_volume"' in block.group(1)
    default = re.search(
        r'variable "root_volume_size_gb"\s*\{.*?default\s*=\s*(\d+)', VARIABLES, re.S)
    assert default and int(default.group(1)) >= 30


def test_the_snapshot_runs_from_the_pc_with_the_operators_profile():
    """B32-L5H: no key on the instance -- the task is not one the instance
    accepts, it goes through the scw CLI of the PC, and it names the volume
    rather than guessing it."""
    script = (ROOT / "fd-manager.ps1").read_text(encoding="ascii")
    task = script[script.index("    'snapshot' {"):script.index("    'terraform' {")]
    assert "Assert-Scw" in task
    assert "$volumeName = 'aia-fraud-2-data'" in task
    assert "$found.Count -ne 1" in task
    assert "block snapshot wait" in task
    assert "delete" not in task.lower().split("#>")[1]
    remote = script[script.index("$RemoteTasks = @("):]
    remote = remote[:remote.index(")")]
    assert "'snapshot'" not in remote
    assert 'name       = "aia-fraud-2-data"' in MAIN
