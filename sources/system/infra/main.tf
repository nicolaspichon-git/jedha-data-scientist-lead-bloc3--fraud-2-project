# ONE INSTANCE, ITS ADDRESS, ITS FIREWALL, ITS VOLUME (B32-L5G), and the
# database's address list when asked for (J2.4). Out of Terraform, documented in
# README.md: the IAM applications and their keys, the bucket, the registry, the
# managed database itself, the producer (decision of 10 December).
#
# NO SECRET IN THE CLOUD-INIT. The user data stays readable from the instance's
# metadata service, by any process of the instance, containers included: .env
# and secrets/ are copied over SSH, never passed here.

data "scaleway_iam_ssh_key" "operator" {
  name = var.ssh_key_name
}

resource "scaleway_instance_ip" "this" {
  tags = ["aia-fraud-2"]
}

# 443 for the proxy, 22 for the PC alone; everything else dropped. Stateful:
# the answers to what the instance sends out come back.
resource "scaleway_instance_security_group" "this" {
  name                    = "aia-fraud-2"
  stateful                = true
  inbound_default_policy  = "drop"
  outbound_default_policy = "accept"

  inbound_rule {
    action   = "accept"
    protocol = "TCP"
    port     = 22
    ip_range = var.admin_cidr
  }

  inbound_rule {
    action   = "accept"
    protocol = "TCP"
    port     = 443
    ip_range = "0.0.0.0/0"
  }
}

# EVERYTHING THE STACK WRITES lives here, not on the instance's own disk: the
# instance can be recreated, the volume stays. Snapshots: B32-L5H.
resource "scaleway_block_volume" "data" {
  name       = "aia-fraud-2-data"
  size_in_gb = var.data_volume_size_gb
  iops       = 5000
  tags       = ["aia-fraud-2"]

  lifecycle {
    prevent_destroy = true
  }
}

resource "scaleway_instance_server" "this" {
  name              = "aia-fraud-2"
  type              = var.instance_type
  image             = var.image
  ip_ids            = [scaleway_instance_ip.this.id]
  security_group_id = scaleway_instance_security_group.this.id

  additional_volume_ids = [scaleway_block_volume.data.id]

  # SIZED, NOT LEFT TO THE DEFAULT. Without this block Scaleway gave a 7.9 GB
  # system disk, and the five images alone take 4.7 GB: on 2026-12-17 it filled
  # up, MLflow could no longer stage the model it serves (Errno 28) and every
  # dag_ingest run timed out in score_batch. The images, the containers' logs
  # and the system's journal all live here, not on the data volume.
  root_volume {
    size_in_gb  = var.root_volume_size_gb
    volume_type = "sbs_volume"
  }

  user_data = {
    "cloud-init" = templatefile("${path.module}/cloud-init.yaml", {
      volume_id = split("/", scaleway_block_volume.data.id)[1]
      mount     = var.data_mount
    })
  }

  tags = ["aia-fraud-2"]

  # cloud-init runs at the first boot only: a change here would not reach a
  # running instance, and replacing it for that would be out of all proportion.
  lifecycle {
    ignore_changes = [user_data]
  }

  # The key must exist before the instance: Scaleway installs it at creation.
  depends_on = [data.scaleway_iam_ssh_key.operator]
}

# J2.4: the managed database answers to the instance and the PC only.
resource "scaleway_rdb_acl" "this" {
  count       = var.restrict_database ? 1 : 0
  instance_id = var.database_instance_id

  acl_rules {
    ip          = "${scaleway_instance_ip.this.address}/32"
    description = "instance aia-fraud-2"
  }

  acl_rules {
    ip          = var.admin_cidr
    description = "PC"
  }
}
