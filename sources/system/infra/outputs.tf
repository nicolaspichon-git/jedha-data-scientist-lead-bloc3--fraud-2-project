output "address" {
  description = "The instance's public IPv4."
  value       = scaleway_instance_ip.this.address
}

# THE NAME OF THE INSTANCE, <server uuid>.pub.instances.scw.cloud: the one
# Scaleway keeps pointed at its public address (Instances FAQ), and the one
# Let's Encrypt can resolve. NOT d-c-b-a.instances.scw.cloud, the reverse
# (PTR) name of the address, which has no A record: the first certificate
# request failed on it with NXDOMAIN (16 December). DASHBOARD_HOST in the
# instance's .env, the proxy's certificate.
output "dns_name" {
  description = "DASHBOARD_HOST in the instance's .env."
  value       = "${split("/", scaleway_instance_server.this.id)[1]}.pub.instances.scw.cloud"
}

output "ssh" {
  description = "The SSH command from the PC."
  value       = "ssh -i ~/.ssh/aia-fraud-2 root@${scaleway_instance_ip.this.address}"
}

output "data_volume_id" {
  value = scaleway_block_volume.data.id
}
