variable "zone" {
  description = "Zone of the instance and of its volume."
  type        = string
  default     = "fr-par-1"
}

variable "instance_type" {
  description = "DEV1-L: 5.0 GB measured at the peak of train (B32-L5H, 16 December)."
  type        = string
  default     = "DEV1-L"
}

variable "image" {
  description = "Label of the OS image: Ubuntu 26.04 LTS, the one the console offers (16 December). cloud-init reads the release name on the instance, so another Ubuntu label needs no other change."
  type        = string
  default     = "ubuntu_resolute"
}

variable "admin_cidr" {
  description = "The PC's public address, as a.b.c.d/32: the only source allowed on port 22."
  type        = string
  validation {
    condition     = can(cidrhost(var.admin_cidr, 0)) && endswith(var.admin_cidr, "/32")
    error_message = "admin_cidr est une adresse unique, a.b.c.d/32."
  }
}

variable "ssh_key_name" {
  description = "Name of the SSH key registered in the Scaleway console (IAM > SSH keys): checked to exist before anything is created."
  type        = string
}

variable "data_volume_size_gb" {
  description = "The Block Storage volume: runtime/, Airflow's logs and metadata, the proxy's certificates."
  type        = number
  default     = 20
}

variable "root_volume_size_gb" {
  description = "The system disk: Ubuntu, the Docker images, the containers' logs. Grows only."
  type        = number
  default     = 30
}

variable "data_mount" {
  description = "Where the volume is mounted: FRAUD_VOLUME of compose.prod.yml."
  type        = string
  default     = "/srv/aia-fraud-2"
}

# J2.4 -- THE DATABASE'S ADDRESS LIST, OFF BY DEFAULT. The ACL replaces every
# rule of the managed database: applied while the PC's address is not the one
# given, the stream stops without an alert. Turned on deliberately, once both
# addresses are known (B32-L5G).
variable "restrict_database" {
  description = "Apply the address list of the managed database (instance and PC only)."
  type        = bool
  default     = false
}

variable "database_instance_id" {
  description = "Regional ID of the managed database, fr-par/<uuid>; needed only with restrict_database."
  type        = string
  default     = ""
}
