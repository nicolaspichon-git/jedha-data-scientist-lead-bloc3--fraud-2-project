# The instance of the system (B32-L5G): Terraform, run from the PC.
# Block: B32.
# Lot: B32-L5G.
# Covers: B32-EC0-02.

terraform {
  required_version = ">= 1.5"
  required_providers {
    scaleway = {
      source  = "scaleway/scaleway"
      version = "~> 2.78"
    }
  }
}

# THE CREDENTIALS ARE NOT HERE: the provider reads the default profile of
# scaleway-cli (%USERPROFILE%\.config\scw\config.yaml), the operator's own key
# and project (decision of 16 December). Terraform is an operator's tool, not
# the pipeline: no key of this provider ever reaches the instance.
provider "scaleway" {
  zone   = var.zone
  region = "fr-par"
}
