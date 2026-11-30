variable "organization_name" {
  description = "Snowflake organization name (first part of the account identifier ORG-ACCOUNT)"
  type        = string
}

variable "account_name" {
  description = "Snowflake account name (second part of the account identifier ORG-ACCOUNT)"
  type        = string
}

variable "user" {
  description = "Service user that runs Terraform and the pipeline (key-pair auth)"
  type        = string
  default     = "SVC_PIPELINE"
}

variable "private_key_path" {
  description = "Path to the unencrypted PKCS#8 private key for the service user"
  type        = string
  default     = "~/.snowflake/rsa_key.p8"
}
