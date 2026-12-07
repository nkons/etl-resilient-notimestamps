terraform {
  required_version = ">= 1.7"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }

  # Partial backend configuration: state must be remote and locked, but the
  # bucket differs per environment. Initialise with:
  #   terraform init -backend-config=envs/dev.backend.hcl
  backend "gcs" {}
}

provider "google" {
  project = var.project_id
  region  = var.region
}

locals {
  name_prefix = "${var.service_name}-${var.environment}"

  # CI pushes here and Cloud Run pulls from here.
  image = join("", [
    "${var.region}-docker.pkg.dev/${var.project_id}/",
    "${google_artifact_registry_repository.images.repository_id}/",
    "${var.image_name}:${var.image_tag}",
  ])

  common_labels = {
    application = var.service_name
    environment = var.environment
    managed-by  = "terraform"
  }
}

# --- Project -----------------------------------------------------------------

variable "project_id" {
  type        = string
  description = "GCP project ID."
}

variable "region" {
  type        = string
  description = "Region for Cloud Run, Cloud SQL and Artifact Registry."
  default     = "europe-west2"
}

variable "environment" {
  type        = string
  description = "Environment name, used in resource names and labels."
  default     = "dev"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{1,12}$", var.environment))
    error_message = "environment must be lower-case alphanumeric with hyphens."
  }
}

variable "service_name" {
  type        = string
  description = "Base name for all resources."
  default     = "du-chapters-etl"
}

# --- Image -------------------------------------------------------------------

variable "github_repository" {
  type        = string
  description = <<-EOT
    GitHub repository in owner/name form, e.g. acme/du-chapters-etl. Used to
    scope Workload Identity Federation so only this repository can deploy.
  EOT

  validation {
    condition     = can(regex("^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$", var.github_repository))
    error_message = "github_repository must be in owner/name form."
  }
}

variable "image_tag" {
  type        = string
  description = "Image tag to deploy. CI sets this to the commit SHA."
  default     = "latest"
}

variable "image_name" {
  type        = string
  description = "Image name inside the Artifact Registry repository."
  default     = "du-chapters-etl"
}

# --- Networking --------------------------------------------------------------

variable "subnet_cidr" {
  type        = string
  description = "CIDR for the subnet used by Cloud Run direct VPC egress."
  default     = "10.10.0.0/24"
}

# --- Database ----------------------------------------------------------------

variable "db_tier" {
  type        = string
  description = "Cloud SQL machine type. db-f1-micro is ample for 177 rows."
  default     = "db-f1-micro"
}

variable "db_edition" {
  type        = string
  description = <<-EOT
    Cloud SQL edition. ENTERPRISE allows shared-core tiers such as db-f1-micro.
    Set explicitly because PostgreSQL 16 otherwise defaults to ENTERPRISE_PLUS,
    which only accepts db-perf-optimized-N-* tiers.
  EOT
  default     = "ENTERPRISE"

  validation {
    condition     = contains(["ENTERPRISE", "ENTERPRISE_PLUS"], var.db_edition)
    error_message = "db_edition must be ENTERPRISE or ENTERPRISE_PLUS."
  }
}

variable "db_availability_type" {
  type        = string
  description = "ZONAL or REGIONAL. REGIONAL for production."
  default     = "ZONAL"

  validation {
    condition     = contains(["ZONAL", "REGIONAL"], var.db_availability_type)
    error_message = "db_availability_type must be ZONAL or REGIONAL."
  }
}

variable "db_name" {
  type        = string
  description = "Database name."
  default     = "du"
}

variable "db_user" {
  type        = string
  description = "Application database user."
  default     = "du_etl"
}

variable "db_disk_size_gb" {
  type        = number
  description = "Initial disk size; autoresize is enabled."
  default     = 10
}

variable "deletion_protection" {
  type        = bool
  description = "Block accidental destruction of the database."
  default     = true
}

# --- Pipeline behaviour ------------------------------------------------------

variable "states" {
  type        = string
  description = "Two-letter state codes to ingest, comma separated."
  default     = "CA"
}

variable "schedule_cron" {
  type        = string
  description = "Cloud Scheduler cron. Default: daily at 03:00."
  default     = "0 3 * * *"
}

variable "schedule_interval_hours" {
  type        = number
  description = <<-EOT
    How far apart scheduled runs are, in hours. Must match schedule_cron; it is
    what the job reports to the application and what the staleness alert is
    checked against.
  EOT
  default     = 24
}

variable "schedule_timezone" {
  type        = string
  description = "Timezone for the schedule. UTC avoids DST duplicate/missing hours."
  default     = "Etc/UTC"
}

variable "reconcile_interval_hours" {
  type        = number
  description = <<-EOT
    How often an incremental run is promoted to a full reconcile. The source has
    no edit-timestamp column, so updates and deletes are only detectable by
    comparing a full snapshot.

    Keep this below schedule_interval_hours. Every scheduled run then reconciles,
    which costs one extra page at this volume and picks up edits the same day;
    setting it equal to the schedule makes the mode flip on run-to-run jitter.
  EOT
  default     = 20
}

variable "job_timeout_seconds" {
  type        = number
  description = "Hard limit on a single execution."
  default     = 900
}

variable "job_max_retries" {
  type        = number
  description = <<-EOT
    Cloud Run task retries before the execution is marked failed. Kept low on
    purpose: the container already retries the whole run internally, and these
    layers multiply. Cloud Run retries exist to cover what in-process retry
    cannot - an OOM kill, a crash, a preempted node.
  EOT
  default     = 1
}

variable "job_cpu" {
  type        = string
  default     = "1"
  description = "CPU limit for the job container."
}

variable "job_memory" {
  type        = string
  default     = "512Mi"
  description = "Memory limit for the job container."
}

variable "log_level" {
  type        = string
  default     = "INFO"
  description = "Application log level."
}

# --- Observability -----------------------------------------------------------

variable "alert_email_addresses" {
  type        = list(string)
  description = <<-EOT
    Addresses to email when an alert fires. Terraform creates an email
    notification channel for each. Empty, with no notification_channel_ids,
    disables alerting entirely.
  EOT
  default     = []
}

variable "notification_channel_ids" {
  type        = list(string)
  description = "IDs of existing channels (PagerDuty, Slack) to notify as well."
  default     = []
}

variable "table_freshness_alert_hours" {
  type        = number
  description = <<-EOT
    Warn when the destination has not been confirmed against the source for this
    long. Must exceed schedule_interval_hours, so a healthy pipeline that has
    simply not reached its next run does not alert. The companion "no report at
    all" condition waits the lesser of this and 25h, Cloud Monitoring's limit.
  EOT
  default     = 26

  validation {
    condition     = var.table_freshness_alert_hours >= 2
    error_message = "table_freshness_alert_hours must be at least 2."
  }
}
