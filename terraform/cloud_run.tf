# =============================================================================
# The job itself and its daily trigger.
# =============================================================================

resource "google_cloud_run_v2_job" "etl" {
  name     = "${local.name_prefix}-job"
  location = var.region
  labels   = local.common_labels

  deletion_protection = false

  template {
    task_count  = 1
    parallelism = 1

    template {
      service_account = google_service_account.job.email
      max_retries     = var.job_max_retries
      timeout         = "${var.job_timeout_seconds}s"

      vpc_access {
        network_interfaces {
          network    = google_compute_network.vpc.id
          subnetwork = google_compute_subnetwork.main.id
        }

        # Private ranges only: Cloud SQL is reached over the VPC, while the
        # public ArcGIS API goes out through Google's default egress. Routing
        # ALL_TRAFFIC through the VPC would additionally require Cloud NAT.
        egress = "PRIVATE_RANGES_ONLY"
      }

      containers {
        image = local.image

        # --migrate makes each deploy self-applying: a new migration ships with
        # the image that needs it, and the first run after deploy applies it.
        args = ["run", "--migrate", "--trigger", "cloud-scheduler"]

        # Retry budget, outermost first:
        #   Cloud Scheduler  retry_count 2      job failed to start
        #   Cloud Run        max_retries ${var.job_max_retries}      container died (OOM, crash, preemption)
        #   du-etl run       DU_RETRY_ATTEMPTS  transient failure mid-run
        #   HTTP / database  per request        a single call blipped
        # They multiply, so each layer stays small and the total stays well
        # inside the ${var.job_timeout_seconds}s task timeout.

        resources {
          limits = {
            cpu    = var.job_cpu
            memory = var.job_memory
          }
        }

        env {
          name = "DU_DATABASE_URL"
          value_source {
            secret_key_ref {
              secret  = google_secret_manager_secret.db_url.secret_id
              version = "latest"
            }
          }
        }

        env {
          name  = "DU_STATES"
          value = var.states
        }

        env {
          name  = "DU_ENVIRONMENT"
          value = var.environment
        }

        env {
          name  = "DU_LOG_LEVEL"
          value = var.log_level
        }

        env {
          name  = "DU_SCHEDULE_INTERVAL_MINUTES"
          value = tostring(var.schedule_interval_hours * 60)
        }

        env {
          name  = "DU_RECONCILE_INTERVAL_HOURS"
          value = tostring(var.reconcile_interval_hours)
        }
      }
    }
  }

  depends_on = [
    google_secret_manager_secret_iam_member.job_db_url,
    google_artifact_registry_repository_iam_member.run_agent_reader,
  ]

  lifecycle {
    # CI updates the image directly for fast rollbacks; Terraform should not
    # fight it back to the tag recorded in state.
    ignore_changes = [
      template[0].template[0].containers[0].image,
    ]

    precondition {
      condition     = var.reconcile_interval_hours < var.schedule_interval_hours
      error_message = "reconcile_interval_hours must be below schedule_interval_hours, or the run mode flips between full and incremental on run-to-run jitter."
    }
  }
}

# --- Daily trigger -----------------------------------------------------------

resource "google_cloud_scheduler_job" "daily" {
  name        = "${local.name_prefix}-daily"
  description = "Runs the DU chapters ETL once a day."
  region      = var.region
  schedule    = var.schedule_cron
  time_zone   = var.schedule_timezone

  # The pipeline takes an advisory lock, so a manual run overlapping the
  # scheduled one exits cleanly rather than racing it.
  attempt_deadline = "${var.job_timeout_seconds + 60}s"

  retry_config {
    retry_count          = 2
    min_backoff_duration = "30s"
    max_backoff_duration = "300s"
    max_doublings        = 2
  }

  http_target {
    http_method = "POST"
    uri = join("", [
      "https://${var.region}-run.googleapis.com/apis/run.googleapis.com/v1/",
      "namespaces/${var.project_id}/jobs/${google_cloud_run_v2_job.etl.name}:run",
    ])

    oauth_token {
      service_account_email = google_service_account.scheduler.email
    }
  }

  depends_on = [
    google_cloud_run_v2_job_iam_member.scheduler_invoker,
    google_project_service.required,
  ]
}

# --- Outputs -----------------------------------------------------------------

output "job_name" {
  description = "Cloud Run job name, for gcloud commands."
  value       = google_cloud_run_v2_job.etl.name
}

output "image" {
  description = "Fully qualified Artifact Registry image path."
  value       = local.image
}

output "artifact_repository" {
  description = "Set as ARTIFACT_REPOSITORY in GitHub Actions."
  value       = google_artifact_registry_repository.images.repository_id
}

output "image_name" {
  description = "Set as IMAGE_NAME in GitHub Actions (optional; this is the default)."
  value       = var.image_name
}

output "database_instance" {
  description = "Cloud SQL instance connection name."
  value       = google_sql_database_instance.postgres.connection_name
}

output "database_private_ip" {
  description = "Private IP of the Cloud SQL instance."
  value       = google_sql_database_instance.postgres.private_ip_address
}

output "database_url_secret" {
  description = "Secret Manager secret holding the connection string."
  value       = google_secret_manager_secret.db_url.secret_id
}

output "job_service_account" {
  description = "Service account the job runs as."
  value       = google_service_account.job.email
}

output "deployer_service_account" {
  description = "Set as GCP_SERVICE_ACCOUNT in GitHub Actions."
  value       = google_service_account.deployer.email
}

output "workload_identity_provider" {
  description = "Set as GCP_WORKLOAD_IDENTITY_PROVIDER in GitHub Actions."
  value       = google_iam_workload_identity_pool_provider.github.name
}

output "schedule" {
  description = "Cron expression and timezone in effect."
  value       = "${var.schedule_cron} (${var.schedule_timezone})"
}
