# =============================================================================
# Secrets, the image repository, service accounts and IAM.
# =============================================================================

# --- Secrets -----------------------------------------------------------------

resource "google_secret_manager_secret" "db_url" {
  secret_id = "${local.name_prefix}-db-url"
  labels    = local.common_labels

  replication {
    auto {}
  }

  depends_on = [google_project_service.required]
}

# The application takes a single DU_DATABASE_URL, so the assembled DSN is the
# secret. It is built from the private IP, which only exists after the instance.
resource "google_secret_manager_secret_version" "db_url" {
  secret = google_secret_manager_secret.db_url.id
  secret_data = format(
    "postgresql://%s:%s@%s:5432/%s",
    google_sql_user.etl.name,
    random_password.db.result,
    google_sql_database_instance.postgres.private_ip_address,
    google_sql_database.du.name,
  )
}

# --- Artifact Registry -------------------------------------------------------

# CI builds and pushes here directly, and Cloud Run pulls from here. Keeping the
# image inside GCP means one registry, one identity (Workload Identity
# Federation), and no cross-cloud pull credentials to rotate.
resource "google_artifact_registry_repository" "images" {
  location      = var.region
  repository_id = local.name_prefix
  description   = "Container images for the DU chapters ETL"
  format        = "DOCKER"
  labels        = local.common_labels

  docker_config {
    # Tags stay mutable so `latest` and the version tag can move. Deployments
    # reference the immutable commit SHA tag regardless.
    immutable_tags = false
  }

  # Storage is billed, and every merge pushes an image.
  cleanup_policies {
    id     = "keep-recent-versions"
    action = "KEEP"
    most_recent_versions {
      keep_count = 20
    }
  }

  cleanup_policies {
    id     = "delete-old"
    action = "DELETE"
    condition {
      older_than = "2592000s" # 30 days
    }
  }

  depends_on = [google_project_service.required]
}

# --- Service accounts --------------------------------------------------------

resource "google_service_account" "job" {
  account_id   = "${var.service_name}-job-${var.environment}"
  display_name = "DU chapters ETL job"
  description  = "Identity the Cloud Run job runs as."
}

resource "google_service_account" "scheduler" {
  account_id   = "${var.service_name}-sched-${var.environment}"
  display_name = "DU chapters ETL scheduler"
  description  = "Identity Cloud Scheduler uses to trigger the job."
}

resource "google_service_account" "deployer" {
  account_id   = "${var.service_name}-deploy-${var.environment}"
  display_name = "DU chapters ETL deployer"
  description  = "Identity GitHub Actions impersonates via Workload Identity Federation."
}

# --- Job permissions ---------------------------------------------------------

resource "google_project_iam_member" "job_sql_client" {
  project = var.project_id
  role    = "roles/cloudsql.client"
  member  = "serviceAccount:${google_service_account.job.email}"
}

resource "google_project_iam_member" "job_logging" {
  project = var.project_id
  role    = "roles/logging.logWriter"
  member  = "serviceAccount:${google_service_account.job.email}"
}

# Scoped to the one secret rather than granted project-wide.
resource "google_secret_manager_secret_iam_member" "job_db_url" {
  secret_id = google_secret_manager_secret.db_url.id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.job.email}"
}

# --- Image pull --------------------------------------------------------------

# Cloud Run pulls images as its own service agent, not as the job's service
# account. Missing this grant is the usual cause of an otherwise inexplicable
# "image not found" on first deploy.
resource "google_artifact_registry_repository_iam_member" "run_agent_reader" {
  location   = google_artifact_registry_repository.images.location
  repository = google_artifact_registry_repository.images.name
  role       = "roles/artifactregistry.reader"
  member     = "serviceAccount:service-${data.google_project.current.number}@serverless-robot-prod.iam.gserviceaccount.com"
}

data "google_project" "current" {
  project_id = var.project_id
}

# --- Scheduler permissions ---------------------------------------------------

resource "google_cloud_run_v2_job_iam_member" "scheduler_invoker" {
  project  = var.project_id
  location = google_cloud_run_v2_job.etl.location
  name     = google_cloud_run_v2_job.etl.name
  role     = "roles/run.invoker"
  member   = "serviceAccount:${google_service_account.scheduler.email}"
}

# --- Workload Identity Federation for GitHub Actions -------------------------

resource "google_iam_workload_identity_pool" "github" {
  workload_identity_pool_id = "${local.name_prefix}-gh"
  display_name              = "GitHub Actions"
  description               = "Keyless deploys from GitHub Actions."

  depends_on = [google_project_service.required]
}

resource "google_iam_workload_identity_pool_provider" "github" {
  workload_identity_pool_id          = google_iam_workload_identity_pool.github.workload_identity_pool_id
  workload_identity_pool_provider_id = "github-oidc"
  display_name                       = "GitHub OIDC"

  attribute_mapping = {
    "google.subject"             = "assertion.sub"
    "attribute.repository"       = "assertion.repository"
    "attribute.repository_owner" = "assertion.repository_owner"
    "attribute.ref"              = "assertion.ref"
  }

  # Without this condition, any GitHub repository on the internet could mint
  # tokens for this pool.
  attribute_condition = "assertion.repository == '${var.github_repository}'"

  oidc {
    issuer_uri = "https://token.actions.githubusercontent.com"
  }
}

resource "google_service_account_iam_member" "github_impersonation" {
  service_account_id = google_service_account.deployer.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "principalSet://iam.googleapis.com/${google_iam_workload_identity_pool.github.name}/attribute.repository/${var.github_repository}"
}

# --- Deployer permissions ----------------------------------------------------

resource "google_project_iam_member" "deployer_run" {
  project = var.project_id
  role    = "roles/run.developer"
  member  = "serviceAccount:${google_service_account.deployer.email}"
}

# CI pushes images as the deployer identity.
resource "google_artifact_registry_repository_iam_member" "deployer_writer" {
  location   = google_artifact_registry_repository.images.location
  repository = google_artifact_registry_repository.images.name
  role       = "roles/artifactregistry.writer"
  member     = "serviceAccount:${google_service_account.deployer.email}"
}

# Required to deploy a job that runs as the job service account.
resource "google_service_account_iam_member" "deployer_acts_as_job" {
  service_account_id = google_service_account.job.name
  role               = "roles/iam.serviceAccountUser"
  member             = "serviceAccount:${google_service_account.deployer.email}"
}
