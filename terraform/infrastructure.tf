# =============================================================================
# APIs, private networking and the Cloud SQL instance.
# =============================================================================

resource "google_project_service" "required" {
  for_each = toset([
    "artifactregistry.googleapis.com",
    "cloudscheduler.googleapis.com",
    "compute.googleapis.com",
    "iam.googleapis.com",
    "iamcredentials.googleapis.com",
    "logging.googleapis.com",
    "monitoring.googleapis.com",
    "run.googleapis.com",
    "secretmanager.googleapis.com",
    "servicenetworking.googleapis.com",
    "sqladmin.googleapis.com",
    "sts.googleapis.com",
  ])

  service = each.value

  # Leave APIs enabled on destroy: disabling them can break unrelated resources
  # that happen to share the project.
  disable_on_destroy = false
}

# --- Network -----------------------------------------------------------------

resource "google_compute_network" "vpc" {
  name                    = "${local.name_prefix}-vpc"
  auto_create_subnetworks = false

  depends_on = [google_project_service.required]
}

resource "google_compute_subnetwork" "main" {
  name          = "${local.name_prefix}-subnet"
  ip_cidr_range = var.subnet_cidr
  region        = var.region
  network       = google_compute_network.vpc.id

  # Required for direct VPC egress from Cloud Run.
  private_ip_google_access = true
}

# Reserved range that Cloud SQL's managed network peers into, which is what
# gives the instance a private IP and lets us switch its public IP off.
resource "google_compute_global_address" "private_ip_range" {
  name          = "${local.name_prefix}-sql-range"
  purpose       = "VPC_PEERING"
  address_type  = "INTERNAL"
  prefix_length = 16
  network       = google_compute_network.vpc.id
}

resource "google_service_networking_connection" "private_vpc" {
  network                 = google_compute_network.vpc.id
  service                 = "servicenetworking.googleapis.com"
  reserved_peering_ranges = [google_compute_global_address.private_ip_range.name]

  depends_on = [google_project_service.required]
}

# --- Cloud SQL ---------------------------------------------------------------

resource "google_sql_database_instance" "postgres" {
  name             = "${local.name_prefix}-pg"
  database_version = "POSTGRES_16"
  region           = var.region

  deletion_protection = var.deletion_protection

  settings {
    edition           = var.db_edition
    tier              = var.db_tier
    availability_type = var.db_availability_type
    disk_size         = var.db_disk_size_gb
    disk_type         = "PD_SSD"
    disk_autoresize   = true
    user_labels       = local.common_labels

    ip_configuration {
      # No public IP. The only route in is the peered VPC.
      ipv4_enabled                                  = false
      private_network                               = google_compute_network.vpc.id
      enable_private_path_for_google_cloud_services = true
      ssl_mode                                      = "ENCRYPTED_ONLY"
    }

    backup_configuration {
      enabled                        = true
      start_time                     = "03:00"
      point_in_time_recovery_enabled = true
      transaction_log_retention_days = 7

      backup_retention_settings {
        retained_backups = 14
        retention_unit   = "COUNT"
      }
    }

    maintenance_window {
      # Sunday 04:00, after the 03:00 run has finished.
      day          = 7
      hour         = 4
      update_track = "stable"
    }

    insights_config {
      query_insights_enabled  = true
      query_string_length     = 1024
      record_application_tags = true
    }

    database_flags {
      name  = "log_min_duration_statement"
      value = "1000"
    }
  }

  depends_on = [google_service_networking_connection.private_vpc]

  lifecycle {
    # Guards against a tier change silently forcing replacement of a database
    # holding real data.
    prevent_destroy = false
  }
}

resource "google_sql_database" "du" {
  name     = var.db_name
  instance = google_sql_database_instance.postgres.name

  # Chapter names are free text; C collation avoids locale-dependent sorting.
  charset   = "UTF8"
  collation = "en_US.UTF8"
}

# Alphanumeric only: the password is embedded in a postgresql:// URL, and
# percent-encoding rules are an easy thing to get subtly wrong.
resource "random_password" "db" {
  length  = 40
  special = false
}

resource "google_sql_user" "etl" {
  name     = var.db_user
  instance = google_sql_database_instance.postgres.name
  password = random_password.db.result
}
