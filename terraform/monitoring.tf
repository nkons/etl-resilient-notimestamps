# =============================================================================
# Alerting: two policies, both emailing at WARNING severity.
#
#   (a) a pipeline run failed
#   (b) the destination table is stale: a run reported it unconfirmed for
#       table_freshness_alert_hours, or no run has reported on it in 25h
#
# Both are driven by log-based metrics rather than Cloud Run's built-in task
# metrics, because those only say whether the *container* ran, not whether the
# data landed.
#
# One caveat worth knowing before editing the filters: the application logs
# plain text to stdout, and Cloud Run labels everything on stdout as severity
# INFO regardless of the Python log level. Filtering on `severity>=ERROR` would
# therefore match nothing at all. These filters match on message text instead,
# which couples them to the log lines in `pipeline.py` - each one carries a
# comment pointing back here.
# =============================================================================

resource "google_monitoring_notification_channel" "email" {
  for_each = toset(var.alert_email_addresses)

  display_name = "${local.name_prefix} alerts (${each.value})"
  type         = "email"
  description  = "Warning emails for the DU chapters ETL."

  labels = {
    email_address = each.value
  }

  depends_on = [google_project_service.required]
}

locals {
  # Terraform-managed email channels, plus any channel created elsewhere
  # (PagerDuty, Slack) and passed in by ID.
  notification_channels = concat(
    [for channel in google_monitoring_notification_channel.email : channel.id],
    var.notification_channel_ids,
  )

  # No channels means nobody would be told, so the policies are not created.
  alerting_enabled = length(var.alert_email_addresses) + length(var.notification_channel_ids) > 0

  job_logs = <<-EOT
    resource.type="cloud_run_job"
    resource.labels.job_name="${google_cloud_run_v2_job.etl.name}"
  EOT
}

# Every condition selects a user log-based metric on this job, so the selector is
# written once.
locals {
  metric_filter = {
    for key, metric in {
      run_failures    = google_logging_metric.run_failures.name
      table_freshness = google_logging_metric.table_freshness.name
    } :
    key => "metric.type=\"logging.googleapis.com/user/${metric}\" AND resource.type=\"cloud_run_job\""
  }
}

# -----------------------------------------------------------------------------
# (a) The pipeline failed
# -----------------------------------------------------------------------------

# Matches `logger.error("run %s failed: ...")` in pipeline.py.
resource "google_logging_metric" "run_failures" {
  name        = "${local.name_prefix}-run-failures"
  description = "Count of failed ETL runs, parsed from the job's logs."

  filter = <<-EOT
    ${local.job_logs}
    textPayload:"failed"
  EOT

  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
    unit        = "1"
  }
}

resource "google_monitoring_alert_policy" "run_failed" {
  count = local.alerting_enabled ? 1 : 0

  display_name = "${local.name_prefix}: pipeline run failed"
  severity     = "WARNING"
  combiner     = "OR"

  conditions {
    display_name = "A run failed"

    condition_threshold {
      filter          = local.metric_filter.run_failures
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"

      aggregations {
        alignment_period   = "600s"
        per_series_aligner = "ALIGN_SUM"
      }
    }
  }

  notification_channels = local.notification_channels

  alert_strategy {
    # The pipeline retries on its own next run, so an incident that stops
    # recurring has resolved itself.
    auto_close = "86400s"
  }

  documentation {
    mime_type = "text/markdown"
    content   = <<-EOT
      **A DU chapters ETL run failed.**

      A *single* failure needs no action. The watermark only advances inside the
      transaction that commits data, so a failed run leaves the previous anchor
      intact and the next scheduled run resumes from exactly where the last
      successful one finished. Nothing is lost and nothing is duplicated.

      Act if failures repeat, or if the staleness alert also fires.

      Triage:

      ```
      gcloud run jobs executions list --job ${google_cloud_run_v2_job.etl.name} --region ${var.region}
      ```
      ```sql
      SELECT started_at, run_mode, error_type, error_message
      FROM etl_meta.recent_runs WHERE status = 'failed' LIMIT 5;
      ```

      Full runbook: `docs/operations.md`.
    EOT
  }
}

# -----------------------------------------------------------------------------
# (b) The destination table is stale
# -----------------------------------------------------------------------------

# Matches `logger.info("destination freshness_seconds=%s", ...)` in pipeline.py,
# which reports how long ago the source last confirmed the freshest live row.
resource "google_logging_metric" "table_freshness" {
  name        = "${local.name_prefix}-table-freshness-seconds"
  description = "Age in seconds of the most recently confirmed row in du.university_chapters."

  filter = <<-EOT
    ${local.job_logs}
    textPayload:"freshness_seconds="
  EOT

  value_extractor = "REGEXP_EXTRACT(textPayload, \"freshness_seconds=([0-9]+)\")"

  # Cloud Logging only accepts a value extractor on a DISTRIBUTION metric, and
  # the only aligners Cloud Monitoring allows on a DELTA distribution are
  # percentiles, which interpolate within a bucket. The alert threshold is
  # therefore itself a bucket boundary: a value below it always reads below it,
  # and one at or above it reads above it, whatever the interpolation.
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "DISTRIBUTION"
    unit        = "s"
  }

  bucket_options {
    explicit_buckets {
      bounds = [for f in [0, 0.25, 0.5, 1, 2, 4, 8] : f * local.freshness_alert_seconds]
    }
  }
}

# Cloud Monitoring limits absence conditions twice over: the duration to 23h30m,
# and the horizon (rolling window + duration) to 25h. The alert fires once no
# report has landed within the horizon, so it waits
# min(table_freshness_alert_hours, 25h) - at the defaults 25h, which still gives
# a daily run an hour's grace. The duration takes as much of the horizon as it
# may and the window takes the rest: 23h30m + 1h30m.
locals {
  freshness_alert_seconds  = var.table_freshness_alert_hours * 3600
  absence_horizon_seconds  = min(local.freshness_alert_seconds, 90000)
  absence_duration_seconds = min(local.absence_horizon_seconds - 3600, 84600)
  absence_window_seconds   = local.absence_horizon_seconds - local.absence_duration_seconds
}

resource "google_monitoring_alert_policy" "table_stale" {
  count = local.alerting_enabled ? 1 : 0

  display_name = "${local.name_prefix}: destination table not refreshed"
  severity     = "WARNING"
  combiner     = "OR"

  # Two ways the table goes stale, and they need different conditions: the
  # pipeline can keep running while the data ages, or it can stop reporting at
  # all. A threshold alone misses the second case, because "no data" is not a
  # threshold breach.
  conditions {
    display_name = "Reported freshness exceeds ${var.table_freshness_alert_hours}h"

    condition_threshold {
      filter          = local.metric_filter.table_freshness
      comparison      = "COMPARISON_GT"
      threshold_value = local.freshness_alert_seconds
      duration        = "0s"

      # Percentiles are the only aligners a DELTA distribution accepts. With one
      # run per window, the 99th is that run's value, to within its bucket.
      aggregations {
        alignment_period   = "3600s"
        per_series_aligner = "ALIGN_PERCENTILE_99"
      }
    }
  }

  conditions {
    display_name = "No freshness reported in ${local.absence_horizon_seconds / 3600}h"

    condition_absent {
      filter   = local.metric_filter.table_freshness
      duration = "${local.absence_duration_seconds}s"

      aggregations {
        alignment_period   = "${local.absence_window_seconds}s"
        per_series_aligner = "ALIGN_PERCENTILE_99"
      }
    }
  }

  notification_channels = local.notification_channels

  alert_strategy {
    auto_close = "86400s"
  }

  documentation {
    mime_type = "text/markdown"
    content   = <<-EOT
      **The DU chapters destination table has not been refreshed in
      ${var.table_freshness_alert_hours} hours.**

      This measures `last_seen_at` - when the source last *confirmed* a row -
      not `updated_at`. These chapters can genuinely go months without changing,
      so "unchanged" is not "stale".

      Likely causes, in order:

      1. The daily job is not running. Check Cloud Scheduler.
      2. Runs are failing. The failure alert should also have fired.
      3. Runs succeed but return nothing, e.g. the upstream layer was emptied or
         the `State` column convention changed. The empty-source gate blocks the
         soft deletes, so no data has been lost.

      ```
      gcloud scheduler jobs describe ${google_cloud_scheduler_job.daily.name} --location ${var.region}
      ```
      ```sql
      SELECT * FROM etl_meta.pipeline_health;
      ```

      Full runbook: `docs/operations.md`.
    EOT
  }

  lifecycle {
    precondition {
      # Freshness only resets when a run re-confirms the rows, so alerting at or
      # below one scheduling interval would flap on a healthy pipeline.
      condition     = var.table_freshness_alert_hours > var.schedule_interval_hours
      error_message = "table_freshness_alert_hours must exceed schedule_interval_hours, or a healthy pipeline alerts simply for not having reached its next run."
    }

    precondition {
      # The absence condition can look back at most 25h, so with runs further
      # apart it would fire in every gap between them.
      condition     = var.schedule_interval_hours * 3600 < local.absence_horizon_seconds
      error_message = "schedule_interval_hours must be below min(table_freshness_alert_hours, 25): Cloud Monitoring cannot wait longer than 25h for a missing report."
    }
  }
}
