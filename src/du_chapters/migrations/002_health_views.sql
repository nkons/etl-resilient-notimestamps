-- =============================================================================
-- 002_health_views.sql - read-only views used by operators, alerting and the
-- `du-etl status` command. Keeping these in SQL means the same definitions are
-- available to dashboards and ad-hoc queries, not just the application.
-- =============================================================================

-- Freshness and the current anchor, in one row per pipeline.
CREATE OR REPLACE VIEW etl_meta.pipeline_health AS
SELECT
    s.pipeline_name,
    s.last_success_at,
    s.last_object_id,
    s.last_full_reconcile_at,
    EXTRACT(EPOCH FROM (now() - s.last_success_at)) / 3600.0 AS hours_since_success,
    EXTRACT(EPOCH FROM (now() - s.last_full_reconcile_at)) / 3600.0
        AS hours_since_reconcile,
    (
        SELECT count(*)
        FROM etl_meta.run_history r
        WHERE r.pipeline_name = s.pipeline_name
          AND r.status = 'failed'
          AND r.started_at > now() - interval '24 hours'
    ) AS failures_last_24h,
    (
        SELECT count(*)
        FROM du.university_chapters c
        WHERE NOT c.is_deleted
    ) AS active_chapter_count
FROM etl_meta.pipeline_state s;

COMMENT ON VIEW etl_meta.pipeline_health IS
    'Single-row-per-pipeline freshness summary. hours_since_success is the metric '
    'to alert on: it should never exceed roughly two scheduling intervals.';

-- Most recent attempts, for `du-etl status` and incident triage.
CREATE OR REPLACE VIEW etl_meta.recent_runs AS
SELECT
    run_id,
    pipeline_name,
    run_mode,
    trigger_source,
    status,
    window_start,
    window_end,
    rows_extracted,
    rows_inserted,
    rows_updated,
    rows_soft_deleted,
    rows_rejected,
    duration_ms,
    started_at,
    error_type,
    error_message
FROM etl_meta.run_history
ORDER BY started_at DESC;
