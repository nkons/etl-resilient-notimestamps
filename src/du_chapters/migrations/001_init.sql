-- =============================================================================
-- 001_init.sql - schemas, control plane, staging and destination tables.
--
-- Layout:
--   etl_meta : control plane (watermark, run history, rejected rows)
--   du_raw   : landing/staging area, one partition of rows per run
--   du       : curated destination consumed by downstream users
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS etl_meta;
CREATE SCHEMA IF NOT EXISTS du_raw;
CREATE SCHEMA IF NOT EXISTS du;

-- -----------------------------------------------------------------------------
-- Control plane
-- -----------------------------------------------------------------------------

-- One row per pipeline. This is the "anchor" the scheduler resumes from.
CREATE TABLE IF NOT EXISTS etl_meta.pipeline_state (
    pipeline_name          text PRIMARY KEY,
    last_success_at        timestamptz,
    last_object_id         bigint      NOT NULL DEFAULT 0,
    last_full_reconcile_at timestamptz,
    last_run_id            uuid,
    updated_at             timestamptz NOT NULL DEFAULT now()
);

COMMENT ON TABLE etl_meta.pipeline_state IS
    'Resume anchor. Advanced only inside the same transaction that commits data, '
    'so a failed run always leaves the previous anchor intact.';
COMMENT ON COLUMN etl_meta.pipeline_state.last_success_at IS
    'window_end of the last successful run. The next run starts here.';
COMMENT ON COLUMN etl_meta.pipeline_state.last_object_id IS
    'Highest source OBJECTID ingested. Used as the server-side incremental filter.';
COMMENT ON COLUMN etl_meta.pipeline_state.last_full_reconcile_at IS
    'Last time a full snapshot was compared. The source exposes no edit timestamp, '
    'so updates and deletes are only observable during a reconcile.';

-- Append-only audit of every attempt, successful or not.
CREATE TABLE IF NOT EXISTS etl_meta.run_history (
    run_id               uuid PRIMARY KEY,
    pipeline_name        text        NOT NULL,
    run_mode             text        NOT NULL,
    trigger_source       text        NOT NULL DEFAULT 'manual',
    status               text        NOT NULL,
    window_start         timestamptz NOT NULL,
    window_end           timestamptz NOT NULL,
    rows_extracted       integer     NOT NULL DEFAULT 0,
    rows_rejected        integer     NOT NULL DEFAULT 0,
    rows_staged          integer     NOT NULL DEFAULT 0,
    rows_inserted        integer     NOT NULL DEFAULT 0,
    rows_updated         integer     NOT NULL DEFAULT 0,
    rows_soft_deleted    integer     NOT NULL DEFAULT 0,
    source_max_object_id bigint,
    started_at           timestamptz NOT NULL DEFAULT now(),
    finished_at          timestamptz,
    duration_ms          integer,
    error_type           text,
    error_message        text,
    CONSTRAINT run_history_status_check
        CHECK (status IN ('running', 'success', 'failed', 'skipped')),
    CONSTRAINT run_history_mode_check
        CHECK (run_mode IN ('incremental', 'full', 'backfill')),
    CONSTRAINT run_history_window_check
        CHECK (window_end >= window_start)
);

CREATE INDEX IF NOT EXISTS run_history_pipeline_window_idx
    ON etl_meta.run_history (pipeline_name, window_start DESC);

-- Supports "find the windows that already succeeded" during backfill gap detection.
CREATE INDEX IF NOT EXISTS run_history_pipeline_status_idx
    ON etl_meta.run_history (pipeline_name, status, window_end DESC);

-- Rows that failed validation are quarantined rather than silently dropped.
CREATE TABLE IF NOT EXISTS etl_meta.rejected_rows (
    id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id        uuid        NOT NULL,
    pipeline_name text        NOT NULL,
    object_id     bigint,
    reason        text        NOT NULL,
    payload       jsonb       NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS rejected_rows_run_idx
    ON etl_meta.rejected_rows (run_id);

-- -----------------------------------------------------------------------------
-- Staging
-- -----------------------------------------------------------------------------

-- UNLOGGED: staging content is always reproducible from the source, so we trade
-- crash durability for materially less WAL traffic.
CREATE UNLOGGED TABLE IF NOT EXISTS du_raw.university_chapters_staging (
    run_id         uuid             NOT NULL,
    object_id      bigint           NOT NULL,
    chapter_id     text             NOT NULL,
    chapter_name   text             NOT NULL,
    city           text,
    state          text             NOT NULL,
    longitude      double precision NOT NULL,
    latitude       double precision NOT NULL,
    row_hash       text             NOT NULL,
    source_payload jsonb            NOT NULL,
    extracted_at   timestamptz      NOT NULL,
    PRIMARY KEY (run_id, object_id)
);

COMMENT ON TABLE du_raw.university_chapters_staging IS
    'Per-run landing zone. Retained for a short window to support debugging and '
    'replay; purged by the pipeline according to DU_STAGING_RETENTION_DAYS.';

-- -----------------------------------------------------------------------------
-- Destination
-- -----------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS du.university_chapters (
    chapter_id    text PRIMARY KEY,
    object_id     bigint           NOT NULL,
    chapter_name  text             NOT NULL,
    city          text,
    state         text             NOT NULL,
    longitude     double precision NOT NULL,
    latitude      double precision NOT NULL,
    row_hash      text             NOT NULL,
    is_deleted    boolean          NOT NULL DEFAULT false,
    first_seen_at timestamptz      NOT NULL DEFAULT now(),
    last_seen_at  timestamptz      NOT NULL DEFAULT now(),
    updated_at    timestamptz      NOT NULL DEFAULT now(),
    last_run_id   uuid,
    CONSTRAINT chapters_state_check     CHECK (char_length(state) = 2),
    CONSTRAINT chapters_longitude_check CHECK (longitude BETWEEN -180 AND 180),
    CONSTRAINT chapters_latitude_check  CHECK (latitude BETWEEN -90 AND 90)
);

COMMENT ON COLUMN du.university_chapters.row_hash IS
    'Hash of the business columns. Lets the upsert skip no-op writes so '
    'updated_at is a true change timestamp.';
COMMENT ON COLUMN du.university_chapters.is_deleted IS
    'Soft delete. Set when a full reconcile no longer sees the chapter in the source.';

CREATE UNIQUE INDEX IF NOT EXISTS university_chapters_object_id_key
    ON du.university_chapters (object_id);

CREATE INDEX IF NOT EXISTS university_chapters_state_idx
    ON du.university_chapters (state)
    WHERE NOT is_deleted;

-- Downstream consumers read the view, which hides soft-deleted rows and exposes
-- the coordinate pair in the shapes people usually want.
CREATE OR REPLACE VIEW du.active_university_chapters AS
SELECT
    chapter_id,
    chapter_name,
    city,
    state,
    latitude,
    longitude,
    format('POINT(%s %s)', longitude, latitude) AS wkt_point,
    last_seen_at,
    updated_at
FROM du.university_chapters
WHERE NOT is_deleted;
