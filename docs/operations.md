# Operations runbook

What to do when something pages you, and how to perform the routine tasks.

---

## First: is anything actually broken?

```bash
du-etl status
```

```
Pipeline           : du_university_chapters
Last success       : 2026-09-11 11:00:00+00:00
Hours since success: 0.42
Last reconcile     : 2026-09-11 00:00:00+00:00
OBJECTID anchor    : 412
Active chapters    : 12
Failures (24h)     : 0
```

Or in SQL, which works from any client:

```sql
SELECT * FROM etl_meta.pipeline_health;
SELECT * FROM etl_meta.recent_runs LIMIT 20;
```

`hours_since_success` is the number that matters. On the daily schedule it
should stay under about 26 hours, which is what the staleness alert checks.
Everything else is context.

In GCP:

```bash
gcloud run jobs executions list --job du-chapters-etl-dev-job --region europe-west2
gcloud logging read \
  'resource.type="cloud_run_job" resource.labels.job_name="du-chapters-etl-dev-job" textPayload:"failed"' \
  --limit 10 --format json
```

Filter on message text, not severity: the application logs plain text to stdout,
which Cloud Run records as `INFO` whatever the Python log level, so
`severity>=ERROR` matches nothing. This is the same match the failure alert uses.

For queries against the database itself, use Cloud SQL Studio; the README's
"Querying the database from the console" section has the credentials.

---

## The reassuring part

**A single failed run needs no action.**

Before it was recorded as failed, the run had already been retried: per HTTP
request, per database connection, and then the whole run up to
`DU_RETRY_ATTEMPTS` times with a few seconds between attempts. A failure in
`run_history` therefore means the failure outlasted all of that, or was
classified as permanent and not worth retrying.

The anchor only advances inside the transaction that commits data, so a failed
run leaves the previous anchor intact and the next scheduled run resumes from
exactly where the last successful one finished. Nothing is lost and nothing is
duplicated. Transient upstream failures self-heal within the hour.

Investigate when failures *repeat*, or when `hours_since_success` keeps climbing.
Note that a single failure now costs a whole day of freshness rather than an
hour, so a same-day manual `du-etl run` is often worth it once the cause is
understood.

---

## The two alerts

Terraform provisions two Cloud Monitoring policies, both emailing at `WARNING`
severity to every address in `alert_email_addresses`:

| Policy | Fires when | Section |
| --- | --- | --- |
| `pipeline run failed` | A run logged a failure in the last 10 minutes | below |
| `destination table not refreshed` | A run reported freshness over the threshold (26h), **or** no run has reported freshness for 25h | below |

Both read log-based metrics parsed from the job's own log lines, not Cloud Run's
task metrics — those only say the container ran, not that data landed. The
filters are therefore coupled to specific log messages in `pipeline.py`;
`tests/integration/test_alert_contracts.py` fails the build if either drifts.

---

## Alert: pipeline run failed

Find the reason first — it is recorded, not just logged:

```sql
SELECT started_at, run_mode, error_type, error_message
FROM etl_meta.recent_runs
WHERE status = 'failed'
ORDER BY started_at DESC
LIMIT 5;
```

| `error_type` | Meaning | Action |
| --- | --- | --- |
| `RetryableSourceError` | Source timed out or returned 5xx after every retry layer | Wait for the next run, or trigger one by hand. If it persists, check the ArcGIS service directly. |
| `OperationalError` | Database unreachable after the connection retries | Check Cloud SQL health and the VPC path. |
| `PermanentSourceError` | 4xx, or an ArcGIS in-band error | Usually schema drift or a changed URL. See below. |
| `DataQualityError` | A gate refused to publish | See the two gate sections below. |
| `MigrationError` | A migration was edited after being applied | See "Migration drift". |

### Checking the source by hand

```bash
du-etl healthcheck
```

Or directly:

```bash
curl -s -X POST \
  'https://services2.arcgis.com/5I7u4SJE1vUr79JC/ArcGIS/rest/services/UniversityChapters_Public/FeatureServer/0/query' \
  -d 'where=UPPER(State) IN (%27CA%27,%27CALIFORNIA%27)' \
  -d 'returnCountOnly=true' -d 'f=json'
```

Remember that this API returns **HTTP 200 on failure**, so read the body, not the
status code. An `{"error": …}` object means the query was rejected.

### Suspected schema drift

The layer definition lists the fields it exposes:

```bash
curl -s 'https://services2.arcgis.com/5I7u4SJE1vUr79JC/ArcGIS/rest/services/UniversityChapters_Public/FeatureServer/0?f=pjson' \
  | python3 -c 'import json,sys; print([f["name"] for f in json.load(sys.stdin)["fields"]])'
```

Expected: `OBJECTID`, `University_Chapter`, `City`, `State`, `ChapterID`,
`MEVR_RD`. If a field has been renamed or removed, update the constants at the
top of `src/du_chapters/extract.py` and the mapping in `transform.py`.

If an `EditDate` or `CreationDate` field has *appeared*, that is good news worth
acting on — see `docs/architecture.md` §8.

---

## Alert: destination table not refreshed

The policy has two conditions, and the email names the one that fired:

| Condition | Fires when | Default |
| --- | --- | --- |
| `Reported freshness exceeds 26h` | A run succeeded, but reported that the table has not been confirmed against the source for `table_freshness_alert_hours` | 26h |
| `No freshness reported in 25h` | No successful run has reported freshness at all: the job stopped, or every run is failing | 25h |

The second wait is the lesser of `table_freshness_alert_hours` and 25 hours,
because Cloud Monitoring cannot wait longer than 25 hours for missing data (its
limit on an absence condition's window plus duration).

The reported value is parsed from the job's logs into a distribution metric,
the only kind a log-based metric can extract a number into, and read back as
its 99th percentile. Percentiles are estimated within a bucket, so the metric's
bucket boundaries are multiples of the threshold, with the threshold itself as
one of them: a value below it can never read as above it.

Freshness measures `last_seen_at` — when the source last *confirmed* a row — not
`updated_at`. These chapters can go months without changing, so "unchanged" is
not "stale" and must not page anyone.

Check which of the three causes it is, in order:

```sql
-- 1 and 2: is the pipeline running, and succeeding?
SELECT * FROM etl_meta.pipeline_health;
SELECT started_at, status, rows_extracted FROM etl_meta.recent_runs LIMIT 10;
```

1. **The job is not running at all.** See the scheduler steps below.
2. **Runs are failing.** The failure alert should also have fired; triage that
   first.
3. **Runs succeed but return nothing** — `rows_extracted` is 0 on recent
   reconciles. The upstream layer was emptied, or the `State` column convention
   changed. No data has been lost: the empty-source gate blocks the soft
   deletes. Check the source directly with `du-etl healthcheck`.

A fourth, duller possibility: the thresholds are simply too tight. Both must
exceed `schedule_interval_hours` (24), or a healthy pipeline alerts simply for
not having reached its next run, and Terraform enforces both with preconditions.
The margins are small: two hours for the freshness threshold, and one hour for
the absence condition, which cannot be widened past 25 hours. If runs routinely
start more than an hour late, fix the lateness rather than muting the alert.
A schedule of 25 hours or longer cannot have an absence condition at all, and
Terraform refuses to plan one.

### The scheduler is not firing

```bash
gcloud scheduler jobs describe du-chapters-etl-dev-daily --location europe-west2
gcloud scheduler jobs run du-chapters-etl-dev-daily --location europe-west2   # force one
```

If the scheduler is healthy but executions are not starting, check that the
scheduler service account still holds `roles/run.invoker` on the job.

Once the cause is fixed, no catch-up is needed: the next run resumes from the
anchor, and every run is a full reconcile anyway. Trigger one immediately rather
than waiting for 03:00. For a long outage the pipeline promotes itself to a full
reconcile automatically (`catchup_after_gap`), because an unknown amount of
change may have been missed.

---

## `DataQualityError`: too many rows failed validation

The batch was refused and **nothing was published**. Look at what was rejected:

```sql
SELECT object_id, reason, payload
FROM etl_meta.rejected_rows
WHERE run_id = '<run_id from run_history>'
ORDER BY id
LIMIT 20;

-- Or the pattern across recent runs
SELECT reason, count(*)
FROM etl_meta.rejected_rows
WHERE created_at > now() - interval '7 days'
GROUP BY reason
ORDER BY 2 DESC;
```

| Dominant reason | Likely cause |
| --- | --- |
| `missing ChapterID` | Upstream published drafts, or renamed the field |
| `unrecognised State value` | A new convention, e.g. full names or a new territory |
| `missing geometry` | Chapters added without being placed on the map |
| `state … outside the configured scope` | The server-side WHERE clause is wrong |

If the data is genuinely valid and the validation is too strict, fix the
transform. If upstream published something broken, wait for them to correct it —
the gate is doing its job. To publish the good rows in the meantime, raise the
threshold for one run:

```bash
DU_MAX_REJECT_RATIO=0.5 du-etl run --mode full
```

---

## `DataQualityError`: upstream outage

```
full reconcile returned 0 rows while 12 are currently active.
Treating as an upstream outage and aborting rather than soft-deleting live data.
```

This gate exists to stop an upstream failure being mistaken for "everything was
deleted". Confirm what the source actually reports:

```bash
du-etl healthcheck
```

If the source genuinely now has zero chapters in scope — a real bulk deletion,
or the states were reconfigured — allow it explicitly:

```bash
DU_MIN_RECONCILE_ROWS=0 du-etl run --mode full
```

Only do that once you are certain. It will soft-delete every in-scope chapter.

---

## Runs keep reporting `skipped`

A previous run still holds the advisory lock. Usually a run genuinely takes
longer than the interval; occasionally a container was killed without releasing
the session.

```sql
SELECT run_id, started_at, now() - started_at AS running_for
FROM etl_meta.run_history
WHERE status = 'running'
ORDER BY started_at DESC;
```

A row stuck in `running` with no live execution behind it is an orphan; the lock
is session-scoped and is released automatically when the connection dies. Verify
nothing is actually connected:

```sql
SELECT pid, state, query_start, left(query, 80)
FROM pg_stat_activity
WHERE datname = current_database() AND pid <> pg_backend_pid();
```

If a genuine session is stuck, terminate it: `SELECT pg_terminate_backend(<pid>);`

---

## Migration drift

```
migration 001_init has changed since it was applied.
Add a new migration instead of editing an applied one.
```

An applied migration file was edited. The database still has the *original*
schema; the file no longer describes it. Revert the file and add a new numbered
migration with the change. Only if you are certain the edit was cosmetic and the
schema already matches:

```sql
-- Accept the new checksum. Verify the live schema first.
DELETE FROM etl_meta.schema_migrations WHERE version = '001_init';
```

then re-run `du-etl migrate`, which will re-apply it (the SQL is written to be
idempotent, but confirm before doing this on anything that holds real data).

---

## Backfilling a gap

To fill windows with no successful run:

```bash
# Always look first
du-etl backfill --start 2026-09-01 --end 2026-09-08 --plan-only

# Then fill only the gaps
du-etl backfill --start 2026-09-01 --end 2026-09-08
```

In GCP, run it as a one-off override of the job:

```bash
gcloud run jobs execute du-chapters-etl-dev-job \
  --region europe-west2 --wait \
  --args=backfill,--start,2026-09-01,--end,2026-09-08
```

Notes:

- Backfill **upserts**, so running it twice is harmless.
- It **never soft-deletes**, so it cannot remove chapters that are live today.
- It does **not** move the anchor unless you pass `--advance-watermark`, and even
  then it can only move forwards.
- Because the source has no history, each window re-reads the current snapshot.
  Backfilling closes the audit gap and ensures the data is current; it does not
  reconstruct what the source looked like at that past moment, because that
  information does not exist anywhere.

Use `--continue-on-error` for long periods where you would rather collect all
failures than stop at the first.

---

## Routine tasks

### Retry a run by hand

```bash
# More patience than the default, for a source that is recovering slowly
du-etl run --retries 5 --retry-delay 10
```

Retries only apply to transient failures. A `DataQualityError` fails on the
first attempt by design.

### Force a reconcile now

```bash
du-etl run --mode full
```

Use after any upstream change you know about — a bulk edit, a correction, a
deletion — rather than waiting up to 24 hours for the scheduled one.

### Preview without committing

```bash
du-etl run --dry-run
```

Does all the work, reports the counts, rolls back. Recorded as `skipped`, so it
never makes a window look covered.

### Change the scope

```bash
# In Terraform, permanently
states = "CA,OR,WA"
```

After widening the scope, force a reconcile so the new states are picked up
immediately rather than only as new `OBJECTID`s appear.

Narrowing the scope will soft-delete the removed states on the next reconcile,
which is correct but worth expecting.

### Roll back a deployment

CD rolls back automatically if the post-deploy smoke execution fails.

To go back to an earlier release, re-run the CD workflow with that version. It
resolves the tag to its commit, deploys that image and does not create a new
version:

```bash
gh workflow run cd.yml -f version=v1.4.2
```

What is currently deployed, and which release it corresponds to:

```bash
gcloud run jobs describe du-chapters-etl-dev-job --region europe-west2 \
  --format 'value(template.template.containers[0].image)'   # ends in the commit SHA

git tag --points-at <sha>      # the version that SHA was released as
git rev-list -n1 v1.4.2        # the SHA a version was released from
```

Or bypass CI entirely, deploying by commit SHA:

```bash
gcloud run jobs update du-chapters-etl-dev-job \
  --region europe-west2 \
  --image europe-west2-docker.pkg.dev/PROJECT/REPO/OWNER/NAME:<previous-sha>
```

Because the job resource sets `ignore_changes` on the image, Terraform will not
revert any of this on its next apply.

### Inspect what a run actually saw

Staging retains the raw source payload for `DU_STAGING_RETENTION_DAYS` (7):

```sql
SELECT object_id, chapter_id, source_payload
FROM du_raw.university_chapters_staging
WHERE run_id = '<run_id>'
LIMIT 10;
```

---

## Recovering the destination table

The destination is fully reproducible from the source; nothing in it is
original data.

```sql
-- Optional: start clean
TRUNCATE du.university_chapters;
DELETE FROM etl_meta.pipeline_state WHERE pipeline_name = 'du_university_chapters';
```

```bash
du-etl run --mode full
```

With no anchor, the run plans itself as `initial_load` and rebuilds everything.
Run history is preserved, so the audit trail of what happened survives the
rebuild.

For a point-in-time restore of the whole instance, Cloud SQL has PITR enabled
with 7 days of transaction logs and 14 retained backups.
