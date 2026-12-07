# Architecture

How the pipeline works, why it is built this way, and where the design would
have to change.

---

## 1. The source, and the constraint it imposes

The dataset page at `gis.ducks.org/datasets/du-university-chapters` is an ArcGIS
Hub front end. The actual API is the feature service behind it:

```
https://services2.arcgis.com/5I7u4SJE1vUr79JC/ArcGIS/rest/services/UniversityChapters_Public/FeatureServer/0
```

| Property | Value |
| --- | --- |
| Features | 177 |
| Fields | `OBJECTID`, `University_Chapter`, `City`, `State`, `ChapterID`, `MEVR_RD` |
| Geometry | Point, WGS84 (4326) |
| `maxRecordCount` | 1000 |
| Layer type | Hosted **view**, read-only (`Query`, `ConvertFormat`, `GetEstimates`) |
| Edit tracking | **None** |

Three properties of this API drive the design.

**It has no edit-timestamp column.** No `EditDate`, no `CreationDate`, no editor
tracking of any kind. The conventional incremental filter,
`WHERE EditDate > :watermark`, is not a query this service can answer — it would
be rejected as an invalid field reference. Section 3 covers what the pipeline
does instead.

**It reports errors with HTTP 200.** A failed query returns status 200 with an
`{"error": {"code": …, "message": …}}` body. Checking `response.status_code`
alone silently treats failures as empty result sets, which in a pipeline that
soft-deletes on absence is a data-loss bug. `ArcGISClient._raise_for_inband_error`
inspects every body.

**Every response is capped at `maxRecordCount`,** with truncation flagged by
`exceededTransferLimit`. Paging is mandatory even though the layer currently
holds 177 rows.

### Field mapping

| Source field | Destination column |
| --- | --- |
| `ChapterID` | `chapter_id` (primary key) |
| `University_Chapter` | `chapter_name` |
| `City` | `city` |
| `State` | `state` (normalised to a two-letter code) |
| `geometry.x` / `geometry.y` | `longitude` / `latitude` |
| `OBJECTID` | `object_id` (the incremental anchor) |

`MEVR_RD` (regional director) is a staff name. It is deliberately not loaded:
nothing downstream needs it, and copying personal data into a new system without
a purpose is a liability, not a feature (data minimisation).

`outFields` is pinned to an explicit list rather than `*`, so upstream schema
drift surfaces as a clear error instead of quietly changing what gets loaded.

### The `State` filter

The `State` column is free text on a hosted view, so nothing guarantees the
convention. The WHERE clause therefore matches both forms, case-insensitively:

```sql
UPPER(State) IN ('CA', 'CALIFORNIA')
```

and the transform layer normalises whatever comes back to a two-letter code.
Matching both is cheaper than discovering the convention changed when a run
silently returns zero rows. The state codes are validated as exactly two
alphabetic characters in *both* `Settings` and `build_state_where` before being
interpolated into SQL.

---

## 2. Data flow

```mermaid
flowchart TD
    A[Cloud Scheduler<br/>daily 03:00] --> B[Cloud Run Job]
    B --> C{Advisory lock<br/>acquired?}
    C -->|no| D[Exit 0, status=skipped]
    C -->|yes| E[Read anchor<br/>etl_meta.pipeline_state]
    E --> F{Plan mode}
    F -->|incremental| G[Extract OBJECTID > anchor]
    F -->|full reconcile| H[Extract whole snapshot]
    G --> I[Validate + hash]
    H --> I
    I --> J{Quality gates}
    J -->|fail| K[Exit 1, anchor untouched]
    J -->|pass| L[BEGIN]
    L --> M[COPY into staging]
    M --> N[Upsert into destination]
    N --> O[Soft-delete missing<br/>reconcile only]
    O --> P[Advance anchor]
    P --> Q[COMMIT]
```

Extraction and validation happen **outside** the write transaction. Holding a
transaction open across network I/O would pin a connection and hold locks for
the duration of an unpredictable HTTP call.

---

## 3. Incremental strategy

### What the anchor is

`etl_meta.pipeline_state` holds one row per pipeline with three components:

| Column | Meaning |
| --- | --- |
| `last_success_at` | `window_end` of the last successful run. The next run starts here. |
| `last_object_id` | Highest `OBJECTID` ingested. The server-side incremental filter. |
| `last_full_reconcile_at` | When a full snapshot was last compared. |

Two anchors are needed because they answer different questions.
`last_success_at` answers "which time windows are covered?", which is what
backfill gap detection and freshness alerting need. `last_object_id` answers
"what do I ask the source for?", which is the only incremental filter this API
supports.

### Mode planning

`windows.plan_mode` decides, and records its reason in `run_history`:

| Condition | Mode | Reason |
| --- | --- | --- |
| No anchor yet | full | `initial_load` |
| No reconcile recorded | full | `no_previous_reconcile` |
| Reconcile older than `reconcile_interval_hours` | full | `reconcile_due` |
| Anchor older than `catchup_threshold_hours` | full | `catchup_after_gap` |
| Otherwise | incremental | `incremental` |

On the shipped defaults — daily runs, a 20-hour reconcile interval — the third
row always matches, so **every scheduled run is a full reconcile** and the
incremental path is dormant. Three reasons that is the right default here:

* A reconcile is two HTTP requests at 177 rows, the same as an incremental run.
  The filter saves nothing worth having.
* Edits and deletions are visible the same day rather than up to a reconcile
  interval late.
* Freshness (`last_seen_at`) only advances when rows are re-read, so a longer
  reconcile interval would force the staleness alert out to match it. Reconciling
  daily is what keeps that alert tight at 26 hours.

The interval is deliberately *below* the schedule rather than equal to it: at
exactly 24 hours, a few seconds of run-to-run jitter flips the mode between full
and incremental. Raising `reconcile_interval_hours` above the schedule brings the
incremental path back, which is the right move once a full snapshot stops being
one page.

The catch-up rule matters. After a long outage, trusting the `OBJECTID` anchor
would mean silently skipping every edit and deletion that happened during the
gap. Re-syncing fully is the safe response to an unknown amount of missed change.

### Why an `OBJECTID` anchor is sound for inserts

ArcGIS `OBJECTID` is a monotonically increasing, server-assigned identity.
`OBJECTID > n` therefore reliably finds rows added since the pipeline last ran.
It says nothing about rows *modified* since then — hence the reconcile.

### Paging

Pages are walked by **keyset** (`OBJECTID > cursor`), not `resultOffset`. Offset
paging on a layer that is being written to can skip rows: if a row is inserted
early in the ordering between page 1 and page 2, everything shifts and one row
falls through the gap. Keyset paging is immune to that, costs nothing extra, and
is tested by `test_uses_keyset_paging_not_offsets`.

A `max_pages` guard converts a source that always claims truncation from an
infinite loop into a clear error.

### Change detection

Every record carries a SHA-256 `row_hash` over its business columns. The upsert
skips rows whose hash is unchanged:

```sql
ON CONFLICT (chapter_id) DO UPDATE SET …
WHERE t.row_hash IS DISTINCT FROM EXCLUDED.row_hash OR t.is_deleted
```

This keeps `updated_at` meaningful: it records when a chapter actually changed,
not when the pipeline last ran. Coordinates are rounded to 7 decimal places
(~1 cm) before hashing so floating-point noise does not present as a change every
hour. `last_seen_at` is maintained by a separate statement, because freshness
("the source confirmed this row") is a different question from change ("the row
is different now").

---

## 4. The correctness guarantee

> **The anchor advances if and only if the data it describes is committed.**

Staging, the upsert, the soft deletes and the anchor advance all happen inside a
single transaction. A crash, a network failure, a killed container or a failed
quality gate at any point leaves the previous anchor intact, and the next
scheduled run resumes from the last genuinely successful point. There is no
window in which the pipeline believes it has loaded data that it has not.

This is enforced by `test_a_failed_run_leaves_the_anchor_untouched`.

Run history is deliberately written on a **separate autocommit connection**, so
that the record of a failure survives the rollback of the data transaction. The
split is: the anchor is correctness-critical and atomic with the data; run
history is observability and best-effort.

### Connection handling

Both connections are opened in autocommit mode with every write wrapped in an
explicit `transaction()` block. This is not stylistic — see §9, bugs 1 and 2.

---

## 5. Schema design

Three schemas make the raw/curated/control boundary visible in the catalogue:

- **`du_raw`** — staging. `UNLOGGED`, because its contents are always
  reproducible from the source; that trades crash durability for materially less
  WAL. Keyed `(run_id, object_id)` so runs cannot collide, and it retains the raw
  source payload as `jsonb` for audit and replay.
- **`du`** — the destination plus the `active_university_chapters` view that
  consumers should read.
- **`etl_meta`** — anchor, run history, rejected rows, health views.

### Deletes are soft

A reconcile marks absent chapters `is_deleted = true` rather than removing them.
A chapter disappearing from an upstream view is usually a data-management event,
not a statement that it never existed, and the history is frequently the
interesting part. The view hides them; the table keeps them; a returning chapter
is simply un-deleted.

### Deduplication

`ChapterID` is nullable free text on a hosted view, so uniqueness is not
guaranteed. The upsert de-duplicates with `DISTINCT ON (chapter_id) … ORDER BY
chapter_id, object_id DESC` — highest `OBJECTID` wins, on the basis that the
newer feature is the survivor. Rows with no `ChapterID` at all are quarantined
rather than dropped.

### Migrations

A ~60-line forward-only runner rather than Alembic. The schema is authored in
SQL, there are no ORM models to autogenerate from, and this avoids a dependency
plus a second migration history to reason about. It keeps the parts that matter
in production: ordered application, one transaction per migration, a recorded
history, and **checksum drift detection** so an edited migration is reported
rather than silently ignored.

---

## 6. Error handling

Errors are classified as **retryable** or **permanent**, because that
distinction decides whether another attempt is worth anything:

| Condition | Classification |
| --- | --- |
| Timeout, connection reset, protocol error | Retryable |
| HTTP 429, HTTP 5xx | Retryable |
| ArcGIS in-band error, code ≥ 500 or 429 | Retryable |
| HTTP 4xx | Permanent |
| ArcGIS in-band error, code < 500 | Permanent |
| Non-JSON body (usually a proxy error page) | Retryable |
| Malformed feature, missing `OBJECTID` | Permanent |

Retries use exponential backoff with jitter (tenacity), capped attempts, and
every backoff is logged so retry storms are visible. Permanent errors fail fast
rather than burning the scheduler's retry budget.

Exit codes carry the same distinction outward: `0` means do not retry, `1` means
retry is worthwhile, `2` means the configuration is wrong.

---

## 7. Data quality gates

Two gates run before anything is published, both of which exist because the
alternative failure mode is silent and destructive.

**Reject ratio.** Invalid rows are quarantined into `etl_meta.rejected_rows`
with a specific reason and the raw payload, so one malformed chapter never blocks
the other 176. But if more than `DU_MAX_REJECT_RATIO` (default 5%) fail, that is
a systemic upstream change rather than bad luck, and the run fails without
publishing.

**Empty-source guard.** A full reconcile that returns zero rows would soft-delete
the entire table. Far more likely, the upstream service is broken. If a reconcile
returns fewer than `DU_MIN_RECONCILE_ROWS` while rows are currently live, the run
aborts. Tested by `test_an_empty_source_cannot_wipe_live_data`.

A soft count check also runs: the row count is fetched before the scan and a
mismatch is logged as a warning, not an error, since the layer can legitimately
change between the two calls.

---

## 8. Concurrency and backfill

### Overlapping runs

Each run takes a PostgreSQL advisory lock keyed on the pipeline name (BLAKE2b,
not `hash()`, which is randomised per process). If a slow run is still going when
the scheduler fires again, the second run records `skipped` and exits `0` — no
retry storm, no two runs racing through the same staging table.

### Backfill

The honest framing: **the source has no history to query**, so it is not possible
to ask for "rows as they were between two dates". A backfill therefore replays
*ingestion windows*:

- re-reads the full in-scope snapshot for each window;
- records each replay against its historical window, which is what closes the gap
  for auditing and for `--only-missing` detection;
- upserts, so re-running is idempotent;
- **never soft-deletes** — a historical window has no authority over what is live
  today;
- leaves the anchor alone by default, and `GREATEST` means even
  `--advance-watermark` cannot move it backwards.

Gap detection requires *total* containment: a window half-covered by a run that
failed part way through still needs replaying.

If the source ever gains an edit-timestamp field, only `Backfiller._run_window`
needs to change. Everything else already works in terms of windows.

---

## 9. Three bugs worth recording

All three were caught by running the integration suite against a real
PostgreSQL 16. All three would have passed against a mocked database, and two of
them would have reached production looking healthy.

**1. Migrations re-applied on every run.** psycopg3 opens an implicit transaction
on the first statement of a non-autocommit connection. Each
`with conn.transaction():` therefore became a *savepoint* of one long outer
transaction that was never committed, so the `schema_migrations` inserts were
rolled back when the connection closed. Fixed by forcing autocommit in the
runner, making each migration a genuine `BEGIN`/`COMMIT`.

**2. The same flaw in the load path, with worse consequences.** In `full` mode
the empty-source gate calls `active_count()` *before* the write transaction
opens. That read started an implicit transaction, which demoted the entire
stage/upsert/anchor block to a savepoint — and discarded **every full reconcile**
on connection close. Incremental runs committed normally, so the pipeline would
have looked healthy for 23 hours and then quietly lost the reconcile, which is
precisely the run that carries updates and deletions. Fixed by making the data
connection autocommit with explicit transaction blocks.

**3. Dry runs polluted gap detection.** A `--dry-run` recorded `status =
'success'` in `run_history`, so a later `backfill --only-missing` would consider
those windows covered and skip them — windows whose data had been deliberately
rolled back. Dry runs now record `skipped`.

The general lesson: the interesting bugs in a data pipeline live in transaction
boundaries, and transaction boundaries cannot be tested against a mock.

---

## 10. Trade-offs

| Decision | Rationale | Cost |
| --- | --- | --- |
| Reconcile every 24h | Only way to see edits and deletes on this source | Up to 24h staleness for edits |
| Full snapshot per reconcile | Trivial at 177 rows | Does not scale to millions |
| Soft deletes | Preserves history | Table grows; consumers must use the view |
| `UNLOGGED` staging | Much less WAL | Truncated after a crash (acceptable: reproducible) |
| Custom migration runner | No dependency, SQL-first | No downgrades, no autogeneration |
| Daily schedule at 03:00 | Comfortably ahead of this dataset's change rate | A change made at 04:00 waits ~23 hours |
| Cloud Run Job | No idle cost, clean exit-code semantics | 15-minute practical ceiling per run |
| `ignore_changes` on image | CI and Terraform stop fighting | Terraform state does not reflect the live tag |

### The daily schedule

Worth stating plainly: 177 university chapters do not change often. The layer's
last edit date was months before this was written, so a daily run at 03:00 is
comfortably ahead of the real change rate, and each one costs two HTTP requests.

03:00 UTC is chosen rather than local time: a cron in a DST-observing zone either
skips a run or runs twice on the changeover days, and neither is worth the
convenience of a friendlier hour.

The cost of daily is latency. A chapter edited at 04:00 is not in the warehouse
until the following 03:00. If that ever matters, the schedule is one Terraform
variable, and `reconcile_interval_hours` should move with it so it stays below
the new cadence.

### Where this design breaks

The full-snapshot reconcile is the scaling limit. It is fine into the low
hundreds of thousands of rows. Beyond that:

- push for an `EditDate` field upstream, which makes true incremental possible
  and deletes the reconcile entirely;
- or reconcile in `OBJECTID` ranges, one slice per run, so a full pass completes
  over a day rather than in one execution;
- or compare only `OBJECTID` + hash via `outStatistics` before pulling full rows.

The single-container, single-connection load path is also a limit. At volume,
staging should be partitioned by run and loaded in parallel batches, and the
destination should be partitioned by state.

---

## 11. What I would add next

In rough priority order:

1. **Freshness exported from the database, not parsed from logs.** The staleness
   alert reads a number out of a log line, which works but has costs: it is
   coupled to the message wording (a contract test guards that), it must be a
   distribution metric read back as a percentile, and Cloud Monitoring's 25-hour
   limit on absence conditions leaves a daily schedule only an hour's grace.
   Writing `hours_since_success` from `etl_meta.pipeline_health` as a custom
   gauge metric would remove all three.
2. **Data contract tests against the live API**, running on a schedule separate
   from CI, asserting that the six expected fields still exist with the expected
   types. Schema drift on a source you do not own should page someone before it
   breaks a run.
3. **A `dbt`-style downstream layer** if consumers start needing joins and
   aggregates, rather than growing views in migrations.
4. **PostGIS**, if anyone needs spatial queries. Coordinates are stored as plain
   doubles today, which keeps the image and the local setup simple; a migration
   adding a `geography(Point, 4326)` column and a GiST index is straightforward
   when there is a reason for it.
5. **Multi-environment Terraform.** The current layout is a single root module
   parameterised by `.tfvars`. Real multi-environment use wants either workspaces
   or a module extracted with thin per-environment roots.
