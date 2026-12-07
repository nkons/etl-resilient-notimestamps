# DU University Chapters ETL

**Incremental ETL from a source that cannot tell you what changed.**

A production-grade pipeline that keeps a PostgreSQL table in step with a public ArcGIS feature
service, plus the cloud platform around it. It runs daily as a Cloud Run Job. All of its
infrastructure is Terraform. Deploys need no stored keys and roll back on their own. The alerts
are tested like the rest of the code.

The dataset is deliberately small: Ducks Unlimited's university chapters, filtered to
California. This repository is about the engineering around it: what happens when the source
has no change tracking, when it fails while answering HTTP 200, when a run dies half way, when
two runs overlap, when a week of runs is missing, or when a deploy goes bad. Each of these
failure modes has a defined outcome and a test that pins it. The ones that need a human also
have an alert and a runbook entry.

> **Case study.** The problem this project solves (requirements and target architecture) is in
> [PROBLEM.md](PROBLEM.md), with a map from each requirement to the code that implements it.
> For the reasoning behind the key decisions in ten minutes, read the
> [design tour](docs/design-tour.md).
>
> **Status.** It ran daily on Google Cloud until that project was decommissioned. The Terraform
> is kept as it was deployed, and the CI/CD workflows differ only in action versions, so the
> platform can be stood up again in any GCP project. CI needs no cloud project at all, and the
> local setup needs only Docker.

```mermaid
flowchart LR
    subgraph GH[GitHub Actions]
        CI["CI<br/>lint, strict types,<br/>tests vs PostgreSQL"]
        CD["CD<br/>version, build, deploy by SHA,<br/>smoke run, auto-rollback"]
    end
    subgraph GCP["Google Cloud (all Terraform)"]
        AR[(Artifact Registry)]
        SCH[Cloud Scheduler<br/>daily 03:00 UTC]
        JOB[Cloud Run Job]
        SM[Secret Manager]
        SQL[(Cloud SQL PostgreSQL 16<br/>private IP only)]
        MON[Cloud Monitoring<br/>2 alert policies]
    end
    SRC["ArcGIS feature service<br/>public, no edit timestamps"]
    CD -- keyless WIF --> AR
    CD -- update image --> JOB
    AR --> JOB
    SCH --> JOB
    SM -- DSN --> JOB
    JOB -- extract --> SRC
    JOB -- "stage, upsert, anchor<br/>in one transaction" --> SQL
    JOB -- logs --> MON
    MON --> OC[Email / PagerDuty]
```

---

## The challenge: a source with no timestamps

Most incremental pipelines rest on one query:

```sql
SELECT * FROM source WHERE EditDate > :watermark
```

This source cannot answer it. The layer is
[`UniversityChapters_Public/FeatureServer/0`](https://services2.arcgis.com/5I7u4SJE1vUr79JC/ArcGIS/rest/services/UniversityChapters_Public/FeatureServer/0),
a read-only hosted view with six fields (`OBJECTID`, `University_Chapter`, `City`, `State`,
`ChapterID`, `MEVR_RD`). It has no `EditDate`, no `CreationDate` and no editor tracking. You
cannot ask it what changed since yesterday; it can only tell you what is there now.

That one fact shapes the whole design. Each kind of change needs a different detector:

| Change in the source | Detected by | How |
| --- | --- | --- |
| New chapter | Every run | `OBJECTID > anchor`, filtered server-side. `OBJECTID` is server-assigned and only ever increases, so it reliably finds inserts. |
| Edited chapter | The reconcile | Full snapshot, compared row by row on a SHA-256 hash of the business columns |
| Deleted chapter | The reconcile | Missing from the snapshot → soft-deleted (un-deleted if it comes back) |

### Two anchors, because they answer different questions

`etl_meta.pipeline_state` holds the resume point:

| Anchor | Question it answers | Used by |
| --- | --- | --- |
| `last_object_id` | What do I ask the source for? | The only incremental filter this API supports |
| `last_success_at` | Which time windows are covered? | Backfill gap detection, freshness alerting |
| `last_full_reconcile_at` | When was a full snapshot last compared? | Mode planning |

### Choosing the mode on each run

`windows.plan_mode` picks the mode and records its reason in `run_history`:

| Condition | Mode | Reason |
| --- | --- | --- |
| No anchor yet | full | `initial_load` |
| No reconcile recorded | full | `no_previous_reconcile` |
| Last reconcile older than `DU_RECONCILE_INTERVAL_HOURS` | full | `reconcile_due` |
| Anchor older than `DU_CATCHUP_THRESHOLD_HOURS` (48) | full | `catchup_after_gap` |
| Otherwise | incremental | `incremental` |

The reconcile interval defaults to **20 hours, below the 24-hour schedule, so every daily run is
a full reconcile.** This is deliberate:

- At 177 rows a reconcile costs one extra page of HTTP, so skipping it saves nothing worth
  having.
- Edits and deletions show up the same day, not a reconcile interval late.
- Freshness (`last_seen_at`) only advances when rows are re-read, so reconciling daily is what
  keeps the staleness alert tight.
- It is *below* the schedule, not equal to it. At exactly 24 hours, a few seconds of
  run-to-run jitter would flip the mode between full and incremental. A Terraform precondition
  rejects any setting where the interval is not below the schedule.

Raising the interval above the schedule brings the incremental path back, which is the right
move once a full snapshot stops being one page. The catch-up rule covers the other direction:
after a long outage, trusting the `OBJECTID` anchor would silently skip every edit and deletion
made during the gap, so the pipeline re-syncs fully instead.

### Change detection that keeps `updated_at` honest

The upsert writes a row only when its hash has changed:

```sql
ON CONFLICT (chapter_id) DO UPDATE SET …
WHERE t.row_hash IS DISTINCT FROM EXCLUDED.row_hash OR t.is_deleted
```

So `updated_at` records when a chapter actually *changed*, not when the pipeline last ran.
Coordinates are rounded to 7 decimal places (about 1 cm) before hashing, so floating-point noise
never shows up as a change. `last_seen_at` is maintained separately, because "the source
confirmed this row" (freshness) is a different question from "the row is different now"
(change).

### The hidden risk: absence means deletion

Comparing snapshots has a dangerous side effect. **Absence means deletion, so every upstream
failure becomes a possible mass deletion.** An empty response, a truncated page or an error
read as "no rows" would soft-delete the whole table. The pipeline closes each path:

- **Errors on HTTP 200.** ArcGIS reports a failed query as status 200 with an
  `{"error": …}` body. Checking only the status code would read the failure as an empty result,
  which in a pipeline that deletes on absence is a data-loss bug. Every response body is
  inspected.
- **Empty-source guard.** A reconcile that returns fewer than `DU_MIN_RECONCILE_ROWS` while rows
  are live is treated as an upstream outage: the run aborts instead of deleting.
- **Complete pages.** Pages are walked by keyset (`OBJECTID > cursor`), not offset, so a row
  inserted mid-scan cannot shift the pages and drop a row through the gap. A `max_pages` guard
  turns a source that always claims truncation into an error instead of an infinite loop.
- **Backfills and incremental runs never soft-delete.** Only a full reconcile has the authority
  to say a row is gone.

### Pinned by tests

These are integration tests against a real PostgreSQL:

- `test_an_edit_is_invisible_to_incremental_but_caught_by_reconcile`: the trade-off itself.
- `test_a_disappearing_row_is_soft_deleted_not_erased` and `test_a_returning_row_is_undeleted`.
- `test_an_empty_source_cannot_wipe_live_data`.
- `test_incremental_never_soft_deletes` and `test_backfill_never_soft_deletes`.
- `test_in_band_error_on_http_200_is_surfaced` and `test_uses_keyset_paging_not_offsets`
  (unit tests, with mocked HTTP).

### Where this design stops scaling

The full-snapshot reconcile is the ceiling. It is fine into the low hundreds of thousands of
rows; [Designing for scale](#designing-for-scale) sets out what changes beyond that. If the
source ever gains an edit timestamp, only the extract filter and `Backfiller._run_window` need
to change. Everything else already works in terms of windows.

---

## Production engineering at a glance

| Concern | How it is handled | Proof |
| --- | --- | --- |
| **Correctness** | The resume anchor advances in the same transaction as the data, so a failed run cannot lose or skip anything | `test_a_failed_run_leaves_the_anchor_untouched` |
| **Change detection** | `OBJECTID` anchor for inserts, daily hash-based reconcile for edits and deletions | `test_an_edit_is_invisible_to_incremental_but_caught_by_reconcile` |
| **Data quality** | Invalid rows quarantined with a reason; reject-ratio gate; empty-source guard | `test_a_few_bad_rows_are_quarantined_and_the_rest_load`, `test_an_empty_source_cannot_wipe_live_data` |
| **Retries** | Five layers, each small. Errors are classified, and only transient ones are retried | [`tests/unit/test_retry.py`](tests/unit/test_retry.py), `test_a_quality_gate_is_never_retried` |
| **Concurrency** | PostgreSQL advisory lock: an overlapping run exits `0` as `skipped` instead of racing | `test_an_overlapping_run_is_skipped_not_raced` |
| **Backfill** | Window replay with gap detection: idempotent, never soft-deletes, the anchor can only move forward | `test_advancing_the_anchor_can_never_move_it_backwards`, `test_partial_coverage_still_counts_as_a_gap` |
| **Alerting** | Run failed; table stale (threshold *or* absence). Contract tests keep the alert filters in step with the log lines they match | `test_a_failing_run_emits_a_line_that_filter_matches` |
| **Infrastructure as code** | Terraform for Cloud Run, Scheduler, Cloud SQL, Artifact Registry, Secret Manager, VPC, IAM, Workload Identity Federation (WIF) and monitoring, with preconditions that reject inconsistent settings | [`terraform/`](terraform) |
| **CI/CD** | Version from Conventional Commits, deploy by commit SHA, smoke execution, automatic rollback, release tag only after success | [`.github/workflows/`](.github/workflows) |
| **Security** | No long-lived keys; database with no public IP, TLS-only; least-privilege identities; non-root container; personal data not loaded | [Security](#security) |
| **Schema safety** | Forward-only migrations with checksum drift detection; source fields pinned explicitly | `test_an_edited_migration_is_reported_not_ignored` |
| **Operability** | Exit codes for schedulers, `status` and `healthcheck` commands, run history and health views in SQL, a runbook entry for every alert | [`docs/operations.md`](docs/operations.md) |

---

## How it stays correct

### A failed run cannot lose or skip data

> **The anchor advances if and only if the data it describes is committed.**

```
ArcGIS feature service  ──►  extract  ──►  validate  ──►  du_raw.*_staging
                                                                │
                                                          upsert │ (one transaction)
                                                                ▼
                                                    du.university_chapters
                                                                │
                                                    etl_meta.pipeline_state
                                                     (the resume anchor)
```

Staging (a bulk `COPY`), the upsert, the soft deletes and the anchor advance all happen in **one
transaction**. A crash, a killed container or a failed quality gate at any point leaves the
previous anchor intact, and the next run resumes from the last real success. The pipeline never
believes it has loaded data that it has not. This is also what makes the result effectively
exactly-once: extraction is at-least-once, the writes are idempotent, and the anchor is atomic.

Extraction and validation run *outside* that transaction, so no connection or lock is held
across an unpredictable HTTP call. Run history is written on a **separate autocommit
connection**, so the record of a failure survives the rollback of the data it failed to load. A
server-side `statement_timeout` means a pathological query fails the run cleanly instead of
hanging until the platform kills it.

The integration suite runs against a real PostgreSQL 16, and it caught three bugs that a mocked
database would have hidden. In two of them psycopg3's implicit transactions quietly turned the
load into a savepoint that was discarded when the connection closed, and in one of those, every
full reconcile was lost while incremental runs looked healthy. All three are written up in
[`docs/architecture.md` §9](docs/architecture.md#9-three-bugs-worth-recording). The general
lesson: the interesting bugs in a data pipeline live in transaction boundaries, and transaction
boundaries cannot be tested against a mock.

### Consuming a third-party API defensively

> Assume the API will lie to you. A 200 status does not mean success, and a short page does not
> mean the end of the data.

- **Errors on HTTP 200, and keyset paging:** see
  [the hidden risk](#the-hidden-risk-absence-means-deletion) above.
- **An explicit request contract.** `outFields` is an explicit list, not `*`, so a renamed
  upstream column fails loudly instead of quietly changing what gets loaded. The output
  coordinate system (`outSR=4326`) is explicit. Queries go by POST, so long `WHERE` clauses never
  hit URL length limits. Connect and read timeouts are set, and every request carries an
  identifying User-Agent.
- **A tolerant, safe filter.** `State` is free text, so the server-side filter matches both
  conventions, `UPPER(State) IN ('CA', 'CALIFORNIA')`, and the transform normalises the result to
  a two-letter code. Codes are validated as two letters before they are interpolated.
- **An error taxonomy.** Timeouts, 429, 5xx, in-band codes of 500 or above, and non-JSON proxy
  pages are *retryable*. Other 4xx responses, in-band codes below 500 and malformed features are
  *permanent*. The full table is in
  [architecture.md §6](docs/architecture.md#6-error-handling).
- **Ports and adapters.** `models.py` declares a `SourceClient` protocol, and the pipeline
  depends on that rather than on the ArcGIS client. Only `cli.py`, the composition root, imports
  `extract`, so `extract.py` is the only module that knows the ArcGIS schema. A renamed upstream
  field is a one-file change, and a second source is a new adapter, not a new pipeline. The test
  double is declared as a `SourceClient` and `mypy` checks the tests too, so a fake that drifts
  from the real client fails the build.

### Quality gates: nothing bad is published

- **Quarantine, not crash.** Invalid rows go to `etl_meta.rejected_rows` with a specific
  reason and the raw payload, so one malformed chapter never blocks the other 176.
- **Reject-ratio gate.** If more than `DU_MAX_REJECT_RATIO` (5%) fail, that is a systemic
  upstream change, not bad luck, and the run fails without publishing.
- **Empty-source guard.** A reconcile that comes back empty while rows are live is an outage,
  not a mass deletion (see [above](#the-hidden-risk-absence-means-deletion)).
- **Duplicates resolved deterministically.** `ChapterID` is nullable free text upstream.
  `DISTINCT ON (chapter_id) … ORDER BY object_id DESC` keeps the newest feature, and rows with
  no ID are quarantined.
- **A count cross-check.** The row count is fetched before a full scan and compared with what
  arrived. A mismatch is logged as a warning, not an error, because the layer can legitimately
  change between the two calls.

### Retries: layered, bounded, and only where a retry can help

Five layers, innermost first. Each covers a failure the one inside it cannot. They
**multiply**, so each is deliberately small:

| Layer | Attempts | Backoff | Covers |
| --- | --- | --- | --- |
| HTTP request | 5 | 1s, exponential + jitter, cap 30s | Timeout, 5xx, 429, an ArcGIS in-band 500 |
| Database connection | 3 | 2s, exponential + jitter, cap 10s | Cloud SQL failover, restart, connection reset |
| Whole run | 3 | 5s, doubling, cap 60s | A transient failure that survived the two above |
| Cloud Run task | 1 | platform | OOM kill, crash, preempted node |
| Cloud Scheduler | 2 | 30s–300s | The job failed to start at all |

Only transient failures are retried. `errors.is_retryable` is the single place that decides. It
deliberately excludes data quality failures, permanent 4xx errors, bad configuration and
integrity violations: those fail the same way on every attempt, so retrying would only delay
the alert. Every retry is a separate entry in `etl_meta.run_history`, so a failure that a retry
fixed is still visible.

Exit codes carry the same distinction to the scheduler: `0` do not retry (including a run
skipped because another holds the lock), `1` failed and retrying is worthwhile, `2` the
configuration is wrong and retrying will not help.

### Concurrency and idempotency

Each run takes a PostgreSQL advisory lock keyed on the pipeline name. The key is a BLAKE2b hash,
not Python's `hash()`, which is randomised per process. If a slow run is still going when the
scheduler fires again, the second run records `skipped` and exits `0`: no retry storm, and no
two runs racing through the same staging table. Every write is an upsert, so replaying any run
or window is harmless.

### Backfill when the source has no history

The source cannot answer "what did the rows look like between two dates", so a backfill replays
**ingestion windows**:

- it re-reads the current in-scope snapshot for each window and records it against that
  historical window, which closes the gap for auditing and for gap detection;
- it **upserts**, so re-running is idempotent;
- it **never soft-deletes**, because a historical window has no authority over what is live
  today;
- it leaves the anchor alone by default, and even `--advance-watermark` goes through
  `GREATEST`, so the anchor can never move backwards.

Gap detection requires *total* coverage: a window only half covered by a run that failed
part way through still needs replaying. Dry runs are recorded as `skipped`, so they never make a
window look covered.

### Observability: alerts on data, tested like code

Terraform provisions two Cloud Monitoring policies at `WARNING` severity, sent by email and to
any existing PagerDuty or Slack channels. Each alert carries its triage steps in the
notification itself:

| Policy | Fires when |
| --- | --- |
| Pipeline run failed | A run logged a failure |
| Destination table not refreshed | A run reported the table unconfirmed for over 26h, **or** no run has reported at all for 25h |

The design choices behind them:

- **Log-based metrics, not Cloud Run's task metrics.** Those say whether the *container* ran,
  not whether the *data* landed.
- **Message text, not severity.** Cloud Run records stdout as `INFO` whatever the Python log
  level, so `severity>=ERROR` would match nothing. The filters match message text instead, and
  [`test_alert_contracts.py`](tests/integration/test_alert_contracts.py) fails the build if a
  log line and its filter drift apart.
- **Threshold *and* absence.** A threshold alone misses the worst case, a job that stopped
  running entirely, because missing data never breaches a threshold.
- **Freshness is `last_seen_at`, not `updated_at`.** These chapters can go months without
  changing. "Unchanged" is not "stale" and must not page anyone.
- **Thresholds that cannot contradict the schedule.** Cloud Monitoring cannot wait more than 25
  hours for missing data, and a threshold shorter than the schedule would page a healthy
  pipeline. Terraform preconditions refuse both mistakes at plan time.
- **A number read safely from logs.** A log-based metric can only extract a number into a
  distribution, read back as a percentile and estimated within a bucket. The bucket boundaries
  are multiples of the threshold, with the threshold itself as one of them, so a value below it
  can never read as above it.

Outside the alerts, the audit trail is **queryable in SQL**: `etl_meta.run_history` records every
attempt with its mode, the reason for that mode, row counts and `error_type`, alongside the
`recent_runs` and `pipeline_health` views and the quarantined rows. `du-etl status` answers "is
anything broken?" in one command. On the database side, Cloud SQL Query Insights is on and
statements slower than a second are logged.

The design follows the questions asked during an incident: is it broken, since when, what did it
see, and what do I do? Each has a command or a query, and every `error_type` maps to an action in
the [operations runbook](docs/operations.md).

### Security

- **No long-lived credentials anywhere.** GitHub Actions authenticates to Google Cloud through
  Workload Identity Federation (WIF). The provider's `attribute_condition` accepts tokens only
  from this repository, so no other GitHub repository can mint credentials for it. Docker pushes
  through a credential helper using the same short-lived token; there is no registry password.
- **A private database.** Cloud SQL has no public IP; the job reaches it over a peered VPC,
  with `PRIVATE_RANGES_ONLY` egress. TLS is required (`ssl_mode = ENCRYPTED_ONLY`).
- **Secrets stay in Secret Manager.** Terraform generates a 40-character password, assembles
  the connection string and stores it as a secret. The job reads it at start-up. Nothing
  sensitive goes into environment files, images or CI.
- **Least privilege.** There are three service accounts: job, scheduler and deployer. Each holds
  only what it needs, and grants are scoped to the single secret, the single registry and the
  single job rather than the whole project.
- **Hardened image.** Multi-stage build: the runtime image holds only the virtualenv and runs as
  an unprivileged user with no login shell.
- **Input handling.** State codes are validated as exactly two letters, both in settings and
  again where the `WHERE` clause is built, before they are interpolated into a query.
- **Data minimisation.** The source exposes a staff member's name (`MEVR_RD`). It is
  deliberately not loaded, because nothing downstream needs it.
- **Supply chain.** Dependabot covers pip, Docker, GitHub Actions and Terraform, with two
  deliberate holds: the image's Python moves only together with CI's, and a major Google provider
  upgrade needs a plan against a real project. Images are
  deployed by immutable commit SHA, and carry build provenance attestations when the repository
  is public.
- **A known caveat.** The database password is also in Terraform state, so the state bucket
  must be access-controlled like the secret itself.

### Infrastructure as code

Terraform in [`terraform/`](terraform) provisions everything:

- **Cloud Run Job**: run-to-completion, no idle cost, and exit codes the scheduler understands.
- **Cloud Scheduler**: daily at 03:00 (`0 3 * * *`) in UTC, so daylight-saving changes cannot
  cause a duplicate or missing run.
- **Cloud SQL for PostgreSQL 16**: private IP only, with daily backups and point-in-time
  recovery. The edition is set explicitly: PostgreSQL 16 otherwise defaults to Enterprise Plus,
  which rejects shared-core tiers such as `db-f1-micro`.
- **Artifact Registry**: the private registry that CI pushes to and Cloud Run pulls from.
  Cleanup policies keep the last 20 images and delete anything older than 30 days.
- **Workload Identity Federation, Secret Manager, IAM, VPC and Cloud Monitoring**: as described
  above.

Application deploys and infrastructure changes are separate on purpose. The job resource sets
`ignore_changes` on its container image, so CD owns the image and Terraform owns everything
else, and a later `terraform apply` never reverts a deploy.

### CI/CD

| Workflow | Trigger | Does |
| --- | --- | --- |
| `ci.yml` | PR, push to main | ruff, strict mypy, tests against PostgreSQL, image build and smoke test, `terraform fmt -check` and `validate` |
| `cd.yml` | every merge to main | Resolve the next version, build and push to Artifact Registry, deploy to Cloud Run, run once as a smoke test, roll back on failure, then tag the commit |
| `infra.yml` | changes under `terraform/` | Plan on PR (posted as a comment), apply on merge behind a protected environment |

- **Versioning.** The next version comes from the latest `vX.Y.Z` tag and the commits since it.
  `feat:` bumps the minor version, `feat!:` or a `BREAKING CHANGE:` footer bumps the major, and
  anything else bumps the patch.
- **Tag last.** The tag is pushed only **after** a successful deploy and smoke test, so a version
  tag means "this reached production and worked", not merely "this built".
- **Deploy by SHA.** Images carry three tags: the commit SHA, the version and `latest`. Cloud
  Run is always deployed by **SHA**, because the version tag can move: if a deploy fails before
  its tag is pushed, the next merge computes the same version for a different commit.
- **Rollback.** CD records the running image before deploying and restores it if the smoke
  execution fails. To redeploy an earlier release, run the CD workflow manually with its
  version.
- **Safe on a fresh fork.** Publish and deploy skip themselves until `GCP_PROJECT_ID` is set, so
  a new repository runs CI without failing on credentials that do not exist.

### Cost

The Cloud Run Job is billed only while it runs, a few seconds a day. Cloud SQL uses the
smallest shared-core tier, zonal, and is the main cost. The registry deletes old images by
policy, `deletion_protection` is off in the dev example, and `terraform destroy` removes
everything.

---

## Designing for scale

This is sized for today's workload on purpose, with the breaking point and the path past it
written down. The full-snapshot reconcile is the ceiling: it is fine into the low hundreds of
thousands of rows. Beyond that:

- **Source side.** Push upstream for an `EditDate` field or change data capture (CDC), which
  gives true incremental loads and removes the reconcile. Failing that, reconcile in `OBJECTID`
  ranges, one slice per run, or compare `OBJECTID` and hash through `outStatistics` before pulling
  full rows.
- **Parallel extraction.** Keyset ranges shard naturally: Cloud Run `task_count` with
  `CLOUD_RUN_TASK_INDEX` gives each task its own range. A client-side token bucket and a
  concurrency cap respect rate limits, and 429 is already retryable.
- **Stream, don't hold in memory.** A run currently holds its features in memory. At volume,
  pages go to a GCS landing zone as Parquet, which also gives durable replay.
- **Load.** Partition staging by run, run parallel `COPY` batches, and partition the destination
  by state or hash. Or move the curated layer to **BigQuery** with `MERGE`, and keep Postgres as
  the transactional control plane.
- **Orchestration.** One pipeline on a schedule fits a Cloud Run Job. Dozens of pipelines with
  dependencies call for Airflow/Composer or Dagster. The code is already orchestrator-agnostic:
  a CLI with meaningful exit codes.
- **From one pipeline to a platform.** State and the lock are keyed by `pipeline_name`, and
  sources sit behind a protocol. That is the skeleton of a config-driven framework, where a new
  source means a new adapter, not a new pipeline.
- **Data contracts.** Scheduled contract tests against the live API, kept separate from CI, so
  schema drift pages someone *before* it breaks a run.

---

## Engineering standards

- **Types.** `mypy --strict` over `src` *and* `tests`, so test fakes cannot drift from the real
  interfaces. Settings are typed pydantic models validated at start-up, so bad configuration
  fails fast.
- **Lint.** ruff with bugbear, `BLE` (no blind `except`) and `DTZ` (timezone-aware datetimes
  only), plus a format check. Deprecation warnings are errors.
- **Tests as specifications.** Unit tests do no I/O and run in about two seconds. Integration
  tests run against a real PostgreSQL 16, in CI as a service container. Test names state the
  guarantee they pin.
- **Migrations.** Forward-only SQL, one transaction per migration, checksum drift detection,
  applied by the job itself on the first run after a deploy (`run --migrate`).
- **Decisions written down with their cost.** [architecture.md](docs/architecture.md) has a
  trade-off table (decision, rationale, cost) and says where the design breaks. Bugs are written
  up with their root cause and the lesson. Code comments explain *why*, not *what*.
- **Guardrails over guidance.** Terraform preconditions, alert contract tests, migration
  checksums and pinned source fields make the wrong thing fail loudly, rather than relying on
  people to remember rules.
- **Pragmatism.** Alembic, Airflow and PostGIS were each considered and turned down until there
  is a reason for them.

---

## Design FAQ

**It is 177 rows. Why all this engineering?**
Consumers' trust does not depend on row count. Each mechanism is small, and they are the
patterns that carry over to large pipelines. What did not earn its place, such as Airflow,
Alembic and PostGIS, was left out.

**Why not Airflow or Composer?**
It is one job on one schedule. An always-on orchestrator adds cost and operational surface for
a single DAG. The CLI and its exit codes keep the code portable for when there are enough
pipelines to justify one.

**Why PostgreSQL, not BigQuery?**
Upserts, transactions and advisory locks on a small dataset. At scale the curated layer moves to
BigQuery and Postgres stays as the control plane.

**Isn't a daily full reconcile wasteful?**
At this size it costs the same two HTTP calls as an incremental run, shows edits the same day,
and keeps the freshness alert tight. Changing it is one setting, once a snapshot is more than
one page.

**What if the source returns nothing, or an error with HTTP 200?**
In-band errors are detected and classified. An empty reconcile while rows are live trips the
empty-source guard, so nothing is deleted.

**How do you know the data is *correct*, not just loaded?**
Validation with quarantine, the reject-ratio gate, row-hash change detection, a count check
against the source, the freshness alert, and pinned fields against schema drift.

**Is it exactly-once?**
Extraction is at-least-once and the writes are idempotent (a keyed upsert plus a row hash). The
atomic anchor makes the result effectively exactly-once.

**How is schema evolution handled?**
Upstream, pinned fields fail loudly and the field mapping lives in one adapter. Downstream,
forward-only migrations with drift detection, applied on deploy.

**What would I do differently?**
Structured logging and per-environment Terraform modules from day one.

**What was the hardest bug?**
A psycopg3 implicit transaction that turned the load into a savepoint and silently discarded
every full reconcile, while incremental runs looked healthy. It is written up in
[architecture.md §9](docs/architecture.md#9-three-bugs-worth-recording).

---

## Known gaps and next steps

None of these affects data correctness; they are about running the pipeline across
environments and teams.

| Gap | Next step |
| --- | --- |
| `infra.yml` is not usable yet: it needs a Terraform identity with broader rights, and the per-environment tfvars are gitignored | Separate deploy and Terraform identities; per-environment roots with a promotion gate |
| Alerts parse log text | Structured JSON logs with real severities, and a freshness gauge metric read from `etl_meta.pipeline_health` |
| Single-environment Terraform | Extract a module with thin dev and prod roots, and promote dev to prod with approval |
| No container scanning: the Trivy step was removed from CI | Reinstate it, pinned by SHA, or use GCP Artifact Analysis |
| The database password is in Terraform state; `prevent_destroy` is off | IAM database authentication, so no password exists; `prevent_destroy` for production |
| Alerts go to email only by default | Route them to PagerDuty or Slack; `notification_channel_ids` already supports it |
| Schema drift is caught only when a run fails | Scheduled contract tests against the live API, separate from CI |
| No formal service level | A freshness SLO, and OpenTelemetry traces across extract and load |

---

## Running locally

The whole pipeline runs on a laptop. You need no cloud account, no cloud resources and no
credentials: the Ducks Unlimited feature service is public.

### What you need

**With Docker (recommended).** Python, PostgreSQL and every dependency live inside the images.

| | Version | Check |
| --- | --- | --- |
| Docker Engine or Docker Desktop | 24+ | `docker --version` |
| Docker Compose | v2 | `docker compose version` |
| `make` | any | `make --version` |

`make` ships with macOS (Xcode command line tools) and most Linux distributions. On Windows use
WSL2, or run the `docker compose` commands from the Makefile directly. Allow roughly 600 MB of
disk for the images.

**Without Docker.**

| | Version | Check |
| --- | --- | --- |
| Python | 3.12+ | `python3 --version` |
| PostgreSQL | 16+, running | `psql --version` |

**Either way**, the pipeline needs outbound HTTPS to `services2.arcgis.com`. It calls the live
public feature service on every run. There is no API key and no account, but a corporate proxy
or VPN that blocks it will stop the run; see troubleshooting below.

### With Docker

```bash
git clone https://github.com/nkons/etl-resilient-notimestamps.git && cd etl-resilient-notimestamps
cp .env.example .env          # optional; every default works as-is
make run
```

`make run` starts PostgreSQL 16, waits for its health check, builds the image, applies the
migrations and runs the pipeline once. The first run is a full load, because there is no anchor
yet:

```json
{
  "mode": "full",
  "status": "success",
  "rows_extracted": 12,
  "rows_inserted": 12,
  "rows_updated": 0
}
```

Then look at what landed:

```bash
make status        # the anchor, freshness and recent runs
make psql          # a shell on the database
```
```sql
SELECT chapter_id, chapter_name, city, state, latitude, longitude
FROM du.active_university_chapters
ORDER BY chapter_name;

SELECT * FROM etl_meta.pipeline_health;   -- freshness and the resume anchor
SELECT * FROM etl_meta.recent_runs;       -- every attempt, successful or not
```

Run it a second time and it writes nothing: the anchor persisted and the source has not changed.
It still reports `full`, because the reconcile interval sits below the daily schedule (see
[above](#choosing-the-mode-on-each-run)).

To watch it run on a schedule, as Cloud Scheduler would:

```bash
make scheduler     # daily loop in the background
make logs          # follow it
make down          # stop everything and delete the database volume
```

The loop sleeps a day between runs, so set `SCHEDULER_SLEEP_SECONDS=30` in `.env` to watch it
cycle. `make help` lists every target.

### Without Docker

```bash
# 1. A database
createdb du

# 2. The package
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# 3. Point it at the database and go
export DU_DATABASE_URL="postgresql://localhost:5432/du"
du-etl migrate
du-etl run
du-etl status
```

`du-etl healthcheck` checks both dependencies, the database and the source API, and tells you
which one is failing.

### Troubleshooting

| Symptom | Cause | Fix |
| --- | --- | --- |
| `Bind for 0.0.0.0:5432 failed: port is already allocated` | You already run PostgreSQL locally | Set `POSTGRES_PORT=5433` in `.env` |
| `Cannot connect to the Docker daemon` | Docker is not running | Start Docker Desktop, or `sudo systemctl start docker` |
| `UNHEALTHY source: ... HTTP 403` or a timeout | No egress to `services2.arcgis.com` | Check proxy/VPN. `du-etl healthcheck` confirms whether it is the source or the database |
| `Configuration error: DU_DATABASE_URL is not set` (exit 2) | Running outside Compose without exporting it | `export DU_DATABASE_URL=...` |
| A run reports `"mode": "incremental"` and zero rows | Normal: nothing new upstream | Force a full comparison with `du-etl run --mode full` |
| `make: command not found` | Windows without WSL | Use WSL2, or run the `docker compose` commands from the Makefile |

---

## Usage

| Command | What it does |
| --- | --- |
| `du-etl migrate` | Apply pending migrations. Idempotent. |
| `du-etl run` | Run once, resuming from the anchor. Picks its own mode. |
| `du-etl run --mode full` | Force a reconcile. |
| `du-etl run --dry-run` | Do all the work, report it, roll back. |
| `du-etl run --retries 5 --retry-delay 10` | Override the retry policy for one invocation. |
| `du-etl backfill --start … --end …` | Replay a period, window by window. |
| `du-etl status` | Anchor, freshness, recent runs. |
| `du-etl healthcheck` | Check the database and the source API. |

### Backfill

```bash
# What would run, without running it
du-etl backfill --start 2026-09-01 --end 2026-09-08 --plan-only

# Fill only the windows with no successful run (the default)
du-etl backfill --start 2026-09-01 --end 2026-09-08

# Replay everything in the period, in 6-hour windows
du-etl backfill --start 2026-09-01 --end 2026-09-08 --window-hours 6 --all-windows
```

See [Backfill when the source has no history](#backfill-when-the-source-has-no-history) for what
a backfill can and cannot do here, and pass `--advance-watermark` only when you mean it.

---

## Configuration

Every setting is an environment variable prefixed `DU_`, validated at start-up by
[`config.py`](src/du_chapters/config.py), so a misconfigured deployment fails immediately with a
clear message instead of halfway through a run. The full list with defaults is in
[`.env.example`](.env.example). The ones that matter:

| Variable | Default | Purpose |
| --- | --- | --- |
| `DU_DATABASE_URL` | none | **Required.** Postgres connection string. |
| `DU_STATES` | `CA` | Two-letter codes, comma separated. `CA,OR,WA` also works. |
| `DU_SCHEDULE_INTERVAL_MINUTES` | `1440` | The daily cadence; also the default backfill window size. |
| `DU_RECONCILE_INTERVAL_HOURS` | `20` | How often a run is promoted to a full reconcile. Below the schedule, so every run is. |
| `DU_CATCHUP_THRESHOLD_HOURS` | `48` | Anchor older than this → reconcile instead of increment. |
| `DU_RETRY_ATTEMPTS` | `3` | Attempts at the whole run on a transient failure. |
| `DU_RETRY_DELAY_SECONDS` | `5` | Wait before the first retry, doubling thereafter. |
| `DU_MAX_REJECT_RATIO` | `0.05` | Fail the run if more rows than this fail validation. |
| `DU_MIN_RECONCILE_ROWS` | `1` | Refuse a reconcile returning fewer rows while data is live. |

---

## Data model

Three schemas, so the boundary between raw, curated and control data is visible in the
catalogue, not only in the code.

**`du.university_chapters`**: the destination, keyed on `chapter_id`.

| Column | Notes |
| --- | --- |
| `chapter_id` | Primary key, from `ChapterID` |
| `chapter_name` | From `University_Chapter` |
| `city`, `state` | `state` normalised to a two-letter code |
| `longitude`, `latitude` | WGS84, requested explicitly with `outSR=4326` |
| `row_hash` | Business-column hash; drives change detection |
| `is_deleted` | Soft delete, set by a reconcile |
| `first_seen_at`, `last_seen_at`, `updated_at` | `updated_at` means *changed*, not *last run* |

Read `du.active_university_chapters` rather than the table directly: it hides soft-deleted rows
and exposes `wkt_point` alongside the coordinate pair.

**`du_raw.university_chapters_staging`**: the per-run landing zone. `UNLOGGED` (its contents
can always be re-read from the source, so it trades crash durability for much less WAL), keyed
`(run_id, object_id)`, and keeps the raw source payload for replay and audit.

**`etl_meta`**: `pipeline_state` (the anchor), `run_history` (every attempt), `rejected_rows`
(quarantined rows), plus the `pipeline_health` and `recent_runs` views.

Migrations are a ~60-line forward-only runner rather than Alembic: the schema is written in SQL
and there are no ORM models. It keeps what matters in production: ordered application, one
transaction per migration, a recorded history, and checksum drift detection, so an edited
migration is reported, not silently ignored.

---

## Testing

190 tests, 91% line coverage, when last run in CI.

```bash
make test          # unit only: no database, no network, ~2 seconds
make test-docker   # everything, inside the container
make test-all      # everything, against a local PostgreSQL
```

The unit tests need nothing beyond the package: HTTP is mocked with `respx`. The integration
tests skip themselves unless `TEST_DATABASE_URL` is set, so `pytest` is always safe to run.
`DeprecationWarning` is promoted to an error, so a deprecated dependency API fails the build
instead of breaking a later upgrade.

The test names read as the design's guarantees. Start with:

- `test_a_failed_run_leaves_the_anchor_untouched`: the core guarantee
- `test_an_edit_is_invisible_to_incremental_but_caught_by_reconcile`
- `test_an_empty_source_cannot_wipe_live_data`
- `test_an_overlapping_run_is_skipped_not_raced`
- `test_advancing_the_anchor_can_never_move_it_backwards`
- `test_a_failing_run_emits_a_line_that_filter_matches`: keeps the Cloud Monitoring alert
  filters honest against the actual log output

---

## Deploying to Google Cloud

The original GCP project has been decommissioned. These steps stand the platform up again in a
project of your own; Terraform creates every resource, so nothing has to be clicked together in
the console.

### First-time setup

Terraform runs from your machine, as you, for the first apply. It creates the identity GitHub
Actions uses afterwards. You need Owner (or equivalent) on the project.

```bash
# Terraform authenticates with Application Default Credentials
gcloud auth login
gcloud auth application-default login
gcloud config set project MY_PROJECT

# Terraform enables every other API itself, but needs these two to do it
gcloud services enable cloudresourcemanager.googleapis.com serviceusage.googleapis.com

# Remote state must exist before `init`
gcloud storage buckets create gs://MY_PROJECT-tfstate --location=europe-west2 --uniform-bucket-level-access
gcloud storage buckets update gs://MY_PROJECT-tfstate --versioning

cd terraform
cp envs/dev.tfvars.example envs/dev.tfvars            # set project_id, github_repository, alert_email_addresses
cp envs/dev.backend.hcl.example envs/dev.backend.hcl  # set bucket to the one above
terraform init -backend-config=envs/dev.backend.hcl
terraform apply -var-file=envs/dev.tfvars
```

**The first apply stops at the Cloud Run job**, with `Image '…/du-chapters-etl:latest' not
found`. Cloud Run refuses to create a job whose image does not exist, and nothing has pushed one
yet. Everything created up to that point is kept, the registry included, so push an image by
hand and apply again:

```bash
REPO=europe-west2-docker.pkg.dev/MY_PROJECT/du-chapters-etl-dev   # <service_name>-<environment>
gcloud auth configure-docker europe-west2-docker.pkg.dev
docker build --target runtime -t $REPO/du-chapters-etl:latest ..
docker push $REPO/du-chapters-etl:latest
terraform apply -var-file=envs/dev.tfvars
```

If Docker needs `sudo`, the push is denied: `configure-docker` wrote your credentials to your
own `~/.docker/config.json`, and `sudo docker` reads root's. Log root in with a short-lived
token instead:

```bash
gcloud auth print-access-token | sudo docker login -u oauth2accesstoken --password-stdin https://europe-west2-docker.pkg.dev
```

From then on CI owns the image. The job resource ignores changes to it, so a later
`terraform apply` never reverts what CD deployed.

### Connecting GitHub Actions

There is no registry password anywhere. Terraform creates the repository and a deployer service
account, federates that account to one GitHub repository, and Actions gets a short-lived token
on each run.

1. **Terraform creates** the Artifact Registry repository, a `deployer` service account holding
   `roles/artifactregistry.writer` scoped to that repository, and a Workload Identity Pool whose
   provider is restricted with `attribute.repository == "<owner>/<repo>"`.
2. **Cloud Run pulls** as its own service agent, which Terraform grants
   `roles/artifactregistry.reader` on the same repository. Missing that grant is the usual cause
   of an otherwise unexplained "image not found" on first deploy.
3. **Set these** under **Settings → Secrets and variables → Actions**:

   | | Name | Where it comes from |
   | --- | --- | --- |
   | Variable | `GCP_PROJECT_ID` | your project |
   | Variable | `GCP_REGION` | e.g. `europe-west2` |
   | Variable | `JOB_NAME` | `terraform output job_name` |
   | Variable | `ARTIFACT_REPOSITORY` | `terraform output artifact_repository` |
   | Variable | `IMAGE_NAME` | optional; defaults to `du-chapters-etl` |
   | Variable | `DEPLOY_ENVIRONMENT` | `dev`, `prod`, … (defaults to `dev`) |
   | Variable | `TF_STATE_BUCKET` | your Terraform state bucket (leave unset for now, see below) |
   | Secret | `GCP_WORKLOAD_IDENTITY_PROVIDER` | `terraform output workload_identity_provider` |
   | Secret | `GCP_SERVICE_ACCOUNT` | `terraform output deployer_service_account` |

4. **CI authenticates and pushes.** `google-github-actions/auth` exchanges the job's OIDC token
   for a Google access token, and `gcloud auth configure-docker` installs a credential helper
   so `docker push` just works. Nothing is stored.

Setting `GCP_PROJECT_ID` enables deployment. Until then, no version tags are created, because a
tag here means "this reached production and passed its smoke test".

**`infra.yml` is not ready to enable yet**, so run Terraform from your machine and leave
`TF_STATE_BUCKET` unset. Two things stop it working:

- It plans with `envs/<environment>.tfvars`, which `.gitignore` excludes, so the file is not in
  the checkout.
- It authenticates as the `deployer` service account, which can deploy the job and push images
  but cannot read the state bucket or manage IAM, networking or Cloud SQL. It needs a separate,
  broader Terraform identity.

### Querying the database from the console

The instance has no public IP, so `gcloud sql connect` and Cloud Shell cannot reach it. Use
**Cloud SQL Studio** (Console → SQL → the instance → Cloud SQL Studio), which connects over
Google's internal path (`enable_private_path_for_google_cloud_services`).

- **Database** `du`, **user** `du_etl`, built-in authentication.
- **Password**: random, generated by Terraform. Read it from the connection string in Secret
  Manager:

  ```bash
  gcloud secrets versions access latest --secret=du-chapters-etl-dev-db-url
  ```

Do not reset `du_etl`'s password in the console: the job would keep reading the old one from
Secret Manager and fail, and Terraform would not notice the drift. The tables exist only after
the job's first run, which applies the migrations.

---

## Project structure

```
src/du_chapters/
├── cli.py            # argparse entrypoint, exit codes
├── config.py         # typed settings plus the slices components consume
├── pipeline.py       # orchestration and transaction boundaries
├── backfill.py       # window replay and gap detection
├── extract.py        # ArcGIS client: paging, retries, error classification
├── transform.py      # validation and normalisation
├── states.py         # US state reference data
├── windows.py        # pure window arithmetic and run planning
├── models.py         # domain types, request/result objects, the SourceClient port
├── errors.py         # retryable vs permanent
├── db/
│   ├── connection.py     # connections, advisory locks
│   ├── migrations.py     # forward-only runner with drift detection
│   └── repositories.py   # all SQL, grouped by concern
└── migrations/*.sql

tests/
├── unit/          # no I/O: windows, transform, extract (mocked HTTP), CLI, retries
└── integration/   # real PostgreSQL: repositories, pipeline, backfill, alert contracts

terraform/         # Cloud Run, Cloud SQL, Scheduler, IAM, WIF, monitoring
.github/           # CI, CD and infrastructure workflows, Dependabot, CODEOWNERS
docs/              # design tour, architecture and operations runbook
PROBLEM.md         # the problem statement and how this project addresses it
LICENSE.md         # PolyForm Noncommercial License 1.0.0
```

## Documentation

- [`PROBLEM.md`](PROBLEM.md): the problem, its requirements, and a map from each requirement to
  the code.
- [`docs/design-tour.md`](docs/design-tour.md): the key decisions and the reasoning behind them,
  in ten minutes.
- [`docs/architecture.md`](docs/architecture.md): how it works, why it is built this way, the
  trade-offs, and what would change at scale.
- [`docs/operations.md`](docs/operations.md): the runbook, covering alerts, triage, recovery and
  backfill procedures.

## License

DU University Chapters ETL: Copyright (c) Nikolaos Konstantinou (<https://nkons.github.io>).

DU University Chapters ETL is licensed under the
[PolyForm Noncommercial License 1.0.0](https://polyformproject.org/licenses/noncommercial/1.0.0/),
a license written for software. In short:

- You may use, copy, change and share it for any **non-commercial** purpose: personal, hobby,
  study, teaching, research.
- If you share it, or something based on it, include the license and the `Required Notice` line
  with the author's name from [LICENSE.md](LICENSE.md).
- Commercial use is not allowed.

See [LICENSE.md](LICENSE.md) for the full terms. Because commercial use isn't allowed, DU
University Chapters ETL is *source-available*, not "open source" in the OSI sense.

The chapter data the pipeline loads is fetched at run time from Ducks Unlimited's public ArcGIS
feature service. It belongs to Ducks Unlimited, is not included in this repository and is not
covered by this license. This project is not affiliated with or endorsed by Ducks Unlimited.
