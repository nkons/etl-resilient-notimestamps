# Design tour

The decisions behind this pipeline, in about ten minutes of reading. The [README](../README.md)
has the full detail and [architecture.md](architecture.md) has the trade-offs. This is the short
version, with the reasoning behind each decision.

---

## 1. What it is, and why a small dataset

- A daily, incremental ETL that loads Ducks Unlimited university chapters from a public
  **ArcGIS REST feature service** into **PostgreSQL 16**.
- Stack: Python 3.12 (httpx, psycopg3, pydantic, tenacity), **Cloud Run Job**,
  **Cloud Scheduler**, **Cloud SQL** on a private IP, **Terraform**, and **GitHub Actions**
  deploying with no stored keys (Workload Identity Federation).
- Guarantees: it resumes from the last successful run, it never loses or duplicates data, it
  refuses to publish bad batches, and it alerts on *data freshness*, not on whether a container
  started.
- It ships with a runbook, an architecture document that records its trade-offs, and 190 tests.

> The dataset is small, 177 rows, and that is deliberate. The point is how I would build *any*
> pipeline people depend on: it cannot lose data silently, it tells you when it is wrong, and
> whoever is on call at 3am can operate it from the runbook. The full-snapshot design has a
> known ceiling, and I wrote down where it is.

---

## 2. Architecture at a glance

```
Cloud Scheduler (03:00 UTC, OAuth)
        │  POST jobs:run
        ▼
Cloud Run Job ── du-etl run --migrate ─────────────►  ArcGIS REST API (public egress)
  non-root container                                    paged, retried, validated
        │  private VPC, DSN from Secret Manager
        ▼
Cloud SQL PostgreSQL 16 (private IP only, PITR)
  du_raw.*_staging    raw landing, UNLOGGED, raw jsonb payload kept 7 days
  du.*                curated table + active_university_chapters view
  etl_meta.*          anchor, run_history, rejected_rows, health views
        │
stdout logs ─► log-based metrics ─► Cloud Monitoring alerts ─► email / PagerDuty
```

- **Three schemas** (raw, curated, control), so the layer boundaries are visible in the
  database catalogue, not only in the code.
- **A run-to-completion job**, not a service: no idle cost, and exit codes the scheduler
  understands.
- **Postgres is both the destination and the control plane.** The anchor, run history,
  advisory locks and quarantined rows sit next to the data, which is what lets the anchor commit
  in the same transaction as the data.

> Each component fits the workload: one job, one schedule, transactional upserts.
> [Designing for scale](../README.md#designing-for-scale) covers what I would swap out as it
> grows, such as BigQuery for the curated layer and an orchestrator once there are dozens of
> pipelines.

---

## 3. The source constraint that shaped the design

The source has **no edit-timestamp column**: no `EditDate`, no `CreationDate`, no editor
tracking. The usual `WHERE EditDate > :watermark` filter cannot be written against it.

| Change | Detected by | How |
| --- | --- | --- |
| Insert | Every run | Server-side `OBJECTID > anchor` (monotonic, server-assigned) |
| Update | Full reconcile | Whole snapshot compared by SHA-256 row hash |
| Delete | Full reconcile | Missing from the snapshot, so soft-deleted |

- **Mode planning** (`windows.plan_mode`) records *why* each run chose its mode:
  `initial_load`, `reconcile_due`, `catchup_after_gap` or `incremental`.
- The reconcile interval is 20h, **deliberately below** the 24h schedule. At exactly 24h,
  run-to-run jitter would flip the mode back and forth. A Terraform precondition enforces the gap.
- **Catch-up rule:** if the anchor is older than 48h, the run does a full reconcile, because
  after an outage an unknown amount of change may have been missed.

> Read the source's contract before choosing a pattern. Incremental loading by timestamp was
> impossible here, so I split the problem: a cheap anchor catches inserts, and a reconcile
> catches everything else. At this size a reconcile costs the same two HTTP calls, so every run
> reconciles. A test pins that decision:
> `test_an_edit_is_invisible_to_incremental_but_caught_by_reconcile`.

The README has the full treatment:
[The challenge: a source with no timestamps](../README.md#the-challenge-a-source-with-no-timestamps).

---

## 4. Consuming a third-party API defensively

- **Errors come back as HTTP 200** with an `{"error": …}` body. Every response body is
  inspected. Otherwise a failure looks like an empty result set, and in a pipeline that
  soft-deletes missing rows, that loses data.
- **Paging is mandatory.** The service caps results at `maxRecordCount` (1000) and sets
  `exceededTransferLimit`. The client pages by **keyset** (`OBJECTID > cursor`), not by
  offset, because offsets skip rows when the layer changes mid-scan. A `max_pages` guard turns a
  potential endless loop into a clear error.
- **An explicit request contract:** `outFields` is pinned (never `*`), so upstream schema drift
  fails loudly. `outSR=4326` is explicit. Queries go by POST, so long `WHERE` clauses never hit
  URL length limits. Connect and read timeouts are set, and every request carries an
  identifying User-Agent.
- **A tolerant, safe filter:** `UPPER(State) IN ('CA','CALIFORNIA')` handles both conventions
  in a free-text field. Codes are validated as two letters before they are interpolated, which
  rules out injection.
- **An error taxonomy:** timeouts, 429, 5xx and non-JSON proxy pages are *retryable*. Other 4xx
  responses, in-band codes below 500 and malformed features are *permanent*.
- **Ports and adapters:** the pipeline depends on a `SourceClient` protocol. Only the CLI, as the
  composition root, imports the ArcGIS client. A renamed upstream field is a one-file change, and
  the test fake is type-checked against the protocol, so it cannot drift.
- **Data minimisation:** `MEVR_RD`, a staff member's name, is deliberately not loaded.

> Assume the API will lie to you. A 200 status does not mean success, and a short page does not
> mean the end of the data. Everything that knows about ArcGIS lives in one adapter, so swapping
> the source, or adding a second one, does not touch the pipeline.

---

## 5. Correctness

> **The anchor advances if and only if the data it describes is committed.**

- Staging (COPY), the upsert, the soft deletes and the anchor advance all run in **one
  transaction**. A crash or a failed gate at any point leaves the previous anchor in place, and
  the next run resumes from the last real success.
- **Extraction and validation run outside** the write transaction, so no transaction is held
  open across unpredictable network I/O.
- **Run history is written on a separate autocommit connection,** so the record of a failure
  survives the rollback of the data.
- **Idempotent writes:** `ON CONFLICT … WHERE row_hash IS DISTINCT FROM` skips no-op updates, so
  `updated_at` means "changed", not "last run". Coordinates are rounded to about 1 cm before
  hashing, so float noise is not a change.
- **Concurrency:** a Postgres advisory lock keyed on the pipeline name (BLAKE2b, not Python's
  per-process `hash()`). An overlapping run records `skipped` and exits 0: no race and no retry
  storm.
- **The anchor only moves forward:** `GREATEST(...)`, even for backfills.
- **A server-side `statement_timeout`,** so a pathological query cannot hang the job until the
  platform kills it.

> If I had to defend one sentence, it is the anchor guarantee. It is what lets the runbook say
> that a single failed run needs no action. Exactly-once results come from idempotent upserts
> plus an atomic anchor, not from hoping nothing fails.

---

## 6. Failure handling

**Retries are layered, and the layers multiply, so each one stays small:**

| Layer | Attempts | Covers |
| --- | --- | --- |
| HTTP request | 5, exponential with jitter, capped at 30s | Timeouts, 5xx, 429, in-band 500 |
| DB connection | 3, capped at 10s | Cloud SQL failover or restart |
| Whole run | 3, capped at 60s | Transient failures that got past the layers below |
| Cloud Run task | 1 | OOM, crash, preemption |
| Cloud Scheduler | 2 | The job failed to start |

- **One classifier,** `errors.is_retryable`, makes every retry decision. Data quality failures,
  permanent 4xx, bad configuration and integrity errors are *never* retried: retrying them only
  delays the alert.
- **Exit codes are a contract:** `0` don't retry (including skipped runs), `1` retrying is
  worthwhile, `2` the configuration is wrong.
- **Quality gates run before anything is published:**
  - Reject ratio: bad rows are quarantined with a reason and the raw payload, and the run fails
    if more than 5% are rejected, because that signals a systemic upstream change.
  - Empty-source guard: a reconcile that returns 0 rows while live rows exist is treated as an
    upstream outage, not as "everything was deleted".
- **Recovery:** the destination can be rebuilt from the source. Cloud SQL has 7 days of
  point-in-time recovery and 14 retained backups. Staging keeps raw payloads, so a run can be
  replayed and audited.
- **Deploy safety:** deploys go out by **immutable commit SHA**, a smoke execution runs after
  each one, the job **rolls back automatically** to the image recorded before the deploy, and the
  version is tagged only *after* success.
- **The schedule is in UTC,** because a cron in a daylight-saving zone skips or doubles a run
  twice a year.

> Resilience is mostly about *which* failures you retry. A retry policy without a classifier
> turns a schema change into an hour of retry noise before anyone gets paged. The gates matter
> as much: the most dangerous upstream failure is a quiet one that looks like valid data.

---

## 7. Observability

- **Alert on data outcomes, not container health.** Cloud Run task metrics tell you the
  container ran, not that the data landed.
- **Two alert policies,** managed by Terraform, each with its triage steps embedded in the
  alert:
  1. **Run failed:** a log-based counter on the failure line.
  2. **Destination stale,** with two conditions because there are two ways to go stale. A
     *threshold* fires when a run reports freshness above 26h. An *absence* condition fires when
     nothing has reported in 25h: the job is not running, or every run is failing.
- **Freshness means `last_seen_at`** (the source confirmed the row), not `updated_at`. These
  chapters can go months without changing, and an unchanged row is not a stale one.
- **Platform quirks are handled explicitly.** Stdout is always logged as `INFO`, so the filters
  match message text. Numeric log metrics must be distributions, so the bucket boundaries are
  multiples of the threshold. Cloud Monitoring caps absence windows at 25h.
- **An alert contract test** parses the real Terraform and runs the real pipeline. If someone
  rewords a log line, *the build breaks* instead of the alert going quiet.
- **Terraform preconditions** refuse to plan alert thresholds that would flap or could never
  fire.
- **The audit trail is queryable in SQL:** `run_history` (every attempt, with mode, reason,
  counts and `error_type`), `recent_runs`, `pipeline_health` and `rejected_rows`. `du-etl status`
  answers "is anything broken?" in one command.
- **On the database side:** Cloud SQL Query Insights, plus logging of statements slower than 1s.

> Observability is designed around the questions you ask during an incident. Is it broken?
> Since when? What did it see? What do I do? Each has a command or a SQL query, and every
> `error_type` maps to an action in the [runbook](operations.md).

---

## 8. Designing for scale

The full-snapshot reconcile is the ceiling. It is fine into the low hundreds of thousands of
rows, and the [README](../README.md#designing-for-scale) sets out what changes beyond that:
source-side change tracking, parallel extraction over keyset ranges, a Parquet landing zone,
BigQuery for the curated layer, an orchestrator, and a config-driven framework for many sources.

> I sized it for today and documented the breaking point and the path past it. The skill is not
> to over-build, but to make sure the next engineer does not have to rediscover the limits.

---

## 9. Engineering standards

- **Types:** `mypy --strict` over `src` *and* `tests`, so fakes cannot drift from the real
  interfaces. Typed pydantic settings are validated at start-up, so bad configuration fails
  fast.
- **Lint:** ruff with bugbear, `BLE` (no blind `except`) and `DTZ` (timezone-aware datetimes
  only), plus a format check. Deprecation warnings are treated as errors.
- **Tests:** 190 tests at 91% coverage. Unit tests do no I/O and finish in about 2s, with HTTP
  mocked by `respx`. Integration tests run against a **real Postgres 16** service container in
  CI.
- **Tests read as specifications:** `test_a_failed_run_leaves_the_anchor_untouched`,
  `test_an_empty_source_cannot_wipe_live_data`, `test_an_overlapping_run_is_skipped_not_raced`.
- **Migrations:** a forward-only SQL runner with one transaction per migration and **checksum
  drift detection**. Migrations apply themselves on deploy (`run --migrate`).
- **Containers:** multi-stage build, non-root uid 1001, no build toolchain in the runtime image.
  CI smoke-tests the image.
- **CI/CD:** `ci.yml` runs lint, types, tests, the image build, and Terraform `fmt` and
  `validate`. `cd.yml` derives a **semantic version from Conventional Commits**, never
  interleaves or cancels deploys, and tags only after success. `infra.yml` posts the plan on
  the PR and applies behind a protected environment.
- **Security:** keyless CI through WIF, with the provider restricted to this repository; three
  least-privilege service accounts (job, scheduler, deployer); Cloud SQL on a private IP with
  `ENCRYPTED_ONLY`; Secret Manager; Dependabot for pip, Docker, Actions and Terraform.

### The bug that proved the point

The integration suite against real Postgres caught a psycopg3 behaviour. A read before the
write block opened an implicit transaction, which **demoted the whole load to a savepoint, so
every full reconcile was discarded** when the connection closed. Incremental runs still
committed, so the pipeline would have looked healthy while losing the one run that carries
updates and deletions. The fix was autocommit connections with explicit transaction blocks.

The lesson: *transaction boundaries cannot be tested against a mock.* The full write-up, with
two related bugs, is in [architecture.md §9](architecture.md#9-three-bugs-worth-recording).

---

## 10. Engineering approach

- **Decisions are written down with their cost.** [architecture.md](architecture.md) has a
  trade-off table (decision, rationale, cost) and says where the design breaks. Code comments
  explain *why*, not *what*.
- **Operability is part of the deliverable.** The runbook maps each alert to a query and an
  action, and the alerts carry their triage steps. "A single failed run needs no action" is a
  deliberate choice against alert fatigue.
- **A paved road.** `make run` works on a laptop with no cloud account and no credentials, and
  a fresh fork goes green because CD skips itself until it is configured. Onboarding takes
  minutes.
- **Guardrails over guidance.** Terraform preconditions, contract tests, checksum drift checks
  and pinned `outFields` make the wrong thing fail loudly, instead of relying on people to
  remember rules.
- **Blameless learning.** Bugs are written up with root cause and lesson, so everyone learns
  from them, not only the person who fixed them.
- **Pragmatism.** Alembic, Airflow and PostGIS were each considered and turned down until there
  is a reason for them. "What I would add next" is a ranked list, not gold-plating.
- **Scaling it to a team:** ADRs, CODEOWNERS, a PR template that asks about operability,
  team-owned SLOs, an on-call rotation run from the runbook, and a template repository, so the
  next pipeline starts from this baseline.

> The leverage is in the defaults other people copy. If the template already has the atomic
> anchor, the classifier, the gates and the alert contract test, the next twenty pipelines get
> them for free.

---

## 11. Known gaps

I would rather name the gaps myself. None of them affects data correctness; they are about
running it across environments and teams. The list, with the next step for each, is in the
README: [Known gaps and next steps](../README.md#known-gaps-and-next-steps).
