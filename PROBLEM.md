# Problem statement

Build a **production-ready extraction pipeline** that keeps a PostgreSQL table in step with a
public API. Take it the whole way, from a Python script to a scheduled cloud job that deploys
itself: ETL, container, infrastructure as code and CI/CD.

## Domain context

Ducks Unlimited, a non-profit wetlands conservation organisation, publishes its university
chapters as an open GIS dataset:
[DU University Chapters](https://gis.ducks.org/datasets/du-university-chapters). It is small
(177 chapters across the US when this was built), public and needs no key.

It is also a realistic stand-in for the third-party sources a data platform depends on but
does not control. You cannot change its schema. It has no change tracking. It reports errors
with HTTP 200. And it can change or break without notice. A pipeline that handles this source
well handles most sources well.

## Requirements

### 1. Extract, transform, load

- A Python ETL pipeline that queries the Ducks Unlimited university chapters API.
- Scope: chapters in **California (CA)**. The dataset also covers Oregon and Washington.
- Fields to bring in:
  - chapter ID
  - chapter name
  - city
  - state
  - coordinates
- Store the results in a **PostgreSQL** table, using the Postgres container for local work.

### 2. Containerise

- Package the service with Docker, so it can be deployed and run on a schedule.
- Include a Docker Compose setup for local testing.

### 3. Infrastructure as code

- Deploy the service to a cloud provider (any) with infrastructure as code.
- Build and push the image to a container registry. If the registry is private, define it in
  the IaC.
- Use a cloud-hosted PostgreSQL instance: assume one exists, or provision it.
- Run the service **daily**, with the schedule defined in the IaC.

### 4. CI/CD

- A pipeline that builds the image and deploys it.

### Quality bar

- Readable code with clear intent: good separation of concerns, a sensible file structure,
  tests and error handling.
- Documentation covering setup, usage and architecture.
- Reproducible: anyone can clone the repository and run it locally.
- Keep cloud spend minimal: the work should fit a free-tier account without surprise costs.

### Target architecture

```text
Cloud scheduler (daily) ──► Containerised ETL job ──► DU ArcGIS API
                                      │
                                      ▼
                              Cloud PostgreSQL

git push ──► CI/CD ──► container registry ──► deploy the job
```

---

## How this project addresses it

| Aspect | Solution | Where |
| --- | --- | --- |
| Python ETL against the DU API | The dataset page is an ArcGIS Hub front end. The pipeline queries the feature service behind it directly. Extraction, validation and loading are separate modules, and the pipeline depends on a `SourceClient` protocol rather than on the ArcGIS client. | [`extract.py`](src/du_chapters/extract.py), [`transform.py`](src/du_chapters/transform.py), [`pipeline.py`](src/du_chapters/pipeline.py) |
| Scope: California | A server-side `WHERE UPPER(State) IN ('CA', 'CALIFORNIA')`, which tolerates both conventions. `DU_STATES=CA,OR,WA` widens it. State codes are validated as two letters before they reach SQL. | [`config.py`](src/du_chapters/config.py), [`extract.py`](src/du_chapters/extract.py) |
| The five fields | `chapter_id`, `chapter_name`, `city`, `state` (normalised to a two-letter code), `longitude`/`latitude` (WGS84, requested explicitly). A row hash, soft-delete flag and first/last-seen timestamps are added. The one personal field in the source (a staff name) is deliberately not loaded. | [`001_init.sql`](src/du_chapters/migrations/001_init.sql) |
| PostgreSQL table | `du.university_chapters`, keyed on `chapter_id`. Upserted in one transaction from an `UNLOGGED` staging table that keeps the raw payload; consumers read the `du.active_university_chapters` view. | [`repositories.py`](src/du_chapters/db/repositories.py), [`migrations/`](src/du_chapters/migrations) |
| Docker and Compose | Multi-stage image that runs as a non-root user. Compose provides PostgreSQL 16 with a health check, a one-shot run, a daily scheduler loop, the test suite and Adminer. `make run` is the single entry point. | [`Dockerfile`](Dockerfile), [`docker-compose.yml`](docker-compose.yml), [`Makefile`](Makefile) |
| Cloud deployment as code | Terraform on Google Cloud: Cloud Run Job, Cloud SQL for PostgreSQL 16 (private IP only), VPC, Secret Manager, IAM, Workload Identity Federation and Cloud Monitoring. | [`terraform/`](terraform) |
| Private registry defined in IaC | Artifact Registry repository with cleanup policies. The deployer can write and Cloud Run's service agent can read, both scoped to that one repository. | [`terraform/iam.tf`](terraform/iam.tf) |
| Daily schedule in IaC | Cloud Scheduler at `0 3 * * *` UTC, with its own retry policy. Terraform preconditions reject schedule and alert settings that contradict each other. | [`terraform/cloud_run.tf`](terraform/cloud_run.tf) |
| CI/CD | CI: ruff, strict mypy, tests against a real PostgreSQL, an image build with a smoke test, and `terraform validate`. CD: semantic version from Conventional Commits, keyless push to Artifact Registry, deploy by commit SHA, a smoke execution, automatic rollback, and a release tag only after success. | [`.github/workflows/`](.github/workflows) |
| Tests and error handling | 190 tests, including integration tests against a real PostgreSQL. Errors are classified as retryable or permanent, and exit codes tell the scheduler whether a retry is worthwhile. | [`tests/`](tests), [`errors.py`](src/du_chapters/errors.py) |
| Documentation | README (setup, usage, deployment), architecture with trade-offs, and an operations runbook for every alert. | [`README.md`](README.md), [`docs/`](docs) |
| Reproducibility | `make run` needs only Docker: no cloud account and no credentials, because the source is public. | [README: Running locally](README.md#running-locally) |
| Cloud spend | The Cloud Run Job is billed only while it runs, a few seconds a day. Cloud SQL uses the smallest shared-core tier, zonal. Old images are deleted by policy. `terraform destroy` removes everything. | [`dev.tfvars.example`](terraform/envs/dev.tfvars.example) |

## Beyond the requirements

The requirements describe a happy path. Production also needs answers to what happens when
things go wrong. This project answers these, and the [README](README.md#how-it-stays-correct)
walks through each one:

- **Incremental loading from a source with no change tracking**, with edits and deletions still
  picked up the same day.
- **A failed run can never lose or skip data**: the resume anchor commits atomically with the
  data.
- **Data quality gates** that stop an upstream outage from being read as "everything was
  deleted".
- **Retries in five layers**, applied only to failures that a retry can fix.
- **Alerting** for failed runs and stale data, with tests that keep the alert filters in step
  with the log lines they match.
- **Backfill** of any period: idempotent and gap-aware, and it can never move the anchor
  backwards.
- **Security**: no long-lived credentials anywhere, a database with no public IP, and
  least-privilege service accounts.
