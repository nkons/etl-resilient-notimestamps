# syntax=docker/dockerfile:1.7
#
# Multi-stage so the runtime image carries only the virtualenv: no pip cache, no
# build toolchain, no test dependencies.

# --- build -------------------------------------------------------------------
FROM python:3.12-slim AS builder

ENV PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_ROOT_USER_ACTION=ignore

WORKDIR /build

RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

# Dependency metadata first: this layer is cached until pyproject.toml changes,
# so day-to-day source edits skip dependency resolution entirely.
COPY pyproject.toml README.md ./
COPY src ./src

# psycopg[binary] ships wheels, so no compiler is needed in this stage.
RUN pip install --no-cache-dir .

# --- runtime -----------------------------------------------------------------
FROM python:3.12-slim AS runtime

LABEL org.opencontainers.image.title="du-chapters-etl" \
      org.opencontainers.image.description="Incremental ETL for Ducks Unlimited university chapters" \
      org.opencontainers.image.licenses="PolyForm-Noncommercial-1.0.0"

# Unprivileged, no home directory, no login shell.
RUN groupadd --system --gid 1001 etl \
 && useradd --system --uid 1001 --gid etl --no-create-home --shell /usr/sbin/nologin etl

COPY --from=builder /opt/venv /opt/venv

ENV PATH="/opt/venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONFAULTHANDLER=1

WORKDIR /app
USER etl

# Run-to-completion job, not a server: the process exits with a status the
# scheduler interprets (0 = done, 1 = retry).
ENTRYPOINT ["du-etl"]
CMD ["run", "--trigger", "scheduler"]

# --- dev / test --------------------------------------------------------------
# Built only on demand (`docker compose --profile test run tests`).
FROM builder AS dev

WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY tests ./tests

RUN pip install --no-cache-dir ".[dev]"

ENV PYTHONUNBUFFERED=1
ENTRYPOINT ["pytest"]
CMD ["-q"]
