"""Exception hierarchy and the retry predicate.

The split that matters operationally is *retryable* vs *permanent*: retryable
errors are worth another attempt, permanent ones will fail identically on retry.
:func:`is_retryable` is the single place that decision is made, so the HTTP
client, the database layer and the whole-run retry all agree.
"""

from __future__ import annotations

import psycopg


class DUChaptersError(Exception):
    """Base class for every error raised by this package."""


class ConfigurationError(DUChaptersError):
    """Configuration is missing or internally inconsistent."""


class SourceError(DUChaptersError):
    """Base class for failures talking to the ArcGIS feature service."""


class RetryableSourceError(SourceError):
    """Transient: timeout, connection reset, 5xx, or 429."""


class PermanentSourceError(SourceError):
    """Will not resolve on retry: 4xx, malformed payload."""


class DataQualityError(DUChaptersError):
    """A quality gate rejected the batch, so nothing was published."""


class MigrationError(DUChaptersError):
    """A migration failed, or an applied migration has been altered."""


def is_retryable(exc: BaseException) -> bool:
    """Whether another attempt at the same work could plausibly succeed.

    Deliberately a small allow-list. Everything else - a data quality gate, a
    permanent 4xx, bad configuration, an integrity violation - fails identically
    on retry, so retrying only delays the alert.
    """
    if isinstance(exc, RetryableSourceError):
        return True

    # psycopg groups the genuinely transient conditions under OperationalError:
    # connection failure, Cloud SQL failover and admin shutdown, serialization
    # failure, deadlock, too many connections. Programming and integrity errors
    # sit outside it, which is exactly the line we want.
    return isinstance(exc, psycopg.OperationalError | psycopg.InterfaceError)
