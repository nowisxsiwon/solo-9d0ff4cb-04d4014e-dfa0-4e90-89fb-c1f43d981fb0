"""Opt-in process crash hooks used only by crash-recovery self-tests.

Every hook is a no-op unless the matching environment variable is set, so
production and the normal pytest suite never observe them.  The crash is a
hard ``os._exit`` (no exception propagation, no ``finally`` cleanup), which
is equivalent to ``SIGKILL`` at the selected instruction point: an open
SQLite transaction is left uncommitted and is rolled back by SQLite recovery
when the database is opened again.

Supported environment variables:

``CLASSIFIER_CRASH_AT``
    Comma-separated named points.  When execution reaches one of them the
    process exits with code 137.  Used points:

    * ``oom_settle_pre_commit`` -- inside the atomic OOM settlement
      transaction, after the row writes but before COMMIT;
    * ``before_job_finalize`` -- after every document has been settled but
      before the job's completed status is written.

``CLASSIFIER_CRASH_AFTER_SUCCESS_MARKS``
    Exit with 137 after this many per-document success marks have been
    committed in the current process (0/unset disables).  This creates a
    deterministic "settlement written halfway" state.
"""

from __future__ import annotations

import os

_success_marks = 0


def _armed_points() -> set[str]:
    raw = os.environ.get("CLASSIFIER_CRASH_AT", "")
    return {p.strip() for p in raw.split(",") if p.strip()}


def maybe_crash(point: str) -> None:
    """Hard-exit when ``point`` is listed in ``CLASSIFIER_CRASH_AT``."""
    if point in _armed_points():
        os._exit(137)


def note_success_mark() -> None:
    """Count one committed success mark and maybe crash at the threshold."""
    global _success_marks
    raw = os.environ.get("CLASSIFIER_CRASH_AFTER_SUCCESS_MARKS", "0")
    try:
        threshold = int(raw or "0")
    except ValueError:
        threshold = 0
    if threshold <= 0:
        return
    _success_marks += 1
    if _success_marks >= threshold:
        os._exit(137)
