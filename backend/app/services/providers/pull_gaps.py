"""Counts what a pull lost, for a caller that cannot see it in the result.

FORK: most providers log a failure to fetch, read or save and go on, so a pull with a gap looks like
one without news. The pull after a pause has to know the difference (``sync_vendor_data``). So every
``except`` on a pull path that goes on calls ``note_gap``; ``test_pull_gaps.py`` finds one that does not.
"""

from contextvars import ContextVar

from fastapi import HTTPException, status

_gaps: ContextVar[int] = ContextVar("pull_gaps", default=0)

# What a record that cannot be read raises. It would raise the same at the next pull.
_UNREADABLE = (ValueError, TypeError, LookupError, ArithmeticError, AttributeError)


def pull_gaps() -> int:
    """How many so far in this context. Compare two readings; it is never reset."""
    return _gaps.get()


def note_gap(error: Exception, *, one_record: bool = False) -> None:
    """Count what ``error`` cost the pull. A 404 is a provider's "nothing here" and costs nothing.

    ``one_record``: the handler leaves out this record alone. One that cannot be read, or that lies
    before the user's history, is left out on purpose and is no gap.
    """
    if isinstance(error, HTTPException) and error.status_code == status.HTTP_404_NOT_FOUND:
        return
    if one_record and isinstance(error, _UNREADABLE):
        return
    _gaps.set(_gaps.get() + 1)
