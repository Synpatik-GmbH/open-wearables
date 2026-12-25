"""Counts the requests to a provider that failed, for a caller that cannot see it in the result.

FORK: most providers log a failed request and return what they have, so a pull with a gap looks like
one without news. The pull after a pause has to know the difference (``sync_vendor_data``).
"""

from collections.abc import Callable
from contextvars import ContextVar
from functools import wraps

from fastapi import HTTPException, status

_failed: ContextVar[int] = ContextVar("failed_fetches", default=0)


def failed_fetches() -> int:
    """How many have failed so far in this context. Compare two readings; it is never reset."""
    return _failed.get()


def counts_failed_fetches[**P, T](fetch: Callable[P, T]) -> Callable[P, T]:
    """Count a call that raises, and raise on. A 404 is a provider's "nothing here", not a failure."""

    @wraps(fetch)
    def counted(*args: P.args, **kwargs: P.kwargs) -> T:
        try:
            return fetch(*args, **kwargs)
        except Exception as e:
            if not (isinstance(e, HTTPException) and e.status_code == status.HTTP_404_NOT_FOUND):
                _failed.set(_failed.get() + 1)
            raise

    return counted
