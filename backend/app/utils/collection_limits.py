"""How far back data is taken in for a user who has a collection state."""

from dataclasses import dataclass
from datetime import UTC, date, datetime, time, timedelta

from app.utils.dates import as_utc
from app.utils.wearable_history_clock import BERLIN, local_instant

COLLECTION_MAX_AGE_DAYS = 90


def whole_day_date(recorded_at: datetime, zone_offset: str | None) -> date:
    """The date a whole-day value stands for.

    Providers stamp such a value either with the bare date (naive, or midnight UTC) or with the
    instant the day began where the user was.
    """
    if recorded_at.tzinfo is None or recorded_at.astimezone(UTC).time() == time.min:
        return recorded_at.date() if recorded_at.tzinfo is None else recorded_at.astimezone(UTC).date()
    return local_instant(recorded_at, zone_offset).date()


@dataclass(frozen=True)
class CollectionLimits:
    """The oldest instant and the oldest date still taken in.

    ``start`` is the later of 00:00 Europe/Berlin ``COLLECTION_MAX_AGE_DAYS`` days ago and the
    state's ``not_before``. A record counts by when it begins, a whole-day value by its date.
    """

    start: datetime

    @classmethod
    def at(cls, now: datetime, not_before: datetime | None) -> "CollectionLimits":
        oldest_day = now.astimezone(BERLIN).date() - timedelta(days=COLLECTION_MAX_AGE_DAYS)
        start = datetime.combine(oldest_day, time.min, BERLIN)
        return cls(start if not_before is None else max(start, not_before.astimezone(BERLIN)))

    def admits_instant(self, begins_at: datetime) -> bool:
        return as_utc(begins_at) >= self.start

    def admits_whole_day(self, day: date) -> bool:
        return day >= self.start.date()
