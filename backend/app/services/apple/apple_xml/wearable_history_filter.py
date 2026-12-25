"""2.96.9.2 D-04: after the Apple source's freeze, an XML import skips every pre-start record.

Before the freeze the first night counts whole on every path (R2, S11), so after it the
first night is already stored and an XML copy would only duplicate it. Every record dated
before the start date is therefore skipped, the first night's evening included (Andrei's
accepted exception to R2 for XML arriving after the freeze, 21 Oct 2026). Weight is never
skipped (R3).

For a user with a collection state, what begins before its limits is skipped too, weight included.
"""

from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from uuid import UUID

from sqlalchemy.orm import Session

from app.config import settings
from app.repositories.collection_state_repository import CollectionStateRepository
from app.repositories.wearable_history_repository import WearableHistoryRepository
from app.schemas.enums import SeriesType
from app.schemas.providers.mobile_sdk import SleepRecord
from app.services.sdk.sleep_stages import join_into_nights, normalized_sleep_window, ordered_sleep_stages
from app.utils.collection_limits import CollectionLimits
from app.utils.dates import as_utc
from app.utils.sleep_interval import interval_gap
from app.utils.wearable_history_clock import BERLIN, recorded_night_date


def _berlin_date(instant: datetime) -> date:
    return instant.astimezone(BERLIN).date()


@dataclass
class PrestartSkipper:
    """``start_date`` is None while the source is provisional: then nothing is skipped.

    Frozen is decided at the start of each parsed chunk (``refresh``), so an import that
    crosses ``freeze_at`` switches at its next chunk and, frozen being final, stays switched.
    """

    start_date: date | None
    skipped: int = 0
    user_id: str | None = None
    limits: CollectionLimits | None = None
    # The nights skipped so far that reach the limit, or end so close to it that they can go on after it.
    old_nights: list[tuple[datetime, datetime]] = field(default_factory=list)

    @classmethod
    def for_member(cls, db: Session, user_id: str) -> "PrestartSkipper":
        skipper = cls(None, user_id=user_id)
        skipper.refresh(db)
        return skipper

    def refresh(self, db: Session) -> None:
        if self.user_id is not None:
            snapshot = CollectionStateRepository().snapshot(db, self.user_id)
            self.limits = snapshot.limits if snapshot is not None else None
        if self.start_date is not None or self.user_id is None:
            return
        self.start_date = WearableHistoryRepository().frozen_start_date(db, UUID(self.user_id), "apple")

    def _prestart(self, day: date) -> bool:
        if self.start_date is None or day >= self.start_date:
            return False
        self.skipped += 1
        return True

    def _too_old(self, begins_at: datetime) -> bool:
        if self.limits is None or self.limits.admits_instant(begins_at):
            return False
        self.skipped += 1
        return True

    def _without_old_nights(self, records: list[SleepRecord]) -> list[SleepRecord]:
        """A night that begins before the limit is skipped whole, and one that begins after it kept
        whole, as in an upload from the phone (``sanitize_sdk_payload``)."""
        limits = self.limits
        if limits is None:
            return records
        start, gap = limits.start, timedelta(minutes=settings.sleep_end_gap_minutes)
        nights: list[SimpleNamespace] = []
        join_into_nights(nights, ordered_sleep_stages(records))
        # Only nights that reach the limit need more than the start of each record.
        kept_nights: list[SimpleNamespace] = []
        for night in nights:
            if as_utc(night.end_datetime) < start - gap:
                continue
            begins, _ = normalized_sleep_window(night.stages, night.start_datetime, night.end_datetime)
            if limits.admits_instant(begins) and not any(
                interval_gap(night.start_datetime, night.end_datetime, *old) <= gap.total_seconds()
                for old in self.old_nights
            ):
                kept_nights.append(night)
            else:
                # Remembered, because the file is read in chunks and one can end inside a night.
                self.old_nights.append((night.start_datetime, night.end_datetime))

        def keep(record: SleepRecord) -> bool:
            if limits.admits_instant(record.startDate):
                return not any(begin <= record.startDate and record.endDate <= end for begin, end in self.old_nights)
            return any(
                night.start_datetime <= record.startDate and record.endDate <= night.end_datetime
                for night in kept_nights
            )

        kept = [record for record in records if keep(record)]
        self.skipped += len(records) - len(kept)
        return kept

    def samples(self, samples: list[Any]) -> list[Any]:
        return [
            s
            for s in samples
            if not self._too_old(s.recorded_at)
            and (s.series_type == SeriesType.weight or not self._prestart(_berlin_date(s.recorded_at)))
        ]

    def workouts(self, workouts: list[tuple[Any, Any]]) -> list[tuple[Any, Any]]:
        return [
            (r, d)
            for r, d in workouts
            if not self._too_old(r.start_datetime) and not self._prestart(_berlin_date(r.start_datetime))
        ]

    def sleep(self, sync_request: Any) -> Any:
        if sync_request is None or not sync_request.data.sleep:
            return sync_request
        kept = [
            record
            for record in self._without_old_nights(sync_request.data.sleep)
            if not self._prestart(
                recorded_night_date(record.startDate, record.endDate, record.zoneOffset)
                or _berlin_date(record.startDate)
            )
        ]
        return sync_request.model_copy(update={"data": sync_request.data.model_copy(update={"sleep": kept})})

    def rejected_sleep_batch(self, db: Session, batch_size: int) -> bool:
        """The sleep handler's own pre-start rejection, counted as skipped once frozen; the
        freeze can pass inside the chunk, after its ``refresh``."""
        self.refresh(db)
        if self.start_date is None:
            return False
        self.skipped += batch_size
        return True
