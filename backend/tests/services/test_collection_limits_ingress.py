"""How far back data is taken in for a user with a collection state, for every kind and way in.

``not_before`` is 20 December 2026, 15:00 UTC (16:00 in Berlin). The same data for a user without
a state is always taken in, so a drop cannot pass because the data was malformed.
"""

import json
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from unittest.mock import patch
from uuid import UUID, uuid4

import pytest
from freezegun import freeze_time
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models import DataPointSeries, DataSource, EventRecord, HealthScore, User
from app.repositories import DataPointSeriesRepository
from app.repositories.wearable_history_ingress_repository import WHOLE_DAY_SERIES
from app.repositories.wearable_history_repository import WearableHistoryRepository
from app.schemas.enums import HealthScoreCategory, ProviderName, SeriesType
from app.schemas.model_crud.activities import (
    EventRecordCreate,
    EventRecordDetailCreate,
    HealthScoreCreate,
    TimeSeriesSampleCreate,
)
from app.schemas.providers.mobile_sdk import SleepRecord, SleepState, SleepStateStage, SyncRequest, SyncRequestData
from app.services.apple.apple_xml.wearable_history_filter import PrestartSkipper
from app.services.event_record_service import event_record_service
from app.services.health_score_service import health_score_service
from app.services.sdk.import_service import import_service
from app.services.sdk.sleep_service import finish_sleep, load_sleep_state, save_sleep_state
from app.services.sdk.wearable_history import sanitize_sdk_payload
from app.services.timeseries_service import timeseries_service
from tests.factories import CollectionStateFactory, DataSourceFactory, EventRecordFactory, UserFactory

NOW = datetime.now(UTC)
NOT_BEFORE = (NOW - timedelta(days=5)).replace(hour=15, minute=0, second=0, microsecond=0)
DAY = NOT_BEFORE.replace(hour=0)
MINUTE = timedelta(minutes=1)
EDGES = [(-MINUTE, False), (timedelta(0), True), (MINUTE, True)]
EDGE_IDS = ["before", "at", "after"]


@pytest.fixture
def user() -> User:
    """The pause has ended; what began before ``not_before`` stays out."""
    user = UserFactory()
    CollectionStateFactory(user=user, not_before=NOT_BEFORE)
    return user


@pytest.fixture
def plain() -> User:
    return UserFactory()


def _event(user: User, start: datetime, category: str = "workout", hours: int = 1) -> EventRecordCreate:
    return EventRecordCreate(
        id=uuid4(),
        user_id=user.id,
        source="oura",
        provider="oura",
        source_name="Oura",
        category=category,
        type="running" if category == "workout" else "sleep_session",
        start_datetime=start,
        end_datetime=start + timedelta(hours=hours),
        duration_seconds=hours * 3600,
    )


def _sample(user: User, at: datetime, series: SeriesType, provider: str = "oura", **fields: Any) -> Any:
    return TimeSeriesSampleCreate(
        id=uuid4(),
        user_id=user.id,
        source=provider,
        provider=provider,
        recorded_at=at,
        value=Decimal(60),
        series_type=series,
        **fields,
    )


def _score(user: User, at: datetime, **fields: Any) -> HealthScoreCreate:
    return HealthScoreCreate(
        id=uuid4(),
        user_id=user.id,
        category=HealthScoreCategory.RECOVERY,
        value=Decimal(70),
        recorded_at=at,
        **({"provider": ProviderName.OURA} | fields),
    )


def _count(db: Session, model: Any, user: User) -> int:
    db.flush()
    query = select(func.count()).select_from(model)
    if model is HealthScore:
        return db.scalar(query.where(HealthScore.user_id == user.id)) or 0
    sources = select(DataSource.id).where(DataSource.user_id == user.id)
    return db.scalar(query.where(model.data_source_id.in_(sources))) or 0


def _create_one(db: Session, record: EventRecordCreate) -> None:
    event_record_service.create_if_admitted(db, record)


def _create_many(db: Session, record: EventRecordCreate) -> None:
    event_record_service.bulk_create(db, [record])


def _merge_sleep(db: Session, record: EventRecordCreate) -> None:
    event_record_service.create_or_merge_sleep(
        db, record.user_id, record, EventRecordDetailCreate(record_id=record.id, sleep_total_duration_minutes=60), 60
    )


class TestRecords:
    @pytest.mark.parametrize(
        ("write", "category"),
        [
            (_create_one, "workout"),
            (_create_one, "sleep"),
            (_create_one, "menstrual_cycle"),
            (_create_many, "workout"),
            (_create_many, "sleep"),
            (_merge_sleep, "sleep"),
        ],
    )
    @pytest.mark.parametrize(("offset", "kept"), EDGES, ids=EDGE_IDS)
    def test_a_record_counts_by_when_it_begins(
        self,
        db: Session,
        user: User,
        plain: User,
        write: Callable[[Session, EventRecordCreate], None],
        category: str,
        offset: timedelta,
        kept: bool,
    ) -> None:
        # Seven hours long: every one of them ends after the limit.
        for someone in (user, plain):
            write(db, _event(someone, NOT_BEFORE + offset, category, hours=7))
        assert _count(db, EventRecord, user) == int(kept)
        assert _count(db, EventRecord, plain) == 1

    def test_ninety_berlin_days_without_a_not_before(self, db: Session, plain: User) -> None:
        user = UserFactory()
        CollectionStateFactory(user=user)
        for someone in (user, plain):
            for days in (92, 88):
                _create_one(db, _event(someone, NOW - timedelta(days=days)))
        assert _count(db, EventRecord, user) == 1
        assert _count(db, EventRecord, plain) == 2

    def test_the_limits_hold_during_a_pause_too(self, db: Session) -> None:
        # What was accepted before the pause is still processed, within the limits.
        user = UserFactory()
        CollectionStateFactory(user=user, paused=True, not_before=NOT_BEFORE)
        _create_one(db, _event(user, NOT_BEFORE - MINUTE))
        _create_one(db, _event(user, NOT_BEFORE + MINUTE))
        assert _count(db, EventRecord, user) == 1

    def test_a_dropped_night_is_no_evidence(self, db: Session, user: User) -> None:
        WearableHistoryRepository().begin_source(db, user.id, "oura")
        night = NOT_BEFORE.replace(hour=22)
        with patch.object(WearableHistoryRepository, "observe_nights") as observe:
            _create_many(db, _event(user, night - timedelta(days=1), "sleep", hours=8))
            observe.assert_not_called()
            _create_many(db, _event(user, night, "sleep", hours=8))
            observe.assert_called_once()

    def test_a_stored_older_record_can_still_be_edited_and_extended(self, db: Session, plain: User) -> None:
        start = NOT_BEFORE - timedelta(hours=1)
        _merge_sleep(db, _event(plain, start, "sleep"))
        CollectionStateFactory(user=plain, not_before=NOT_BEFORE)
        night = select(EventRecord).join(DataSource).where(DataSource.user_id == plain.id)
        db.scalars(night).one().duration_seconds = 1
        db.flush()
        _merge_sleep(db, _event(plain, NOT_BEFORE + MINUTE, "sleep"))
        merged = db.scalars(night).one()
        assert (merged.start_datetime, merged.end_datetime) == (start, NOT_BEFORE + MINUTE + timedelta(hours=1))


class TestSamples:
    @pytest.mark.parametrize("series", [SeriesType.heart_rate, SeriesType.steps, SeriesType.weight])
    @pytest.mark.parametrize(("offset", "kept"), EDGES, ids=EDGE_IDS)
    def test_a_sample_counts_by_its_moment(
        self, db: Session, user: User, plain: User, series: SeriesType, offset: timedelta, kept: bool
    ) -> None:
        for someone in (user, plain):
            timeseries_service.bulk_create_samples(db, [_sample(someone, NOT_BEFORE + offset, series)])
        assert _count(db, DataPointSeries, user) == int(kept)
        assert _count(db, DataPointSeries, plain) == 1

    @pytest.mark.parametrize(
        ("provider", "series", "fields"),
        [("oura", "steps", {"is_daily_total": True}), *((p, s, {}) for p, s in sorted(WHOLE_DAY_SERIES))],
    )
    @pytest.mark.parametrize(("day", "kept"), [(-1, False), (0, True)], ids=["day before", "same day"])
    def test_a_whole_day_value_counts_by_its_date(
        self, db: Session, user: User, provider: str, series: str, fields: dict[str, Any], day: int, kept: bool
    ) -> None:
        # Stamped with the start of its day, which is earlier than ``not_before`` on both days.
        sample = _sample(user, DAY + timedelta(days=day), SeriesType(series), provider, **fields)
        DataPointSeriesRepository(DataPointSeries).bulk_create(db, [sample])
        assert _count(db, DataPointSeries, user) == int(kept)

    @pytest.mark.parametrize(
        ("provider", "series"),
        [("oura", "resting_heart_rate"), ("garmin", "garmin_hrv_rmssd_nightly"), ("polar", "heart_rate")],
    )
    def test_any_other_value_at_the_start_of_the_day_is_a_moment(
        self, db: Session, user: User, provider: str, series: str
    ) -> None:
        DataPointSeriesRepository(DataPointSeries).bulk_create(db, [_sample(user, DAY, SeriesType(series), provider)])
        assert _count(db, DataPointSeries, user) == 0


class TestScores:
    @pytest.fixture(params=["bulk_create", "create"])
    def store(self, request: pytest.FixtureRequest, db: Session) -> Callable[[HealthScoreCreate], None]:
        if request.param == "create":
            return lambda score: health_score_service.create(db, score)
        return lambda score: health_score_service.bulk_create(db, [score])

    @pytest.mark.parametrize(("offset", "kept"), EDGES, ids=EDGE_IDS)
    def test_a_score_counts_by_its_moment(
        self, db: Session, user: User, plain: User, store: Callable, offset: timedelta, kept: bool
    ) -> None:
        for someone in (user, plain):
            store(_score(someone, NOT_BEFORE + offset))
        assert _count(db, HealthScore, user) == int(kept)
        assert _count(db, HealthScore, plain) == 1

    @pytest.mark.parametrize(("day", "kept"), [(-1, False), (0, True)], ids=["day before", "same day"])
    def test_a_score_for_a_day_counts_by_its_date(
        self, db: Session, user: User, store: Callable, day: int, kept: bool
    ) -> None:
        store(_score(user, DAY + timedelta(days=day)))
        assert _count(db, HealthScore, user) == int(kept)

    @pytest.mark.parametrize(("offset", "kept"), EDGES, ids=EDGE_IDS)
    def test_a_score_about_a_record_counts_by_when_the_record_begins(
        self, db: Session, user: User, store: Callable, offset: timedelta, kept: bool
    ) -> None:
        start = NOT_BEFORE + offset
        source = DataSourceFactory(user=user, provider=ProviderName.OURA, source="oura")
        parent = EventRecordFactory(
            data_source=source, category="sleep", start_datetime=start, end_datetime=start + timedelta(hours=8)
        )
        store(_score(user, start + timedelta(hours=8), event_record_id=parent.id, data_source_id=source.id))
        assert _count(db, HealthScore, user) == int(kept)

    def test_a_score_computed_here_is_not_asked(self, db: Session, user: User, store: Callable) -> None:
        store(_score(user, NOT_BEFORE - timedelta(days=2), provider=ProviderName.INTERNAL))
        assert _count(db, HealthScore, user) == 1


def _payload(start: datetime) -> dict[str, Any]:
    """A phone upload with one of each kind, all beginning at ``start``."""

    def item(hours: int, **fields: Any) -> dict[str, Any]:
        span = {"startDate": start.isoformat(), "endDate": (start + timedelta(hours=hours)).isoformat()}
        return {"id": str(uuid4()), **span, **fields}

    return {
        "provider": "apple",
        "sdkVersion": "1",
        "syncTimestamp": NOW.isoformat(),
        "data": {
            "records": [
                item(0, type="HEART_RATE", value=60, unit="bpm"),
                item(0, type="WEIGHT", value=70, unit="kg"),
            ],
            "workouts": [item(1, type="running", values=[])],
            "sleep": [item(7, stage="light")],
        },
    }


def _kept(payload: dict[str, Any]) -> dict[str, int]:
    return {kind: len(items) for kind, items in payload["data"].items()}


ALL = {"records": 2, "workouts": 1, "sleep": 1}
NOTHING = {"records": 0, "workouts": 0, "sleep": 0}


class TestPhoneUpload:
    @pytest.fixture(params=[False, True], ids=["first week", "later"])
    def connect(self, request: pytest.FixtureRequest, db: Session) -> Callable[[User], None]:
        """Before and after the source's start date is fixed: the phone's payload is cleaned either way."""

        def make(user: User) -> None:
            WearableHistoryRepository().begin_source(
                db, user.id, "apple", NOW - timedelta(days=30) if request.param else NOW
            )

        return make

    @pytest.mark.parametrize(("offset", "kept"), EDGES, ids=EDGE_IDS)
    def test_the_payload_is_cleaned_before_it_is_kept(
        self, db: Session, user: User, plain: User, connect: Callable[[User], None], offset: timedelta, kept: bool
    ) -> None:
        for someone in (user, plain):
            connect(someone)
        payload = _payload(NOT_BEFORE + offset)
        assert _kept(sanitize_sdk_payload(db, user.id, payload)) == (ALL if kept else NOTHING)
        assert _kept(sanitize_sdk_payload(db, plain.id, payload)) == ALL

    def test_a_user_without_a_state_keeps_the_very_payload(self, db: Session, plain: User) -> None:
        WearableHistoryRepository().begin_source(db, plain.id, "apple", NOW)
        payload = _payload(NOW - timedelta(days=200))
        assert sanitize_sdk_payload(db, plain.id, payload) is payload

    def test_a_night_that_began_too_early_is_dropped_whole(self, db: Session, user: User) -> None:
        payload = _payload(NOT_BEFORE - timedelta(hours=2))
        first = payload["data"]["sleep"][0]
        first["endDate"] = (NOT_BEFORE + timedelta(hours=1)).isoformat()
        payload["data"]["sleep"].append(
            first | {"id": "2", "startDate": first["endDate"], "endDate": (NOT_BEFORE + timedelta(hours=5)).isoformat()}
        )
        assert _kept(sanitize_sdk_payload(db, user.id, payload))["sleep"] == 0

    @pytest.mark.parametrize(("offset", "kept"), EDGES, ids=EDGE_IDS)
    def test_an_upload_that_waited_in_the_queue_is_asked_again(
        self, db: Session, offset: timedelta, kept: bool
    ) -> None:
        # Accepted before the user had a state; the state came while it waited.
        user = UserFactory()
        WearableHistoryRepository().begin_source(db, user.id, "apple", NOW)
        content = json.dumps(sanitize_sdk_payload(db, user.id, _payload(NOT_BEFORE + offset)))
        CollectionStateFactory(user=user, not_before=NOT_BEFORE)
        with patch("app.integrations.celery.tasks.finalize_stale_sleep_task.finalize_stale_sleeps"):
            import_service.import_data_from_request(db, content, "application/json", str(user.id))
        assert _count(db, EventRecord, user) == (2 if kept else 0)
        assert _count(db, DataPointSeries, user) == (2 if kept else 0)

    @pytest.mark.parametrize(("offset", "kept"), EDGES, ids=EDGE_IDS)
    def test_a_night_still_open_when_the_state_came_is_asked_when_it_closes(
        self, db: Session, offset: timedelta, kept: bool
    ) -> None:
        user = UserFactory()
        WearableHistoryRepository().begin_source(db, user.id, "apple", NOW)
        state = _open_night(user.id, NOT_BEFORE + offset)
        save_sleep_state(str(user.id), state)
        CollectionStateFactory(user=user, not_before=NOT_BEFORE)
        finish_sleep(db, str(user.id), state)
        assert _count(db, EventRecord, user) == int(kept)
        assert load_sleep_state(str(user.id)) is None


def _open_night(user_id: UUID, start: datetime) -> Any:
    end = start + timedelta(hours=7)
    return SleepState(
        uuid=str(user_id),
        source_name="Watch",
        device_model="Watch",
        provider="apple",
        start_time=start,
        end_time=end,
        last_start_timestamp=start,
        last_end_timestamp=end,
        stages=[SleepStateStage(stage="light", start_time=start, end_time=end)],
    )


class TestFileImport:
    @pytest.mark.parametrize(("offset", "kept"), EDGES, ids=EDGE_IDS)
    def test_every_kind_is_skipped_and_counted(
        self, db: Session, user: User, plain: User, offset: timedelta, kept: bool
    ) -> None:
        start = NOT_BEFORE + offset
        for someone, all_kept in ((user, kept), (plain, True)):
            skipper = PrestartSkipper.for_member(db, str(someone.id))
            samples = [_sample(someone, start, s, "apple") for s in (SeriesType.steps, SeriesType.weight)]
            night = SleepRecord(stage="light", startDate=start, endDate=start + timedelta(hours=7))
            request = SyncRequest(
                provider="apple", sdkVersion="n/a", syncTimestamp=NOW, data=SyncRequestData(sleep=[night])
            )
            left = (
                len(skipper.samples(samples)),
                len(skipper.workouts([(_event(someone, start), None)])),
                len(skipper.sleep(request).data.sleep),
            )
            assert left == ((2, 1, 1) if all_kept else (0, 0, 0))
            assert skipper.skipped == (0 if all_kept else 4)

    def test_a_state_that_comes_during_the_import_counts_from_the_next_chunk(self, db: Session) -> None:
        user = UserFactory()
        skipper = PrestartSkipper.for_member(db, str(user.id))
        old = [_sample(user, NOT_BEFORE - MINUTE, SeriesType.steps, "apple")]
        assert len(skipper.samples(old)) == 1
        CollectionStateFactory(user=user, not_before=NOT_BEFORE)
        skipper.refresh(db)
        assert skipper.samples(old) == []


class TestWithoutAState:
    """Data far older than any limit, for a user nobody ever paused: taken in as before."""

    OLD = NOW - timedelta(days=200)

    @pytest.mark.parametrize("write", [_create_one, _create_many, _merge_sleep])
    def test_old_records_are_kept(
        self, db: Session, plain: User, write: Callable[[Session, EventRecordCreate], None]
    ) -> None:
        write(db, _event(plain, self.OLD, "sleep"))
        assert _count(db, EventRecord, plain) == 1

    def test_old_samples_are_kept(self, db: Session, plain: User) -> None:
        for provider, series in [("oura", "steps"), ("oura", "weight"), *sorted(WHOLE_DAY_SERIES)]:
            sample = _sample(plain, self.OLD, SeriesType(series), provider)
            DataPointSeriesRepository(DataPointSeries).bulk_create(db, [sample])
        assert _count(db, DataPointSeries, plain) == 2 + len(WHOLE_DAY_SERIES)

    def test_old_scores_are_kept(self, db: Session, plain: User) -> None:
        health_score_service.create(db, _score(plain, self.OLD))
        health_score_service.bulk_create(db, [_score(plain, self.OLD - timedelta(days=1))])
        assert _count(db, HealthScore, plain) == 2

    def test_an_old_upload_is_kept_and_its_night_closed(self, db: Session, plain: User) -> None:
        WearableHistoryRepository().begin_source(db, plain.id, "apple", NOW)
        content = json.dumps(sanitize_sdk_payload(db, plain.id, _payload(self.OLD)))
        with patch("app.integrations.celery.tasks.finalize_stale_sleep_task.finalize_stale_sleeps"):
            import_service.import_data_from_request(db, content, "application/json", str(plain.id))
        assert (_count(db, EventRecord, plain), _count(db, DataPointSeries, plain)) == (2, 2)

    def test_an_old_open_night_is_stored_when_it_closes(self, db: Session, plain: User) -> None:
        state = _open_night(plain.id, self.OLD)
        save_sleep_state(str(plain.id), state)
        finish_sleep(db, str(plain.id), state)
        assert _count(db, EventRecord, plain) == 1

    def test_years_of_history_in_a_file_are_kept(self, db: Session, plain: User) -> None:
        start = NOW - timedelta(days=2000)
        skipper = PrestartSkipper.for_member(db, str(plain.id))
        samples = [_sample(plain, start, s, "apple") for s in (SeriesType.steps, SeriesType.weight)]
        night = SleepRecord(stage="light", startDate=start, endDate=start + timedelta(hours=7))
        request = SyncRequest(
            provider="apple", sdkVersion="n/a", syncTimestamp=NOW, data=SyncRequestData(sleep=[night])
        )
        assert len(skipper.samples(samples)) == 2
        assert len(skipper.workouts([(_event(plain, start), None)])) == 1
        assert len(skipper.sleep(request).data.sleep) == 1
        assert skipper.skipped == 0


def test_freezegun_does_not_move_the_limits(db: Session, user: User) -> None:
    """The limits are the database's clock, as every other state read is."""
    with freeze_time(NOW - timedelta(days=400)):
        _create_one(db, _event(user, NOT_BEFORE + MINUTE))
    assert _count(db, EventRecord, user) == 1
