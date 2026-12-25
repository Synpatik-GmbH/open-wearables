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
from app.services.providers.factory import ProviderFactory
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

    @pytest.mark.parametrize("fields", [{"is_daily_total": True}, {"is_whole_day": True}], ids=str)
    @pytest.mark.parametrize(("day", "kept"), [(-1, False), (0, True)], ids=["day before", "same day"])
    def test_a_whole_day_value_counts_by_its_date(
        self, db: Session, user: User, fields: dict[str, Any], day: int, kept: bool
    ) -> None:
        # Stamped with the start of its day, which is earlier than ``not_before`` on both days.
        sample = _sample(user, DAY + timedelta(days=day), SeriesType.steps, **fields)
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


# What each provider sends for a day, and how many values of it are stored. The day is stamped as
# the provider stamps it: with the bare date, noon, or the moment it began where the user was.
def _oura(method: str) -> Callable[[Session, User, datetime], None]:
    def save(db: Session, user: User, day: datetime) -> None:
        data = _data_247("oura")
        # Oura's day of activity begins at four in the morning.
        stamp = {"day": day.date().isoformat(), "timestamp": day.replace(hour=4).isoformat(), "id": "x", "score": 80}
        match method:
            case "spo2":
                item = stamp | {"spo2_percentage": {"average": 97}, "breathing_disturbance_index": 3}
                data.save_spo2_data(db, user.id, [item])
            case "cardiovascular age":
                aged = data.normalize_cardiovascular_age_samples([stamp | {"vascular_age": 40}], user.id)
                data.save_cardiovascular_age_data(db, user.id, aged)
            case "vo2 max":
                data.save_vo2_data(db, user.id, [stamp | {"vo2_max": 45}])
            case "readiness":
                data.save_readiness_data(db, user.id, data.normalize_readiness([stamp], user.id))
            case "activity":
                data.save_activity_data(db, user.id, data.normalize_activity_samples([stamp | {"steps": 9}], user.id))
            case "sleep score":
                data.save_daily_sleep_scores(db, user.id, data.normalize_daily_sleep_scores([stamp], user.id))

    return save


def _garmin(method: str) -> Callable[[Session, User, datetime], None]:
    def save(db: Session, user: User, day: datetime) -> None:
        data = _data_247("garmin")
        # Midnight in a zone one hour ahead of UTC.
        began = {"startTimeInSeconds": int(day.timestamp()) - 3600, "startTimeOffsetInSeconds": 3600, "summaryId": "s"}
        match method:
            case "dailies":
                resting = began | {"restingHeartRateInBeatsPerMinute": 50}
                data.save_dailies_data(db, user.id, data.normalize_dailies(resting, user.id))
            case "user metrics":
                metrics = {"calendarDate": day.date().isoformat(), "vo2Max": 45, "fitnessAge": 30}
                data.save_user_metrics_data(db, user.id, metrics)
            case "respiration":
                data.save_respiration_data(db, user.id, began | {"avgWakingRespirationValue": 14})
            case "pulse ox":
                data.save_pulse_ox_data(db, user.id, began | {"avgSpo2": 97})
            case "body battery":
                score = data._normalize_body_battery_health_score(
                    user.id, began | {"timeOffsetBodyBatteryValues": {"0": 80}}
                )
                health_score_service.bulk_create(db, [score])

    return save


def _polar(db: Session, user: User, day: datetime) -> None:
    night = {"date": day.date().isoformat(), "nightly_recharge_status": 3}
    night |= {"heart_rate_avg": 50, "heart_rate_variability_avg": 60}
    _, samples = _data_247("polar").normalize_nightly_recharge([night], user.id)
    timeseries_service.bulk_create_samples(db, samples)


def _sensorbio(db: Session, user: User, day: datetime) -> None:
    data = _data_247("sensorbio")
    scores = {
        "recovery": {"value": 70},
        "sleep": {"value": 80, "biometrics": {"resting_bpm": 50, "hrv": 60, "spo2": 97}},
    }
    data.save_recovery_data(db, user.id, data.normalize_recovery(scores | {"date": day.date().isoformat()}, user.id))


def _ultrahuman(db: Session, user: User, day: datetime) -> None:
    data = _data_247("ultrahuman")
    vo2 = {"type": "vo2_max", "object": {"value": 45, "day_start_timestamp": int(day.timestamp()) - 3600}}
    with patch.object(data, "_fetch_daily_metrics", return_value=[vo2]):
        data.load_and_save_all(db, user.id, start_time=day, end_time=day)


def _whoop(db: Session, user: User, day: datetime) -> None:
    cycle = {"id": 1, "score_state": "SCORED", "start": day.replace(hour=5).isoformat(), "end": NOW.isoformat()}
    energy, strain = _data_247("whoop").normalize_cycle(cycle | {"score": {"strain": 9, "kilojoule": 5000}}, user.id)
    timeseries_service.bulk_create_samples(db, [energy])
    health_score_service.bulk_create(db, [strain])


def _google(db: Session, user: User, day: datetime) -> None:
    data = _data_247("google_health")
    timeseries_service.bulk_create_samples(
        db, [data._sample(user.id, day, 50, SeriesType.resting_heart_rate, is_daily_total=True)]
    )


def _withings(db: Session, user: User, day: datetime) -> None:
    row = {"date": day.date().isoformat(), "timezone": "Europe/Berlin", "steps": 9, "distance": 8.0}
    row |= {"calories": 100.0, "totalcalories": 1900.0}
    timeseries_service.bulk_create_samples(db, _data_247("withings").normalize_activity([row], user.id))


def _data_247(provider: str) -> Any:
    return ProviderFactory().get_provider(provider).data_247


WHOLE_DAYS: list[tuple[str, Callable[[Session, User, datetime], None], int]] = [
    ("oura spo2 and breathing disturbance", _oura("spo2"), 2),
    ("oura cardiovascular age", _oura("cardiovascular age"), 1),
    ("oura vo2 max", _oura("vo2 max"), 1),
    ("oura readiness score", _oura("readiness"), 1),
    ("oura activity and its score", _oura("activity"), 2),
    ("oura sleep score", _oura("sleep score"), 1),
    ("garmin resting heart rate", _garmin("dailies"), 1),
    ("garmin vo2 max and fitness age", _garmin("user metrics"), 2),
    ("garmin average respiration", _garmin("respiration"), 1),
    ("garmin average pulse ox", _garmin("pulse ox"), 1),
    ("garmin body battery score", _garmin("body battery"), 1),
    ("polar nightly recharge", _polar, 2),
    ("sensorbio recovery and its scores", _sensorbio, 5),
    ("ultrahuman vo2 max", _ultrahuman, 1),
    ("whoop energy and strain", _whoop, 2),
    ("withings activity and basal energy", _withings, 4),
    ("google resting heart rate", _google, 1),
]


class TestWhatProvidersStampWithADay:
    @pytest.mark.parametrize(("save", "values"), [c[1:] for c in WHOLE_DAYS], ids=[c[0] for c in WHOLE_DAYS])
    def test_it_counts_by_its_date(
        self, db: Session, user: User, plain: User, save: Callable[[Session, User, datetime], None], values: int
    ) -> None:
        def stored(someone: User) -> int:
            return _count(db, DataPointSeries, someone) + _count(db, HealthScore, someone)

        # The same day data for a user without a state shows that the payload is well formed.
        save(db, plain, DAY - timedelta(days=1))
        assert stored(plain) == values
        save(db, user, DAY - timedelta(days=1))
        assert stored(user) == 0
        save(db, user, DAY)
        assert stored(user) == values

    def test_values_with_a_moment_beside_them_count_by_that_moment(self, db: Session, user: User) -> None:
        garmin, oura = _data_247("garmin"), _data_247("oura")
        # One reading at 01:00 and one at 17:00; the limit is 15:00.
        readings = {"3600": 14, str(17 * 3600): 15}
        began = {"startTimeInSeconds": int(DAY.timestamp())}
        garmin.save_respiration_data(db, user.id, began | {"timeOffsetEpochToBreaths": readings})
        garmin.save_pulse_ox_data(db, user.id, began | {"timeOffsetSpo2Values": readings})
        assert _count(db, DataPointSeries, user) == 2
        met = {"interval": 8 * 3600.0, "items": [1.1, 1.2, 1.3], "timestamp": DAY.isoformat()}
        day = {"id": "x", "day": DAY.date().isoformat(), "met": met, "class_5_min": "1" * 288}
        oura.save_activity_data(db, user.id, oura.normalize_activity_samples([day], user.id))
        # Of 00:00, 08:00 and 16:00 only the last.
        assert _count(db, DataPointSeries, user) == 3

    def test_the_marker_is_not_stored(self, user: User) -> None:
        assert "is_whole_day" not in _sample(user, DAY, SeriesType.vo2_max, is_whole_day=True).model_dump()
        assert "is_whole_day" not in _score(user, DAY, is_whole_day=True).model_dump()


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

    @staticmethod
    def _sleep(*stages: tuple[str, float, float]) -> SyncRequest:
        """Stages as (name, first hour, last hour), counted from the limit."""
        records = [
            SleepRecord(
                stage=stage,
                startDate=NOT_BEFORE + timedelta(hours=start),
                endDate=NOT_BEFORE + timedelta(hours=end),
            )
            for stage, start, end in stages
        ]
        return SyncRequest(provider="apple", sdkVersion="n/a", syncTimestamp=NOW, data=SyncRequestData(sleep=records))

    @pytest.mark.parametrize(
        ("stages", "left"),
        [
            ([("light", -2, -1), ("deep", -1, 1), ("rem", 1, 3)], 0),
            # Two hours apart is still one night, a little more is another one.
            ([("light", -2, -1), ("light", 1, 3)], 0),
            ([("light", -2, -1), ("light", 1.1, 3)], 1),
            # Another app's copy, not in order.
            ([("rem", 1, 3), ("light", -1, 1), ("sleeping", 0.5, 3)], 0),
            # In bed before the limit, asleep after it: the night begins when sleep does.
            ([("in_bed", -1, 7), ("light", 0.5, 7)], 2),
            # Awake before any sleep opens no night.
            ([("awake", -1, -0.5), ("light", 0.5, 7)], 1),
            ([("in_bed", -3, 5), ("light", -2, 5), ("light", 20, 27)], 1),
        ],
        ids=["contiguous", "gap", "other night", "unordered", "in bed", "awake first", "next night stays"],
    )
    def test_a_night_is_kept_or_dropped_whole_as_from_the_phone(
        self, db: Session, user: User, plain: User, stages: list, left: int
    ) -> None:
        skipper = PrestartSkipper.for_member(db, str(user.id))
        assert len(skipper.sleep(self._sleep(*stages)).data.sleep) == left
        assert skipper.skipped == len(stages) - left
        assert len(PrestartSkipper.for_member(db, str(plain.id)).sleep(self._sleep(*stages)).data.sleep) == len(stages)

        # The phone's own payload, cleaned by the other path, agrees.
        WearableHistoryRepository().begin_source(db, user.id, "apple", NOW)
        payload = self._sleep(*stages).model_dump(mode="json", by_alias=True)
        assert _kept(sanitize_sdk_payload(db, user.id, payload))["sleep"] == left

    def test_a_night_cut_by_the_end_of_a_chunk_is_dropped_whole(self, db: Session, user: User) -> None:
        skipper = PrestartSkipper.for_member(db, str(user.id))
        chunks = [[("light", -2, -1)], [("deep", 0, 2)], [("rem", 2, 4), ("light", 20, 27)]]
        assert [len(skipper.sleep(self._sleep(*chunk)).data.sleep) for chunk in chunks] == [0, 0, 1]
        assert skipper.skipped == 3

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
        for series, fields in [("steps", {}), ("weight", {}), ("vo2_max", {"is_whole_day": True})]:
            sample = _sample(plain, self.OLD, SeriesType(series), **fields)
            DataPointSeriesRepository(DataPointSeries).bulk_create(db, [sample])
        assert _count(db, DataPointSeries, plain) == 3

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
