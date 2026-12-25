"""The pull while collection is paused for a user, and the first pulls after the pause."""

from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy.orm import Session

from app.config import settings
from app.integrations.celery.tasks.sync_vendor_data_task import sync_vendor_data
from app.models import CollectionCatchUp, User, UserConnection
from app.services.collection_state_service import collection_state_service
from app.services.providers.base_strategy import ProviderCapabilities
from app.services.providers.factory import ProviderFactory
from app.utils.collection_limits import CollectionLimits
from tests.factories import CollectionCatchUpFactory, CollectionStateFactory, UserConnectionFactory, UserFactory

MODULE = "app.integrations.celery.tasks.sync_vendor_data_task"
NOW = datetime.now(UTC).replace(microsecond=0)
CURSOR = NOW - timedelta(hours=1)
SKIPPED = {"skipped": "collection_paused"}


def ago(**delta: float) -> datetime:
    return NOW - timedelta(**delta)


@pytest.fixture
def strategy(db: Session, mock_celery_app: MagicMock) -> Iterator[MagicMock]:
    """One provider for every connection; ``started(strategy)`` is where its pull began."""
    mock = MagicMock()
    mock.capabilities = ProviderCapabilities(rest_pull=True)
    mock.workouts.load_data.return_value = 0
    mock.data_247.load_and_save_all.return_value = {}
    mock.prepare_pull.return_value = None
    mock.pull_stops_on.return_value = False
    with (
        patch(f"{MODULE}.SessionLocal") as session_local,
        patch("app.services.providers.factory.ProviderFactory.get_provider", return_value=mock),
        patch.object(settings, "pull_sync_lookback", None),
    ):
        session_local.return_value.__enter__.return_value = db
        session_local.return_value.__exit__.return_value = None
        yield mock


@pytest.fixture
def connection() -> UserConnection:
    return UserConnectionFactory(user=UserFactory(), provider="oura", last_synced_at=CURSOR)


def _user(db: Session, connection: UserConnection) -> User:
    return db.get(User, connection.user_id)


def _started(strategy: MagicMock) -> datetime:
    start = strategy.data_247.load_and_save_all.call_args.kwargs["start_time"]
    # Workouts are asked from the same moment.
    workouts = strategy.workouts.load_data.call_args.kwargs
    assert datetime.fromisoformat(workouts["start_date"]) == start
    return start


def _mark(db: Session, connection: UserConnection) -> tuple[datetime, int] | None:
    db.expire_all()
    mark = db.get(CollectionCatchUp, connection.id)
    return (mark.from_at, mark.version) if mark else None


def _cursor(db: Session, connection: UserConnection) -> datetime | None:
    db.expire_all()
    return connection.last_synced_at


class TestWhilePaused:
    def test_nothing_is_fetched_claimed_locked_or_reported(
        self, db: Session, strategy: MagicMock, connection: UserConnection
    ) -> None:
        CollectionStateFactory(user=_user(db, connection), paused=True)
        with (
            patch(f"{MODULE}.try_become_primary") as lock,
            patch(f"{MODULE}.emit_sync_started") as started,
            patch(f"{MODULE}.emit_sync_completed") as completed,
        ):
            result = sync_vendor_data(str(connection.user_id))
        assert result["providers_synced"]["oura"]["params"] == SKIPPED
        for untouched in (
            lock,
            started,
            completed,
            strategy.claim_pull,
            strategy.prepare_pull,
            strategy.workouts.load_data,
            strategy.data_247.load_and_save_all,
        ):
            untouched.assert_not_called()
        assert _cursor(db, connection) == CURSOR
        assert _mark(db, connection) is None

    @pytest.mark.parametrize(
        "asked",
        [
            {"start_date": "2026-12-01T00:00:00+00:00"},
            {"is_historical": True},
            {"start_date": "2026-12-01T00:00:00+00:00", "is_historical": True},
            {"start_date": "2026-12-01T00:00:00+00:00", "ignore_pull_interval": True},
        ],
    )
    def test_a_queued_pull_of_any_kind_is_refused_and_only_the_one_at_connect_leaves_a_mark(
        self, db: Session, strategy: MagicMock, connection: UserConnection, asked: dict
    ) -> None:
        CollectionStateFactory(user=_user(db, connection), paused=True)
        result = sync_vendor_data(str(connection.user_id), **asked)
        assert result["providers_synced"]["oura"]["params"] == SKIPPED
        strategy.data_247.load_and_save_all.assert_not_called()
        assert _mark(db, connection) is None

    @pytest.mark.parametrize(("marked", "kept"), [(None, 90), (95, 95), (10, 90)])
    def test_the_refused_pull_at_connect_leaves_its_start(
        self, db: Session, strategy: MagicMock, connection: UserConnection, marked: int | None, kept: int
    ) -> None:
        CollectionStateFactory(user=_user(db, connection), paused=True, version=8)
        if marked:
            CollectionCatchUpFactory(user_connection_id=connection.id, from_at=ago(days=marked), version=3)
        sync_vendor_data(
            str(connection.user_id),
            start_date=ago(days=90).isoformat(),
            end_date=NOW.isoformat(),
            is_historical=True,
            ignore_pull_interval=True,
        )
        strategy.data_247.load_and_save_all.assert_not_called()
        assert _mark(db, connection) == (ago(days=kept), 8)

    def test_a_shared_account_is_still_pulled_for_the_other_user(
        self, db: Session, strategy: MagicMock, connection: UserConnection
    ) -> None:
        CollectionStateFactory(user=_user(db, connection), paused=True)
        other = UserConnectionFactory(
            user=UserFactory(), provider="oura", provider_user_id=connection.provider_user_id, last_synced_at=CURSOR
        )
        with patch.object(sync_vendor_data, "apply_async") as fan_out:
            sync_vendor_data(str(connection.user_id))
            strategy.data_247.load_and_save_all.assert_not_called()
            sync_vendor_data(str(other.user_id))
        strategy.data_247.load_and_save_all.assert_called_once()
        # The fan-out reaches the paused user's own task, which refuses.
        kwargs = fan_out.call_args.kwargs["kwargs"]
        assert kwargs["user_id"] == str(connection.user_id)
        assert sync_vendor_data(**kwargs)["providers_synced"]["oura"]["params"] == SKIPPED
        strategy.data_247.load_and_save_all.assert_called_once()


class TestWithoutARow:
    def test_a_pull_starts_at_the_cursor_and_moves_it(
        self, db: Session, strategy: MagicMock, connection: UserConnection
    ) -> None:
        sync_vendor_data(str(connection.user_id))
        assert strategy.workouts.load_data.call_args.kwargs["start_date"] == CURSOR.isoformat()
        assert _started(strategy) == CURSOR
        assert _cursor(db, connection) > CURSOR

    def test_no_limit_on_a_cursor_or_an_explicit_start(
        self, db: Session, strategy: MagicMock, connection: UserConnection
    ) -> None:
        connection.last_synced_at = ago(days=200)
        db.flush()
        sync_vendor_data(str(connection.user_id))
        assert _started(strategy) == ago(days=200)
        sync_vendor_data(str(connection.user_id), start_date=ago(days=300).isoformat(), is_historical=True)
        assert _started(strategy) == ago(days=300)

    def test_an_unreadable_state_pulls_as_today(
        self, db: Session, strategy: MagicMock, connection: UserConnection
    ) -> None:
        CollectionStateFactory(user=_user(db, connection), paused=True)
        with (
            patch.object(collection_state_service.repo, "get", side_effect=RuntimeError),
            patch.object(collection_state_service.repo, "get_mark", side_effect=RuntimeError),
        ):
            sync_vendor_data(str(connection.user_id))
        assert _started(strategy) == CURSOR


class TestAfterThePause:
    """The pause has ended, so the row is there and no pause runs."""

    @pytest.fixture
    def marked(self, db: Session, connection: UserConnection) -> Callable[..., None]:
        def make(from_at: datetime, not_before: datetime | None = None) -> None:
            CollectionStateFactory(user=_user(db, connection), version=9, not_before=not_before)
            CollectionCatchUpFactory(user_connection_id=connection.id, from_at=from_at, version=4)

        return make

    def test_no_mark_starts_at_the_cursor(self, db: Session, strategy: MagicMock, connection: UserConnection) -> None:
        CollectionStateFactory(user=_user(db, connection))
        sync_vendor_data(str(connection.user_id))
        assert _started(strategy) == CURSOR

    @pytest.mark.parametrize(
        ("cursor", "start"),
        [(CURSOR, ago(days=12)), (ago(days=20), ago(days=20)), (None, ago(days=12))],
        ids=["cursor passed the pause", "cursor before the pause", "no cursor"],
    )
    def test_the_pull_goes_back_to_the_mark_and_then_forgets_it(
        self,
        db: Session,
        strategy: MagicMock,
        connection: UserConnection,
        marked: Callable[..., None],
        cursor: datetime | None,
        start: datetime,
    ) -> None:
        connection.last_synced_at = cursor
        marked(ago(days=12))
        sync_vendor_data(str(connection.user_id))
        assert _started(strategy) == start
        assert _mark(db, connection) is None
        assert _cursor(db, connection) > CURSOR

    def test_never_before_the_ninetieth_berlin_day(
        self, db: Session, strategy: MagicMock, connection: UserConnection, marked: Callable[..., None]
    ) -> None:
        marked(ago(days=120))
        sync_vendor_data(str(connection.user_id))
        assert _started(strategy) == CollectionLimits.at(NOW, None).start

    def test_never_before_not_before(
        self, db: Session, strategy: MagicMock, connection: UserConnection, marked: Callable[..., None]
    ) -> None:
        marked(ago(days=12), not_before=ago(days=3))
        sync_vendor_data(str(connection.user_id))
        assert _started(strategy) == ago(days=3)

    def test_an_explicit_or_historical_start_is_limited_too_and_leaves_the_mark(
        self, db: Session, strategy: MagicMock, connection: UserConnection, marked: Callable[..., None]
    ) -> None:
        marked(ago(days=12), not_before=ago(days=3))
        for historical in (True, False):
            sync_vendor_data(str(connection.user_id), start_date=ago(days=90).isoformat(), is_historical=historical)
            assert _started(strategy) == ago(days=3)
            assert _mark(db, connection) == (ago(days=12), 4)

    def test_a_window_that_ends_before_the_limit_is_asked_as_it_is(
        self, db: Session, strategy: MagicMock, connection: UserConnection, marked: Callable[..., None]
    ) -> None:
        marked(ago(days=12), not_before=ago(days=3))
        sync_vendor_data(
            str(connection.user_id),
            start_date=ago(days=20).isoformat(),
            end_date=ago(days=10).isoformat(),
            is_historical=True,
        )
        assert _started(strategy) == ago(days=20)

    @pytest.mark.parametrize("failing", ["workouts", "data_247"])
    def test_a_failed_pull_keeps_the_mark(
        self,
        db: Session,
        strategy: MagicMock,
        connection: UserConnection,
        marked: Callable[..., None],
        failing: str,
    ) -> None:
        marked(ago(days=12))
        broken = strategy.workouts.load_data if failing == "workouts" else strategy.data_247.load_and_save_all
        broken.side_effect = RuntimeError
        sync_vendor_data(str(connection.user_id))
        assert _mark(db, connection) == (ago(days=12), 4)
        assert _cursor(db, connection) == CURSOR

    def test_a_pause_that_starts_during_the_pull_keeps_its_mark(
        self, db: Session, strategy: MagicMock, connection: UserConnection, marked: Callable[..., None]
    ) -> None:
        marked(ago(days=12))

        def pause(*_: object, **__: object) -> dict:
            collection_state_service.mark_refused_connect_pull(db, connection.id, NOW, 10)
            return {}

        strategy.data_247.load_and_save_all.side_effect = pause
        sync_vendor_data(str(connection.user_id))
        assert _mark(db, connection) == (ago(days=12), 10)

    def test_a_mark_set_while_the_first_pull_without_one_runs_is_kept(
        self, db: Session, strategy: MagicMock, connection: UserConnection
    ) -> None:
        def pause(*_: object, **__: object) -> dict:
            collection_state_service.mark_refused_connect_pull(db, connection.id, NOW, 10)
            return {}

        strategy.data_247.load_and_save_all.side_effect = pause
        sync_vendor_data(str(connection.user_id))
        assert _mark(db, connection) == (NOW, 10)

    def test_a_provider_with_its_own_windows_is_not_sent_back_but_loses_the_mark(
        self, db: Session, strategy: MagicMock, connection: UserConnection, marked: Callable[..., None]
    ) -> None:
        strategy.capabilities = ProviderCapabilities(rest_pull=True, pulls_from_cursor=False)
        marked(ago(days=12))
        sync_vendor_data(str(connection.user_id))
        assert _started(strategy) == CURSOR
        assert _mark(db, connection) is None

    def test_the_mark_works_without_a_readable_state(
        self, db: Session, strategy: MagicMock, connection: UserConnection, marked: Callable[..., None]
    ) -> None:
        marked(ago(days=120))
        with patch.object(collection_state_service.repo, "get", side_effect=RuntimeError):
            sync_vendor_data(str(connection.user_id))
        assert _started(strategy) == CollectionLimits.at(NOW, None).start


def test_only_polar_pulls_windows_of_its_own() -> None:
    factory = ProviderFactory()
    own_windows = {
        name
        for name in ("polar", "oura", "whoop", "suunto", "strava", "google_health", "withings", "fitbit", "ultrahuman")
        if not factory.get_provider(name).capabilities.pulls_from_cursor
    }
    assert own_windows == {"polar"}
