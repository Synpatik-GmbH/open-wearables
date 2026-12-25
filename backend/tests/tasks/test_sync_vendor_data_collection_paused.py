"""The pull while collection is paused for a user, and the first pulls after the pause."""

from collections.abc import Callable, Iterator
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import uuid4

import httpx
import pytest
from fastapi import HTTPException
from freezegun import freeze_time
from sqlalchemy.orm import Session

from app.config import settings
from app.integrations.celery.tasks.sync_vendor_data_task import sync_vendor_data
from app.models import CollectionCatchUp, User, UserConnection
from app.repositories import UserConnectionRepository
from app.services.collection_state_service import collection_state_service
from app.services.providers.api_client import make_authenticated_request
from app.services.providers.base_strategy import ProviderCapabilities
from app.services.providers.factory import ProviderFactory
from app.services.providers.failed_fetches import counts_failed_fetches, failed_fetches
from app.services.providers.withings.handlers.rpc_client import paginate, withings_request
from app.utils.collection_limits import CollectionLimits
from tests.factories import CollectionCatchUpFactory, CollectionStateFactory, UserConnectionFactory, UserFactory

RPC = "app.services.providers.withings.handlers.rpc_client"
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
            {"start_date": "2026-12-01T00:00:00+00:00", "ignore_pull_interval": True},
        ],
    )
    def test_a_queued_pull_of_any_kind_is_refused_and_leaves_no_mark_without_a_historical_start(
        self, db: Session, strategy: MagicMock, connection: UserConnection, asked: dict
    ) -> None:
        CollectionStateFactory(user=_user(db, connection), paused=True)
        result = sync_vendor_data(str(connection.user_id), **asked)
        assert result["providers_synced"]["oura"]["params"] == SKIPPED
        strategy.data_247.load_and_save_all.assert_not_called()
        assert _mark(db, connection) is None

    @pytest.mark.parametrize("at_connect", [True, False])
    @pytest.mark.parametrize(("marked", "kept"), [(None, 90), (95, 95), (10, 90)])
    def test_a_refused_historical_pull_leaves_its_start(
        self,
        db: Session,
        strategy: MagicMock,
        connection: UserConnection,
        marked: int | None,
        kept: int,
        at_connect: bool,
    ) -> None:
        CollectionStateFactory(user=_user(db, connection), paused=True, version=8)
        if marked:
            CollectionCatchUpFactory(user_connection_id=connection.id, from_at=ago(days=marked), version=3)
        sync_vendor_data(
            str(connection.user_id),
            start_date=ago(days=90).isoformat(),
            end_date=NOW.isoformat(),
            is_historical=True,
            ignore_pull_interval=at_connect,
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

    @pytest.mark.parametrize("historical", [True, False])
    def test_an_explicit_or_historical_start_is_limited_too_and_leaves_the_mark(
        self,
        db: Session,
        strategy: MagicMock,
        connection: UserConnection,
        marked: Callable[..., None],
        historical: bool,
    ) -> None:
        marked(ago(days=12), not_before=ago(days=3))
        sync_vendor_data(str(connection.user_id), start_date=ago(days=90).isoformat(), is_historical=historical)
        assert _started(strategy) == ago(days=3)
        assert _mark(db, connection) == (ago(days=12), 4)
        # Nor does it spend one of the attempts.
        assert db.get_one(CollectionCatchUp, connection.id).attempts == 0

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
            collection_state_service.mark_refused_history(db, connection.id, NOW, 10)
            return {}

        strategy.data_247.load_and_save_all.side_effect = pause
        sync_vendor_data(str(connection.user_id))
        assert _mark(db, connection) == (ago(days=12), 10)

    def test_a_mark_set_while_the_first_pull_without_one_runs_is_kept(
        self, db: Session, strategy: MagicMock, connection: UserConnection
    ) -> None:
        def pause(*_: object, **__: object) -> dict:
            collection_state_service.mark_refused_history(db, connection.id, NOW, 10)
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


class TestAnIncompletePull:
    """Most providers log a failed request and return what they have, without saying so."""

    @pytest.fixture(autouse=True)
    def mark(self, db: Session, connection: UserConnection) -> None:
        CollectionStateFactory(user=_user(db, connection), version=9)
        CollectionCatchUpFactory(user_connection_id=connection.id, from_at=ago(days=12), version=4)

    @staticmethod
    def _swallows(error: Exception) -> Callable[..., Any]:
        @counts_failed_fetches
        def fetch() -> None:
            raise error

        def load(*_: object, **__: object) -> Any:
            with suppress(type(error)):
                fetch()
            return {}

        return load

    @pytest.mark.parametrize("where", ["workouts", "data_247"])
    @pytest.mark.parametrize("error", [HTTPException(500), HTTPException(429), ConnectionError()], ids=str)
    def test_a_swallowed_failure_keeps_the_mark_and_moves_the_cursor_as_ever(
        self, db: Session, strategy: MagicMock, connection: UserConnection, where: str, error: Exception
    ) -> None:
        load = strategy.workouts.load_data if where == "workouts" else strategy.data_247.load_and_save_all
        load.side_effect = self._swallows(error)
        sync_vendor_data(str(connection.user_id))
        assert _mark(db, connection) == (ago(days=12), 4)
        assert _cursor(db, connection) > CURSOR

    @pytest.mark.parametrize(
        "result",
        [{"sleep_partial": 1}, {"recovery_partial": 1}, {"cycles_partial": 1}, {"failed_days": 2}, {"errors": ["x"]}],
        ids=str,
    )
    def test_a_gap_the_provider_reports_keeps_the_mark(
        self, db: Session, strategy: MagicMock, connection: UserConnection, result: dict
    ) -> None:
        strategy.data_247.load_and_save_all.return_value = {"sleep": 3}
        with patch(f"{MODULE}._NON_COUNT_RESULT_KEYS", frozenset({*result})):
            strategy.data_247.load_and_save_all.return_value |= result
            sync_vendor_data(str(connection.user_id))
        assert _mark(db, connection) == (ago(days=12), 4)

    @pytest.mark.parametrize("result", [{"sleep": 0}, {"failed_days": 0, "sleep_partial": 0}], ids=str)
    def test_nothing_new_and_no_data_for_a_day_are_complete(
        self, db: Session, strategy: MagicMock, connection: UserConnection, result: dict
    ) -> None:
        strategy.workouts.load_data.side_effect = self._swallows(HTTPException(404))
        strategy.data_247.load_and_save_all.return_value = result
        sync_vendor_data(str(connection.user_id))
        assert _mark(db, connection) is None

    def test_the_attempts_are_spaced_and_end(
        self, db: Session, strategy: MagicMock, connection: UserConnection
    ) -> None:
        """A failure that never goes away costs eight long pulls, not one at every tick."""
        strategy.data_247.load_and_save_all.side_effect = self._swallows(HTTPException(500))
        long_pulls = []
        with freeze_time(NOW, ignore=["botocore"]) as clock:
            for quarter in range(5 * 24 * 4):
                sync_vendor_data(str(connection.user_id))
                if _started(strategy) == ago(days=12):
                    long_pulls.append(quarter / 4)
                clock.tick(timedelta(minutes=15))
        assert long_pulls == [0, 1, 3, 7, 15, 31, 55, 79]
        assert _mark(db, connection) is None

    def test_a_later_complete_attempt_ends_it(
        self, db: Session, strategy: MagicMock, connection: UserConnection
    ) -> None:
        load = strategy.data_247.load_and_save_all
        load.side_effect = self._swallows(HTTPException(500))
        sync_vendor_data(str(connection.user_id))
        load.side_effect = None
        # Before the next attempt is due, a complete pull from the cursor says nothing about the gap.
        sync_vendor_data(str(connection.user_id))
        assert _started(strategy) > CURSOR
        assert _mark(db, connection) == (ago(days=12), 4)
        with freeze_time(datetime.now(UTC) + timedelta(hours=1, minutes=1)):
            sync_vendor_data(str(connection.user_id))
        assert _started(strategy) == ago(days=12)
        assert _mark(db, connection) is None

    def test_a_new_pause_starts_the_count_anew(
        self, db: Session, strategy: MagicMock, connection: UserConnection
    ) -> None:
        strategy.data_247.load_and_save_all.side_effect = self._swallows(HTTPException(500))
        sync_vendor_data(str(connection.user_id))
        collection_state_service.mark_refused_history(db, connection.id, ago(days=2), 10)
        sync_vendor_data(str(connection.user_id))
        assert _started(strategy) == ago(days=12)

    def test_a_pull_the_provider_is_not_ready_for_spends_no_attempt(
        self, db: Session, strategy: MagicMock, connection: UserConnection
    ) -> None:
        strategy.prepare_pull.return_value = "not_registered"
        sync_vendor_data(str(connection.user_id))
        strategy.prepare_pull.return_value = None
        sync_vendor_data(str(connection.user_id))
        assert _started(strategy) == ago(days=12)


@pytest.mark.parametrize(("status_code", "counted"), [(500, 1), (404, 0), (200, 0)])
def test_every_provider_request_is_counted_when_it_fails(
    db: Session, connection: UserConnection, status_code: int, counted: int
) -> None:
    before = failed_fetches()
    answer = httpx.Response(status_code, json={}, request=httpx.Request("GET", "https://provider.test"))
    with patch.object(httpx.Client, "request", return_value=answer), suppress(HTTPException):
        make_authenticated_request(
            db, connection.user_id, UserConnectionRepository(), MagicMock(), "https://provider.test", "oura", "/x"
        )
    assert failed_fetches() - before == counted


@pytest.mark.parametrize("call", ["request", "paginate"])
def test_a_withings_error_inside_a_200_is_counted(call: str) -> None:
    before = failed_fetches()
    common = {"db": MagicMock(), "user_id": uuid4(), "connection_repo": MagicMock(), "oauth": MagicMock()}
    asked = common | {"service_path": "/v2/sleep", "action": "get", "params": {}}
    # The page that says there is more without saying where is an error too.
    answer = {"status": 503} if call == "request" else {"status": 0, "body": {"series": [], "more": True}}
    with patch(f"{RPC}.make_authenticated_request", return_value=answer), pytest.raises(HTTPException):
        withings_request(**asked) if call == "request" else paginate(**asked, list_key="series")
    assert failed_fetches() > before


def test_only_polar_pulls_windows_of_its_own() -> None:
    factory = ProviderFactory()
    own_windows = {
        name
        for name in ("polar", "oura", "whoop", "suunto", "strava", "google_health", "withings", "fitbit", "ultrahuman")
        if not factory.get_provider(name).capabilities.pulls_from_cursor
    }
    assert own_windows == {"polar"}
