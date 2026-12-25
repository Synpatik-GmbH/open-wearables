"""Provider messages while collection is paused for a user: acknowledged, not processed.

Every door is asked twice with the same message, for a paused user and for one whose pause has
ended, so that "nothing happened" cannot pass because the message was malformed.
"""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import patch
from uuid import UUID

import pytest
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.integrations.celery.tasks.garmin.backfill_task import start_full_backfill, trigger_next_pending_type
from app.integrations.celery.tasks.garmin.backfill_trigger import trigger_backfill_for_type
from app.integrations.celery.tasks.webhook_push_task import process_webhook_push
from app.integrations.redis_client import get_redis_client
from app.models import CollectionState, DataPointSeries, DataSource, EventRecord, User, UserConnection
from app.schemas.auth import ConnectionStatus
from app.services.providers.factory import ProviderFactory
from app.services.providers.garmin.backfill_state import advance_window, init_window_state
from app.services.providers.google_health.webhook_handler import GoogleWebhookHandler
from app.services.sync_coordination import get_secondary_user_ids
from tests.factories import (
    CollectionStateFactory,
    DataSourceFactory,
    EventRecordFactory,
    UserConnectionFactory,
    UserFactory,
)
from tests.providers.garmin.test_garmin_push_without_active_connection import ACTIVITY as OLD_ACTIVITY
from tests.providers.garmin.test_garmin_push_without_active_connection import GARMIN_USER
from tests.providers.garmin.test_garmin_push_without_active_connection import HRV as OLD_HRV
from tests.providers.google_health.test_google_push_without_active_connection import notification

ACCOUNT = "4711"
SKIPPED = {"status": "skipped", "reason": "collection_paused"}
BACKFILL = "app.integrations.celery.tasks.garmin.backfill_task"
TRIGGER = "app.integrations.celery.tasks.garmin.backfill_trigger"

# Yesterday: a user with a state is given nothing older than 90 days.
YESTERDAY = datetime.now(UTC) - timedelta(days=1)
RECENT = {"startTimeInSeconds": int(YESTERDAY.timestamp())}
HRV = {"hrv": [OLD_HRV["hrv"][0] | RECENT | {"calendarDate": YESTERDAY.date().isoformat()}]}
ACTIVITY = {"activities": [OLD_ACTIVITY["activities"][0] | RECENT]}

# One message per provider whose handler resolves a single connection.
MESSAGES: dict[str, dict[str, Any]] = {
    "oura": {"event_type": "create", "data_type": "daily_sleep", "object_id": "o", "user_id": ACCOUNT},
    "whoop": {"user_id": int(ACCOUNT), "id": "w", "type": "sleep.updated", "trace_id": "t"},
    "polar": {"event": "EXERCISE", "user_id": int(ACCOUNT), "entity_id": "p", "url": "https://polar.test/x"},
    "suunto": {"type": "SUUNTO_247_SLEEP_CREATED", "username": ACCOUNT, "samples": []},
    "strava": {"object_type": "activity", "object_id": 1, "aspect_type": "create", "owner_id": int(ACCOUNT)}
    | {"subscription_id": 1, "event_time": 1},
}


@pytest.fixture(autouse=True)
def session(db: Session) -> Iterator[Session]:
    with (
        patch("app.integrations.celery.tasks.webhook_push_task.SessionLocal") as push,
        patch(f"{BACKFILL}.SessionLocal") as backfill,
        patch(f"{TRIGGER}.SessionLocal") as trigger,
    ):
        for session_local in (push, backfill, trigger):
            session_local.return_value.__enter__.return_value = db
            session_local.return_value.__exit__.return_value = None
        yield db


def _connect(provider: str, account: str = ACCOUNT, *, paused: bool | None) -> UserConnection:
    """``account`` is what the provider's messages name the user by; ``paused`` None: a user without a state.

    That is the username for Suunto and the id for every other provider. The other of the two has a
    value of its own, so that a lookup by the wrong one finds nobody.
    """
    names = {"provider_user_id": account, "provider_username": f"name-of-{account}"}
    if provider == "suunto":
        names = {"provider_user_id": f"id-of-{account}", "provider_username": account}
    user = UserFactory()
    if paused is not None:
        CollectionStateFactory(user=user, paused=paused)
    return UserConnectionFactory(
        user=user,
        provider=provider,
        last_synced_at=None,
        scope="HEALTH_EXPORT HISTORICAL_DATA_EXPORT",
        **names,
    )


def _push(provider: str, payload: Any) -> dict[str, Any]:
    return process_webhook_push.run(provider, payload, "trace")


def _records(db: Session, connection: UserConnection) -> int:
    sources = select(DataSource.id).where(DataSource.user_id == connection.user_id)
    return sum(
        db.scalar(select(func.count()).select_from(model).where(model.data_source_id.in_(sources))) or 0
        for model in (EventRecord, DataPointSeries)
    )


class TestSingleConnectionProviders:
    @pytest.mark.parametrize("provider", MESSAGES)
    @pytest.mark.parametrize("paused", [True, False, None])
    def test_the_handler_runs_only_when_collection_is_not_paused(self, provider: str, paused: bool | None) -> None:
        connection = _connect(provider, paused=paused)
        strategy = ProviderFactory().get_provider(provider)
        answer = {"status": "ignored", "user_id": str(connection.user_id)}
        with (
            patch.object(strategy.webhooks, "process_payload", return_value=answer) as handler,
            patch.object(ProviderFactory, "get_provider", return_value=strategy),
        ):
            result = _push(provider, MESSAGES[provider])
        if paused:
            assert result == SKIPPED
            handler.assert_not_called()
        else:
            assert result == answer
            assert handler.call_args.args[1] is MESSAGES[provider]

    def test_a_message_for_nobody_reaches_the_handler(self) -> None:
        _connect("oura", paused=True)
        assert _push("oura", MESSAGES["oura"] | {"user_id": "someone-else"})["status"] == "user_not_found"

    def test_a_message_without_a_user_reaches_the_handler(self) -> None:
        _connect("polar", paused=True)
        assert _push("polar", {"event": "PING"}) == {"status": "ignored", "reason": "ping"}

    def test_a_strava_deauthorization_is_processed(self, db: Session) -> None:
        connection = _connect("strava", paused=True)
        event = MESSAGES["strava"] | {
            "object_type": "athlete",
            "aspect_type": "update",
            "updates": {"authorized": "false"},
        }
        assert _push("strava", event)["status"] == "ignored"
        assert _push("strava", event | {"aspect_type": "delete"})["status"] == "deauthorized"
        db.refresh(connection)
        assert connection.status == ConnectionStatus.REVOKED


class TestDeletions:
    """A provider's delete removes data and collects none, so a pause does not hold it back."""

    DELETES: dict[str, dict[str, Any]] = {
        "whoop sleep": MESSAGES["whoop"] | {"type": "sleep.deleted", "id": "gone"},
        "whoop workout": MESSAGES["whoop"] | {"type": "workout.deleted", "id": "gone"},
        "strava activity": MESSAGES["strava"] | {"aspect_type": "delete", "object_id": 9},
    }

    @pytest.mark.parametrize("paused", [True, False, None])
    @pytest.mark.parametrize("event", DELETES)
    def test_the_record_is_removed(self, db: Session, event: str, paused: bool | None) -> None:
        provider = event.split()[0]
        connection = _connect(provider, paused=paused)
        source = DataSourceFactory(user=db.get(User, connection.user_id), provider=provider, source=provider)
        for external_id in ("gone", "9", "kept"):
            EventRecordFactory(data_source=source, external_id=external_id)
        _push(provider, self.DELETES[event])
        left = set(db.scalars(select(EventRecord.external_id).where(EventRecord.data_source_id == source.id)))
        assert left == {"gone", "9", "kept"} - {str(self.DELETES[event].get("object_id", "gone"))}
        # The cursor of a paused user must not pass the days that were not fetched.
        db.refresh(connection)
        assert (connection.last_synced_at is None) is bool(paused)


class TestGoogle:
    def test_only_the_paused_users_notifications_leave_the_batch(self, db: Session) -> None:
        paused = _connect("google_health", "paused", paused=True)
        resumed = _connect("google_health", "resumed", paused=False)
        batch = [
            {"data": item["data"] | {"healthUserId": account}}
            for account in ("paused", "resumed", "nobody")
            for item in notification("steps")
        ]
        with patch.object(GoogleWebhookHandler, "_fetch_and_save", return_value=0) as fetch:
            result = _push("google_health", batch)
        assert [call.args[1] for call in fetch.call_args_list] == [resumed.user_id]
        assert [r["status"] for r in result["results"]] == ["processed", "user_not_found"]
        db.refresh(paused)
        db.refresh(resumed)
        # The cursor of a paused user must not pass the days that were not fetched.
        assert paused.last_synced_at is None
        assert resumed.last_synced_at is not None

    @pytest.mark.parametrize("shape", [list, lambda items: items[0]], ids=["batch", "single object"])
    def test_nothing_left_is_skipped(self, shape: Any) -> None:
        _connect("google_health", "paused", paused=True)
        items = [{"data": item["data"] | {"healthUserId": "paused"}} for item in notification("sleep")]
        with patch.object(GoogleWebhookHandler, "_fetch_and_save", return_value=0) as fetch:
            assert _push("google_health", shape(items)) == SKIPPED
        fetch.assert_not_called()


class TestWithings:
    DATA = {"userid": ACCOUNT, "appli": 1, "startdate": 1_700_000_000, "enddate": 1_700_003_600}

    @pytest.fixture
    def strategy(self) -> Iterator[Any]:
        strategy = ProviderFactory().get_provider("withings")
        with (
            patch.object(strategy.webhooks, "_live_sync_mode_allows_webhook", return_value=True),
            patch.object(strategy.webhooks, "_fetch_domain", return_value=1),
            patch.object(ProviderFactory, "get_provider", return_value=strategy),
        ):
            yield strategy

    def test_each_linked_user_is_asked_for(self, strategy: Any) -> None:
        _connect("withings", paused=True)
        resumed = _connect("withings", paused=False)
        assert _push("withings", self.DATA)["user_ids"] == [str(resumed.user_id)]
        assert [call.args[1] for call in strategy.webhooks._fetch_domain.call_args_list] == [resumed.user_id]

    def test_only_paused_users_is_skipped(self, strategy: Any) -> None:
        _connect("withings", paused=True)
        assert _push("withings", self.DATA) == SKIPPED
        strategy.webhooks._fetch_domain.assert_not_called()

    def test_lost_access_is_processed(self, db: Session, strategy: Any) -> None:
        connection = _connect("withings", paused=True)
        assert _push("withings", {"userid": ACCOUNT, "appli": 46, "action": "unlink"})["status"] == "revoked"
        db.refresh(connection)
        assert connection.status == ConnectionStatus.REVOKED


class TestGarmin:
    @pytest.mark.parametrize("payload", [HRV, ACTIVITY], ids=["wellness", "activity"])
    @pytest.mark.parametrize("paused_first", [True, False])
    def test_the_other_user_of_the_account_is_unaffected(
        self, db: Session, payload: dict[str, Any], paused_first: bool
    ) -> None:
        pair = [_connect("garmin", GARMIN_USER, paused=state) for state in (paused_first, not paused_first)]
        paused, resumed = pair if paused_first else reversed(pair)
        with patch("app.services.providers.garmin.webhook_handler.mark_type_success", return_value=False) as mark:
            result = _push("garmin", payload)
        assert result["errors"] == []
        assert _records(db, paused) == 0
        assert _records(db, resumed) > 0
        db.refresh(paused)
        db.refresh(resumed)
        assert paused.last_synced_at is None
        assert resumed.last_synced_at is not None
        assert {call.args[0] for call in mark.call_args_list} == {str(resumed.user_id)}

    @pytest.mark.parametrize("payload", [HRV, ACTIVITY], ids=["wellness", "activity"])
    def test_only_a_paused_user_is_acknowledged_without_an_error(self, db: Session, payload: dict[str, Any]) -> None:
        paused = _connect("garmin", GARMIN_USER, paused=True)
        result = _push("garmin", payload)
        assert (result["saved"], result["errors"]) == (0, [])
        assert _records(db, paused) == 0
        if payload is ACTIVITY:
            assert [(r["status"], r["reason"]) for r in result["activities"]] == [("skipped", "collection_paused")]

    def test_permission_changes_and_deregistrations_are_processed(self, db: Session) -> None:
        connection = _connect("garmin", GARMIN_USER, paused=True)
        change = {"userId": GARMIN_USER, "permissions": ["HEALTH_EXPORT"], "changeTimeInSeconds": 1}
        _push("garmin", {"userPermissionsChange": [change]})
        db.refresh(connection)
        assert connection.scope == "HEALTH_EXPORT"
        _push("garmin", {"deregistrations": [{"userId": GARMIN_USER}]})
        db.refresh(connection)
        assert connection.status == ConnectionStatus.REVOKED


class TestGarminBackfill:
    @pytest.fixture
    def user_id(self) -> UUID:
        return _connect("garmin", GARMIN_USER, paused=True).user_id

    def test_start_does_nothing(self, user_id: UUID) -> None:
        with patch(f"{BACKFILL}.acquire_backfill_lock") as lock:
            assert start_full_backfill(str(user_id)) == SKIPPED
        lock.assert_not_called()

    def test_the_next_type_is_not_triggered(self, user_id: UUID) -> None:
        with (
            patch(f"{BACKFILL}.get_pending_types", return_value=["sleeps"]) as pending,
            patch(f"{BACKFILL}.trigger_backfill_for_type") as trigger,
        ):
            assert trigger_next_pending_type(str(user_id)) == SKIPPED
        pending.assert_not_called()
        trigger.apply_async.assert_not_called()

    def test_a_queued_type_asks_garmin_for_nothing(self, user_id: UUID) -> None:
        with (
            patch(f"{TRIGGER}.GarminBackfillService") as service,
            patch(f"{TRIGGER}.set_type_trace_id") as state,
        ):
            assert trigger_backfill_for_type(str(user_id), "sleeps") == SKIPPED
        service.assert_not_called()
        state.assert_not_called()

    def test_after_the_pause_all_three_go_on(self) -> None:
        user_id = str(_connect("garmin", GARMIN_USER, paused=False).user_id)
        with (
            patch(f"{BACKFILL}.trigger_backfill_for_type"),
            patch(f"{TRIGGER}.set_type_trace_id", side_effect=InterruptedError) as state,
        ):
            assert start_full_backfill(user_id)["status"] == "started"
            with patch(f"{BACKFILL}.get_pending_types", return_value=["sleeps"]):
                assert trigger_next_pending_type(user_id) != SKIPPED
            with pytest.raises(InterruptedError):
                trigger_backfill_for_type(user_id, "sleeps")
        state.assert_called_once()


class TestGarminBackfillOfASharedAccount:
    """A pause during the run of the profile that asks Garmin for all of them."""

    @pytest.fixture
    def user_id(self) -> str:
        return str(_connect("garmin", GARMIN_USER, paused=False).user_id)

    @pytest.fixture
    def queued(self) -> Iterator[list[str]]:
        """The starts the hand-over asks for, in order. Nothing is sent to Garmin."""
        starts: list[str] = []
        with (
            patch(f"{BACKFILL}.trigger_backfill_for_type"),
            patch.object(start_full_backfill, "apply_async", side_effect=lambda args: starts.append(args[0])),
        ):
            yield starts

    @staticmethod
    def _pause(db: Session, user_id: str) -> None:
        state = db.get(CollectionState, UUID(user_id))
        assert state is not None
        state.paused_from, state.paused_until = YESTERDAY, datetime.now(UTC) + timedelta(days=1)
        db.flush()

    @staticmethod
    def _primary() -> str | None:
        raw = get_redis_client().get(f"linked_sync:garmin:{GARMIN_USER}:backfill:primary")
        return str(raw).split(":")[0] if raw else None

    @staticmethod
    def _registered() -> set[str]:
        return {str(user_id) for user_id in get_secondary_user_ids("garmin", GARMIN_USER, scope="backfill")}

    @pytest.mark.parametrize("task", ["next", "type"])
    @pytest.mark.parametrize("held_before", [False, True], ids=["never held the lock", "its lock ran out"])
    def test_the_pause_of_a_profile_behind_another_run_changes_nothing_there(
        self, db: Session, user_id: str, queued: list[str], held_before: bool, task: str
    ) -> None:
        primary, other = (str(_connect("garmin", GARMIN_USER, paused=None).user_id) for _ in range(2))
        if held_before:
            start_full_backfill(user_id)
            get_redis_client().delete(f"linked_sync:garmin:{GARMIN_USER}:backfill:primary")
        assert [start_full_backfill(profile)["status"] for profile in (primary, other)] == ["started", "secondary"]
        if not held_before:
            assert start_full_backfill(user_id)["status"] == "secondary"
        registered = self._registered()
        assert other in registered
        self._pause(db, user_id)
        with patch(f"{BACKFILL}.emit_sync_completed") as closed:
            fired = trigger_next_pending_type(user_id) if task == "next" else trigger_backfill_for_type(user_id, "hrv")
        assert fired == SKIPPED
        assert (self._primary(), self._registered(), queued) == (primary, registered, [])
        # Its own run may be closed, never another's.
        assert {str(call.args[0]) for call in closed.call_args_list} <= {user_id}
        assert trigger_next_pending_type(primary)["status"] == "continuing"

    def test_a_lock_that_ran_out_and_nobody_took_is_handed_over(
        self, db: Session, user_id: str, queued: list[str]
    ) -> None:
        linked = str(_connect("garmin", GARMIN_USER, paused=None).user_id)
        start_full_backfill(user_id)
        get_redis_client().delete(f"linked_sync:garmin:{GARMIN_USER}:backfill:primary")
        self._pause(db, user_id)
        trigger_next_pending_type(user_id)
        assert queued == [linked]

    @pytest.mark.parametrize("task", ["next", "type"])
    def test_the_linked_profiles_go_on(self, db: Session, user_id: str, queued: list[str], task: str) -> None:
        linked = [str(_connect("garmin", GARMIN_USER, paused=paused).user_id) for paused in (None, False)]
        other_account = _connect("garmin", "someone-else", paused=None)
        assert start_full_backfill(user_id)["status"] == "started"
        self._pause(db, user_id)

        def fires() -> dict[str, Any]:
            return trigger_next_pending_type(user_id) if task == "next" else trigger_backfill_for_type(user_id, "hrv")

        assert fires() == SKIPPED
        assert sorted(queued) == sorted(linked)
        # Each start registers anew; one that is refused must not stay registered.
        assert self._registered() == set()
        assert str(other_account.user_id) not in queued
        # A second task of the same run finds nothing left to hand over.
        assert fires() == SKIPPED
        assert len(queued) == 2
        # The lock is free at once: the first to start asks Garmin, the other waits for its data.
        assert [start_full_backfill(started)["status"] for started in queued] == ["started", "secondary"]
        assert self._primary() == queued[0]
        # The user's own lock is free too, so the run can be resumed after the pause.
        assert get_redis_client().get(f"garmin:backfill:{user_id}:lock") is None

    def test_a_linked_profile_that_is_paused_too_is_passed_over(
        self, db: Session, user_id: str, queued: list[str]
    ) -> None:
        also_paused = str(_connect("garmin", GARMIN_USER, paused=True).user_id)
        linked = str(_connect("garmin", GARMIN_USER, paused=None).user_id)
        start_full_backfill(user_id)
        self._pause(db, user_id)
        trigger_next_pending_type(user_id)
        assert start_full_backfill(also_paused) == SKIPPED
        assert start_full_backfill(linked)["status"] == "started"
        assert self._primary() == linked

    def test_a_linked_profile_that_has_finished_does_not_end_the_run_for_the_others(
        self, db: Session, user_id: str, queued: list[str]
    ) -> None:
        finished = str(_connect("garmin", GARMIN_USER, paused=None).user_id)
        linked = str(_connect("garmin", GARMIN_USER, paused=None).user_id)
        init_window_state(finished)
        advance_window(finished)
        start_full_backfill(user_id)
        self._pause(db, user_id)
        trigger_next_pending_type(user_id)
        assert queued == [linked]

    def test_the_stopped_runs_are_closed_and_a_failure_to_do_so_changes_nothing(
        self, db: Session, user_id: str, queued: list[str]
    ) -> None:
        linked = str(_connect("garmin", GARMIN_USER, paused=None).user_id)
        start_full_backfill(user_id)
        self._pause(db, user_id)
        with (
            patch(f"{BACKFILL}.emit_sync_completed", side_effect=ConnectionError) as closed,
            patch("app.utils.sentry_helpers.sentry_sdk.capture_exception") as reported,
        ):
            assert trigger_next_pending_type(user_id) == SKIPPED
        assert reported.call_count == 2
        assert [(str(call.args[0]), call.kwargs["status"]) for call in closed.call_args_list] == [
            (user_id, "unfinished"),
            (linked, "unfinished"),
        ]
        assert queued == [linked]

    def test_a_run_that_is_not_paused_keeps_the_lock(self, user_id: str, queued: list[str]) -> None:
        _connect("garmin", GARMIN_USER, paused=None)
        start_full_backfill(user_id)
        assert trigger_next_pending_type(user_id)["status"] == "continuing"
        assert (queued, self._primary()) == ([], user_id)
