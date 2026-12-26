"""Reading a user's collection state: what counts as paused, and how far back data is taken in."""

from datetime import UTC, date, datetime, timedelta
from unittest.mock import patch
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import ProgrammingError
from sqlalchemy.orm import Session

from app.models import CollectionCatchUp
from app.repositories.collection_state_repository import CollectionSnapshot
from app.services.collection_state_service import collection_state_service
from app.utils.collection_limits import CollectionLimits, whole_day_date
from app.utils.wearable_history_clock import BERLIN
from tests.factories import CollectionCatchUpFactory, CollectionStateFactory, UserConnectionFactory, UserFactory

NOW = datetime(2026, 12, 25, 10, tzinfo=UTC)


class TestPaused:
    def test_no_row_is_not_paused_and_has_no_limits(self, db: Session) -> None:
        user = UserFactory()
        assert collection_state_service.is_paused(db, user.id) is False
        assert collection_state_service.snapshot(db, user.id) is None

    def test_a_running_pause(self, db: Session) -> None:
        user = UserFactory()
        CollectionStateFactory(user=user, paused=True)
        assert collection_state_service.is_paused(db, user.id) is True
        assert collection_state_service.is_paused(db, str(user.id)) is True
        assert collection_state_service.is_paused(db, UserFactory().id) is False

    def test_an_ended_pause_is_not_paused_and_keeps_its_limits(self, db: Session) -> None:
        user = UserFactory()
        CollectionStateFactory(user=user)
        assert collection_state_service.is_paused(db, user.id) is False
        assert collection_state_service.snapshot(db, user.id) is not None

    def test_a_pause_past_its_end_is_over_without_a_write(self, db: Session) -> None:
        user = UserFactory()
        now = datetime.now(UTC)
        CollectionStateFactory(user=user, paused_from=now - timedelta(days=30), paused_until=now - timedelta(seconds=1))
        assert collection_state_service.is_paused(db, user.id) is False

    @pytest.mark.parametrize(("ends_in", "paused"), [(1, True), (0, False), (-1, False)])
    def test_the_pause_ends_at_paused_until(self, ends_in: int, paused: bool) -> None:
        state = CollectionSnapshot.at(
            NOW, version=1, paused_until=NOW + timedelta(microseconds=ends_in), not_before=None
        )
        assert state.paused is paused

    @pytest.mark.parametrize("user_id", [None, "not-a-uuid", uuid4()])
    def test_an_id_nobody_has_is_not_paused(self, db: Session, user_id: object) -> None:
        assert collection_state_service.is_paused(db, user_id) is False

    def test_an_unreadable_state_is_reported_not_paused_and_leaves_the_transaction_usable(self, db: Session) -> None:
        user = UserFactory()
        connection = UserConnectionFactory(user=user)
        CollectionStateFactory(user=user, paused=True)
        db.execute(text("ALTER TABLE collection_state RENAME TO collection_state_gone"))
        db.execute(text("ALTER TABLE collection_catch_up RENAME TO collection_catch_up_gone"))
        with patch("app.utils.sentry_helpers.sentry_sdk") as sentry:
            assert collection_state_service.is_paused(db, user.id) is False
            assert collection_state_service.catch_up_mark(db, connection.id) is None
        assert db.scalar(text("SELECT 1")) == 1
        # Without a report nobody would see that a pause is not honoured.
        assert [type(call.args[0]) for call in sentry.capture_exception.call_args_list] == [ProgrammingError] * 2
        scope = sentry.push_scope.return_value.__enter__.return_value
        assert [call.args for call in scope.set_context.call_args_list] == [
            ("user_id", {"value": str(user.id)}),
            ("user_connection_id", {"value": str(connection.id)}),
        ]


class TestMark:
    def test_clearing_deletes_only_the_version_that_was_read(self, db: Session) -> None:
        connection = UserConnectionFactory()
        CollectionCatchUpFactory(user_connection_id=connection.id, from_at=NOW, version=4)
        read = collection_state_service.catch_up_mark(db, connection.id)
        assert read is not None
        collection_state_service.mark_refused_history(db, connection.id, NOW, 5)
        collection_state_service.clear_mark(db, connection.id, read)
        db.expire_all()
        assert db.get(CollectionCatchUp, connection.id).version == 5
        read = collection_state_service.catch_up_mark(db, connection.id)
        assert read is not None
        collection_state_service.clear_mark(db, connection.id, read)
        assert collection_state_service.catch_up_mark(db, connection.id) is None

    def test_an_attempt_is_not_counted_on_a_mark_that_a_new_pause_has_set(self, db: Session) -> None:
        connection = UserConnectionFactory()
        CollectionCatchUpFactory(user_connection_id=connection.id, from_at=NOW, version=4)
        read = collection_state_service.catch_up_mark(db, connection.id)
        assert read is not None
        collection_state_service.mark_refused_history(db, connection.id, datetime.now(UTC), 10)
        collection_state_service.count_catch_up(db, connection.id, read)
        db.expire_all()
        mark = db.get_one(CollectionCatchUp, connection.id)
        assert (mark.version, mark.attempts, mark.retry_at) == (10, 0, None)


class TestLimits:
    def test_ninety_berlin_days_when_there_is_no_not_before(self) -> None:
        # 90 days before 25 December is 26 September, which is still summer time in Berlin.
        limits = CollectionLimits.at(NOW, None)
        assert limits.start == datetime(2026, 9, 25, 22, tzinfo=UTC)
        assert limits.admits_instant(datetime(2026, 9, 25, 22, tzinfo=UTC))
        assert not limits.admits_instant(datetime(2026, 9, 25, 21, 59, 59, tzinfo=UTC))
        assert limits.admits_whole_day(date(2026, 9, 26))
        assert not limits.admits_whole_day(date(2026, 9, 25))

    def test_the_day_is_berlins_not_utcs(self) -> None:
        assert CollectionLimits.at(datetime(2026, 12, 25, 23, 30, tzinfo=UTC), None).start.date() == date(2026, 9, 27)

    def test_a_later_not_before_wins_and_an_earlier_one_does_not(self) -> None:
        later = datetime(2026, 12, 20, 15, tzinfo=UTC)
        limits = CollectionLimits.at(NOW, later)
        assert limits.start == later
        assert limits.admits_instant(later)
        assert not limits.admits_instant(later - timedelta(seconds=1))
        assert limits.admits_whole_day(date(2026, 12, 20))
        assert not limits.admits_whole_day(date(2026, 12, 19))
        assert CollectionLimits.at(NOW, NOW - timedelta(days=200)) == CollectionLimits.at(NOW, None)

    def test_not_before_is_compared_by_its_berlin_date(self) -> None:
        limits = CollectionLimits.at(NOW, datetime(2026, 12, 19, 23, 30, tzinfo=UTC))
        assert limits.start.date() == date(2026, 12, 20)

    def test_a_naive_instant_is_utc(self) -> None:
        assert CollectionLimits.at(NOW, NOW).admits_instant(NOW.replace(tzinfo=None))

    @pytest.mark.parametrize(
        ("recorded_at", "offset", "day"),
        [
            (datetime(2026, 12, 20), None, date(2026, 12, 20)),
            (datetime(2026, 12, 20, tzinfo=UTC), "-05:00", date(2026, 12, 20)),
            (datetime(2026, 12, 20, tzinfo=BERLIN), None, date(2026, 12, 20)),
            (datetime(2026, 12, 20, 5, tzinfo=UTC), "-05:00", date(2026, 12, 20)),
            (datetime(2026, 12, 19, 15, tzinfo=UTC), "+09:00", date(2026, 12, 20)),
        ],
    )
    def test_the_date_of_a_whole_day_value(self, recorded_at: datetime, offset: str | None, day: date) -> None:
        assert whole_day_date(recorded_at, offset) == day
