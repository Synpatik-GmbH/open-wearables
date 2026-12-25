"""PUT /api/v1/users/{user_id}/collection-state: the version rules and the marks a pause leaves."""

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.models import CollectionCatchUp, CollectionState, User, UserConnection
from app.schemas.auth import ConnectionStatus
from app.services.collection_state_service import collection_state_service
from tests.factories import CollectionCatchUpFactory, CollectionStateFactory, UserConnectionFactory, UserFactory

NOW = datetime.now(UTC).replace(microsecond=0)
FROM = NOW - timedelta(hours=3)
UNTIL = NOW + timedelta(days=30)
EPOCH_MS = 1_767_600_000_000


def _body(version: int, **times: datetime | None) -> dict[str, Any]:
    fields = {"paused_from": None, "paused_until": None, "not_before": None} | times
    return {"version": version} | {key: value.isoformat() if value else None for key, value in fields.items()}


def _put(client: TestClient, user_id: object, headers: dict[str, str], body: dict[str, Any]) -> Any:
    return client.put(f"/api/v1/users/{user_id}/collection-state", headers=headers, json=body)


def _stored(db: Session, user: User) -> tuple | None:
    db.expire_all()
    row = db.get(CollectionState, user.id)
    return (row.version, row.paused_from, row.paused_until, row.not_before) if row else None


def _marks(db: Session) -> dict:
    db.expire_all()
    return {m.user_connection_id: (m.from_at, m.version) for m in db.scalars(select(CollectionCatchUp))}


@pytest.fixture
def connection(user: User) -> UserConnection:
    return UserConnectionFactory(user=user, provider="oura")


class TestVersions:
    def test_no_row_stores_the_whole_state(
        self, client: TestClient, db: Session, user: User, api_key_header: dict
    ) -> None:
        body = _body(EPOCH_MS, paused_from=FROM, paused_until=UNTIL, not_before=NOW)
        response = _put(client, user.id, api_key_header, body)
        assert (response.status_code, response.json()) == (200, {"version": EPOCH_MS})
        assert _stored(db, user) == (EPOCH_MS, FROM, UNTIL, NOW)

    def test_newer_replaces_every_field_nulls_included(
        self, client: TestClient, db: Session, user: User, api_key_header: dict
    ) -> None:
        CollectionStateFactory(user=user, version=5, paused=True, not_before=NOW)
        assert _put(client, user.id, api_key_header, _body(6)).json() == {"version": 6}
        assert _stored(db, user) == (6, None, None, None)

    @pytest.mark.parametrize("version", [4, 5])
    def test_older_or_equal_changes_nothing_and_answers_the_stored_version(
        self,
        client: TestClient,
        db: Session,
        user: User,
        connection: UserConnection,
        api_key_header: dict,
        version: int,
    ) -> None:
        CollectionStateFactory(user=user, version=5, not_before=NOW)
        response = _put(client, user.id, api_key_header, _body(version, paused_from=FROM, paused_until=UNTIL))
        assert (response.status_code, response.json()) == (200, {"version": 5})
        assert _stored(db, user) == (5, None, None, NOW)
        assert _marks(db) == {}

    def test_unknown_user_is_404_and_stores_nothing(
        self, client: TestClient, db: Session, api_key_header: dict
    ) -> None:
        assert _put(client, uuid4(), api_key_header, _body(1)).status_code == 404
        assert db.scalars(select(CollectionState)).all() == []

    def test_one_users_state_leaves_another_alone(
        self, client: TestClient, db: Session, user: User, api_key_header: dict
    ) -> None:
        other = UserFactory()
        theirs = UserConnectionFactory(user=other, provider="oura")
        _put(client, user.id, api_key_header, _body(1, paused_from=FROM, paused_until=UNTIL))
        assert _stored(db, other) is None
        assert theirs.id not in _marks(db)

    def test_needs_an_api_key(self, client: TestClient, db: Session, user: User) -> None:
        assert _put(client, user.id, {}, _body(1)).status_code == 401
        assert _stored(db, user) is None


class TestBody:
    @pytest.mark.parametrize("missing", ["version", "paused_from", "paused_until", "not_before"])
    def test_every_field_is_required(
        self, client: TestClient, db: Session, user: User, api_key_header: dict, missing: str
    ) -> None:
        body = _body(1, paused_from=FROM, paused_until=UNTIL)
        del body[missing]
        assert _put(client, user.id, api_key_header, body).status_code in (400, 422)
        assert _stored(db, user) is None

    @pytest.mark.parametrize(
        "change",
        [
            {"paused_until": None},
            {"paused_from": None},
            {"version": -1},
            {"version": 2**63},
            {"not_before": "2026-12-25T10:00:00"},
        ],
    )
    def test_a_malformed_state_is_refused(
        self, client: TestClient, db: Session, user: User, api_key_header: dict, change: dict
    ) -> None:
        body = _body(1, paused_from=FROM, paused_until=UNTIL) | change
        assert _put(client, user.id, api_key_header, body).status_code in (400, 422)
        assert _stored(db, user) is None


class TestMarks:
    def test_a_pause_marks_every_active_connection_and_only_those(
        self, client: TestClient, db: Session, user: User, connection: UserConnection, api_key_header: dict
    ) -> None:
        second = UserConnectionFactory(user=user, provider="whoop")
        UserConnectionFactory(user=user, provider="polar", status=ConnectionStatus.REVOKED)
        _put(client, user.id, api_key_header, _body(EPOCH_MS, paused_from=FROM, paused_until=UNTIL))
        assert _marks(db) == {connection.id: (FROM, EPOCH_MS), second.id: (FROM, EPOCH_MS)}

    @pytest.mark.parametrize(("existing", "kept"), [(-1, -1), (1, 0)])
    def test_a_second_pause_keeps_the_earlier_start_and_takes_the_new_version(
        self,
        client: TestClient,
        db: Session,
        user: User,
        connection: UserConnection,
        api_key_header: dict,
        existing: int,
        kept: int,
    ) -> None:
        CollectionCatchUpFactory(user_connection_id=connection.id, from_at=FROM + timedelta(days=existing), version=3)
        _put(client, user.id, api_key_header, _body(7, paused_from=FROM, paused_until=UNTIL))
        assert _marks(db) == {connection.id: (FROM + timedelta(days=kept), 7)}

    @pytest.mark.parametrize("version", [4, 5])
    def test_a_refused_write_during_a_pause_marks_nothing(
        self,
        client: TestClient,
        db: Session,
        user: User,
        connection: UserConnection,
        api_key_header: dict,
        version: int,
    ) -> None:
        CollectionStateFactory(user=user, version=5, paused=True)
        earlier = _body(version, paused_from=FROM - timedelta(days=9), paused_until=UNTIL)
        assert _put(client, user.id, api_key_header, earlier).json() == {"version": 5}
        assert _marks(db) == {}

    def test_ending_a_pause_keeps_the_mark(
        self, client: TestClient, db: Session, user: User, connection: UserConnection, api_key_header: dict
    ) -> None:
        _put(client, user.id, api_key_header, _body(1, paused_from=FROM, paused_until=UNTIL))
        _put(client, user.id, api_key_header, _body(2, not_before=NOW))
        assert _marks(db) == {connection.id: (FROM, 1)}

    def test_a_pause_that_is_already_over_marks_nothing(
        self, client: TestClient, db: Session, user: User, connection: UserConnection, api_key_header: dict
    ) -> None:
        _put(client, user.id, api_key_header, _body(1, paused_from=FROM, paused_until=NOW - timedelta(minutes=1)))
        assert _marks(db) == {}

    def test_a_beginning_ahead_of_our_clock_is_accepted_and_the_pause_holds_at_once(
        self, client: TestClient, db: Session, user: User, connection: UserConnection, api_key_header: dict
    ) -> None:
        ahead = datetime.now(UTC).replace(microsecond=0) + timedelta(minutes=5)
        response = _put(client, user.id, api_key_header, _body(1, paused_from=ahead, paused_until=UNTIL))
        assert response.status_code == 200
        assert collection_state_service.is_paused(db, user.id)
        assert _marks(db) == {connection.id: (ahead, 1)}

    def test_connections_and_tokens_stay_as_they_are(
        self, client: TestClient, db: Session, user: User, connection: UserConnection, api_key_header: dict
    ) -> None:
        columns = [c.key for c in UserConnection.__table__.columns]
        before = {c: getattr(connection, c) for c in columns}
        _put(client, user.id, api_key_header, _body(1, paused_from=FROM, paused_until=UNTIL))
        db.expire_all()
        assert {c: getattr(db.get(UserConnection, before["id"]), c) for c in columns} == before
