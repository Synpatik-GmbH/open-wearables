"""The routes that fetch or take in data refuse while collection is paused for the user.

Each refusal is paired with a user whose pause has ended, on the same route.
"""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.constants.sdk_providers import sdk_providers
from app.integrations.celery.tasks.process_sdk_upload_task import process_sdk_upload
from app.models import DataPointSeries, DataSource, PolarRegistration, User, WearableHistorySource
from app.services.collection_state_service import COLLECTION_PAUSED_DETAIL
from app.services.providers.polar.data_247 import Polar247Data
from app.services.sdk_token_service import create_sdk_user_token
from tests.factories import CollectionStateFactory, UserConnectionFactory, UserFactory
from tests.providers.polar.test_polar_no_lost_nights import FakePolar

SDK_BODY = {
    "provider": "apple",
    "sdkVersion": "1.0.0",
    "syncTimestamp": "2026-12-20T00:00:00Z",
    "data": {"records": [], "workouts": [], "sleep": []},
}


@pytest.fixture
def paused(user: User) -> User:
    CollectionStateFactory(user=user, paused=True)
    return user


@pytest.fixture
def resumed(user: User) -> User:
    CollectionStateFactory(user=user)
    return user


class TestPhoneUpload:
    @pytest.fixture
    def doors(self) -> Iterator[dict[str, MagicMock]]:
        module = "app.api.routes.v1.sdk_sync"
        with (
            patch(f"{module}.process_sdk_upload") as task,
            patch(f"{module}.store_raw_payload") as store,
            patch(f"{module}.put_payload_to_s3") as put,
        ):
            yield {"queued": task.delay, "stored": store, "offloaded": put}

    def _sync(self, client: TestClient, user_id: object, headers: dict[str, str], provider: str = "apple") -> Any:
        return client.post(f"/api/v1/sdk/users/{user_id}/sync", headers=headers, json=SDK_BODY | {"provider": provider})

    @pytest.mark.parametrize("provider", sorted(sdk_providers()))
    def test_paused_is_503_and_nothing_is_kept(
        self,
        client: TestClient,
        db: Session,
        paused: User,
        api_key_header: dict,
        doors: dict[str, MagicMock],
        provider: str,
    ) -> None:
        response = self._sync(client, paused.id, api_key_header, provider)
        assert (response.status_code, response.json()["detail"]) == (503, COLLECTION_PAUSED_DETAIL)
        for door in doors.values():
            door.assert_not_called()
        assert db.scalar(select(func.count()).select_from(WearableHistorySource)) == 0

    def test_an_upload_accepted_before_the_pause_is_processed_during_it(
        self, client: TestClient, db: Session, user: User, api_key_header: dict, doors: dict[str, MagicMock]
    ) -> None:
        when = (datetime.now(UTC) - timedelta(hours=2)).isoformat()
        beat = {"id": "r", "type": "HKQuantityTypeIdentifierHeartRate", "value": 61, "unit": "count/min"}
        beat |= {"startDate": when, "endDate": when}
        body = SDK_BODY | {"data": {"records": [beat], "workouts": [], "sleep": []}}
        url = f"/api/v1/sdk/users/{user.id}/sync"
        assert client.post(url, headers=api_key_header, json=body).status_code == 202
        CollectionStateFactory(user=user, paused=True)
        assert client.post(url, headers=api_key_header, json=body).status_code == 503
        doors["queued"].assert_called_once()
        with patch("app.integrations.celery.tasks.process_sdk_upload_task.SessionLocal") as session_local:
            session_local.return_value.__enter__.return_value = db
            session_local.return_value.__exit__.return_value = None
            process_sdk_upload.apply(args=doors["queued"].call_args.args, kwargs=doors["queued"].call_args.kwargs)
        statement = select(func.count()).select_from(DataPointSeries).join(DataSource)
        assert db.scalar(statement.where(DataSource.user_id == user.id)) == 1

    def test_resumed_is_queued(
        self, client: TestClient, resumed: User, api_key_header: dict, doors: dict[str, MagicMock]
    ) -> None:
        assert self._sync(client, resumed.id, api_key_header).status_code == 202
        doors["queued"].assert_called_once()

    def test_an_unknown_provider_is_still_a_400(self, client: TestClient, paused: User, api_key_header: dict) -> None:
        assert self._sync(client, paused.id, api_key_header, "nothing").status_code == 400

    def test_a_token_for_someone_else_is_still_a_403(self, client: TestClient, db: Session, paused: User) -> None:
        token = create_sdk_user_token("app", str(UserFactory().id))
        assert self._sync(client, paused.id, {"Authorization": f"Bearer {token}"}).status_code == 403


class TestSyncRoutes:
    @pytest.fixture
    def doors(self) -> Iterator[tuple[MagicMock, MagicMock]]:
        with (
            patch("app.api.routes.v1.sync_data.factory") as factory,
            patch("app.api.routes.v1.sync_data.sync_vendor_data") as task,
        ):
            factory.get_provider.return_value.workouts.load_data.return_value = True
            factory.get_provider.return_value.start_historical_sync.return_value = MagicMock(
                method="pull_api", task_id="t", message="m", days=None, start_date=None, end_date=None
            )
            task.delay.return_value.id = "t"
            yield factory.get_provider, task.delay

    @pytest.mark.parametrize("path", ["sync", "sync?async=false", "sync/historical"])
    def test_paused_is_409_and_nothing_is_asked(
        self, client: TestClient, paused: User, api_key_header: dict, doors: tuple[MagicMock, MagicMock], path: str
    ) -> None:
        response = client.post(f"/api/v1/providers/oura/users/{paused.id}/{path}", headers=api_key_header)
        assert (response.status_code, response.json()["detail"]) == (409, COLLECTION_PAUSED_DETAIL)
        for door in doors:
            door.assert_not_called()

    @pytest.mark.parametrize("path", ["sync", "sync?async=false", "sync/historical"])
    def test_resumed_is_answered(
        self, client: TestClient, resumed: User, api_key_header: dict, doors: tuple[MagicMock, MagicMock], path: str
    ) -> None:
        response = client.post(f"/api/v1/providers/oura/users/{resumed.id}/{path}", headers=api_key_header)
        assert response.status_code == 200
        assert any(door.called for door in doors)


class TestLiveWorkoutRoutes:
    """They store nothing, but they fetch from the provider."""

    @pytest.fixture
    def provider(self) -> Iterator[MagicMock]:
        with patch("app.api.routes.v1.vendor_workouts.factory") as factory:
            workouts = factory.get_provider.return_value.workouts
            workouts.get_workouts_from_api.return_value = [{"id": "w"}]
            workouts.get_workout_detail_from_api.return_value = {"id": "w"}
            yield factory.get_provider

    @pytest.mark.parametrize("path", ["workouts", "workouts/w"])
    def test_paused_is_409_and_the_provider_is_not_asked(
        self, client: TestClient, paused: User, api_key_header: dict, provider: MagicMock, path: str
    ) -> None:
        response = client.get(f"/api/v1/providers/suunto/users/{paused.id}/{path}", headers=api_key_header)
        assert (response.status_code, response.json()["detail"]) == (409, COLLECTION_PAUSED_DETAIL)
        provider.assert_not_called()

    @pytest.mark.parametrize("path", ["workouts", "workouts/w"])
    def test_resumed_is_answered(
        self, client: TestClient, resumed: User, api_key_header: dict, provider: MagicMock, path: str
    ) -> None:
        response = client.get(f"/api/v1/providers/suunto/users/{resumed.id}/{path}", headers=api_key_header)
        assert response.status_code == 200
        assert "w" in response.text


class TestLastNight:
    @pytest.fixture
    def polar(self) -> Iterator[FakePolar]:
        fake = FakePolar()
        with patch.object(Polar247Data, "_make_api_request", side_effect=fake):
            yield fake

    def _ask(self, client: TestClient, db: Session, user: User, headers: dict[str, str]) -> Any:
        connection = UserConnectionFactory(user=user, provider="polar")
        db.add(
            PolarRegistration(
                user_connection_id=connection.id, registered=True, attempts=1, updated_at=datetime.now(UTC)
            )
        )
        db.commit()
        return client.post(f"/api/v1/providers/polar/users/{user.id}/sync/last-night", headers=headers)

    def test_paused_is_refused_in_the_routes_own_words_and_spends_no_ask(
        self, client: TestClient, db: Session, paused: User, api_key_header: dict, polar: FakePolar
    ) -> None:
        with patch("app.services.providers.polar.last_night.claim_on_open") as claim:
            response = self._ask(client, db, paused, api_key_header)
        assert response.status_code == 200
        assert response.json() == {"outcome": "refused", "reason": "collection_paused", "stored": 0}
        claim.assert_not_called()
        assert polar.calls == []

    def test_resumed_is_fetched(
        self, client: TestClient, db: Session, resumed: User, api_key_header: dict, polar: FakePolar
    ) -> None:
        assert self._ask(client, db, resumed, api_key_header).json()["outcome"] == "fetched"
        assert polar.calls
