"""The file import routes and the storage message while collection is paused for the user."""

import contextlib
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from fastapi.exceptions import ResponseValidationError
from fastapi.testclient import TestClient
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.config import settings
from app.models import User, XmlUpload
from app.repositories.wearable_history_repository import WearableHistoryRepository
from app.services.apple.apple_xml.sns_service import SNSService
from app.services.apple.apple_xml.xml_upload_lifecycle import (
    delete_processed_files,
    mark_import,
    record_completed_upload,
)
from app.services.collection_state_service import COLLECTION_PAUSED_DETAIL
from tests.factories import CollectionStateFactory
from tests.services.test_sns_service import _notification

MODULE = "app.api.routes.v1.import_xml"
SNS = "app.services.apple.apple_xml.sns_service"
MULTIPART = {"key": "k", "upload_id": "u"}

ROUTES: dict[str, dict[str, Any]] = {
    "s3": {"json": {"filename": "export.xml"}},
    "s3/multipart/create": {"json": {"filename": "export.xml", "file_size": 200 * 1024 * 1024}},
    "s3/multipart/sign": {"json": MULTIPART | {"part_numbers": [1]}},
    "s3/multipart/complete": {"json": MULTIPART | {"parts": [{"part_number": 1, "etag": "e"}]}},
    "direct": {"files": {"file": ("export.xml", b"<HealthData/>")}},
}


@pytest.fixture
def doors() -> Iterator[list[MagicMock]]:
    with (
        patch(f"{MODULE}.presigned_url_service") as presigned,
        patch(f"{MODULE}.multipart_upload_service") as multipart,
        patch(f"{MODULE}.complete_and_process_aws_upload") as complete,
        patch(f"{MODULE}.process_xml_upload") as direct,
    ):
        yield [presigned, multipart, complete, direct]


def _post(client: TestClient, user: User, route: str, headers: dict[str, str]) -> Any:
    return client.post(f"/api/v1/users/{user.id}/import/apple/xml/{route}", headers=headers, **ROUTES[route])


@pytest.mark.parametrize("mode", ["client", "sns"])
@pytest.mark.parametrize("route", ROUTES)
def test_paused_is_409_and_nothing_is_started(
    client: TestClient,
    user: User,
    api_key_header: dict[str, str],
    doors: list[MagicMock],
    monkeypatch: pytest.MonkeyPatch,
    route: str,
    mode: str,
) -> None:
    monkeypatch.setattr(settings, "apple_xml_upload_completion_mode", mode)
    CollectionStateFactory(user=user, paused=True)
    response = _post(client, user, route, api_key_header)
    assert (response.status_code, response.json()["detail"]) == (409, COLLECTION_PAUSED_DETAIL)
    assert [door.mock_calls for door in doors] == [[]] * len(doors)


@pytest.mark.parametrize("route", ROUTES)
def test_resumed_reaches_the_import(
    client: TestClient, user: User, api_key_header: dict[str, str], doors: list[MagicMock], route: str
) -> None:
    CollectionStateFactory(user=user)
    # What the mocks return makes no valid response; that one of them was asked is the point.
    with contextlib.suppress(ResponseValidationError, ValidationError):
        assert _post(client, user, route, api_key_header).status_code != 409
    assert any(door.mock_calls for door in doors)


def test_an_upload_can_still_be_aborted(
    client: TestClient, user: User, api_key_header: dict[str, str], doors: list[MagicMock]
) -> None:
    CollectionStateFactory(user=user, paused=True)
    url = f"/api/v1/users/{user.id}/import/apple/xml/s3/multipart/abort"
    assert client.post(url, headers=api_key_header, json=MULTIPART).json()["status"] == "aborted"
    doors[1].abort_upload.assert_called_once()


@pytest.mark.parametrize(("paused", "state"), [(True, "failed"), (False, "pending_import")])
def test_a_finished_upload_is_acknowledged_and_its_file_left_to_the_clean_up(
    db: Session, user: User, monkeypatch: pytest.MonkeyPatch, paused: bool, state: str
) -> None:
    monkeypatch.setattr(settings, "apple_xml_upload_completion_mode", "sns")
    CollectionStateFactory(user=user, paused=paused)
    record = {
        "eventSource": "aws:s3",
        "s3": {"bucket": {"name": "b"}, "object": {"key": f"{user.id}/raw/export.xml"}},
    }
    with patch(f"{SNS}.process_aws_upload") as task, patch(f"{SNS}.SessionLocal") as session_local:
        session_local.return_value.__enter__.return_value = db
        result = SNSService()._process_s3_notification(_notification({"Records": [record]}))
    assert result.status_code == 202
    assert task.delay.call_count == (0 if paused else 1)
    assert db.scalar(select(XmlUpload.state).where(XmlUpload.user_id == user.id)) == state


@pytest.mark.parametrize(("connected_days_ago", "deleted"), [(30, True), (0, False), (None, False)])
def test_the_file_goes_once_the_apple_source_is_past_its_first_week(
    db: Session, user: User, connected_days_ago: int | None, deleted: bool
) -> None:
    """The clean-up's own rule, the same as after a failed import: until then the file is kept."""
    if connected_days_ago is not None:
        connected_at = datetime.now(UTC) - timedelta(days=connected_days_ago)
        WearableHistoryRepository().begin_source(db, user.id, "apple", connected_at)
    key = f"{user.id}/raw/export.xml"
    record_completed_upload(db, "b", key, str(user.id))
    mark_import(db, "b", key, "failed")
    s3 = MagicMock()
    delete_processed_files(db, s3)
    assert s3.delete_object.call_count == int(deleted)
