"""
Main pytest configuration for Open Wearables backend tests.

Following patterns from know-how-tests.md:
- PostgreSQL test database with transaction rollback (via testcontainers or external DB)
- Auto-use fixtures for global mocking
- Factory pattern for test data
"""

import importlib.util
import os
import sys
from collections.abc import Generator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch
from urllib.parse import urlparse

import pytest
import redis as redis_lib
from alembic.migration import MigrationContext
from alembic.operations import Operations
from fastapi.testclient import TestClient
from sqlalchemy import Column, create_engine, event, text
from sqlalchemy.orm import Session, sessionmaker
from testcontainers.postgres import PostgresContainer
from testcontainers.redis import RedisContainer

from app.config import settings
from app.database import BaseDbModel, _get_db_dependency
from app.integrations.redis_client import get_redis_client
from app.main import api
from app.models import SeriesTypeDefinition
from app.schemas.enums import SERIES_TYPE_DEFINITIONS
from tests import factories

# Set test environment before importing app modules
os.environ["ENV"] = "test"
os.environ["SECRET_KEY"] = "test-secret-key-for-testing-only"
os.environ["MASTER_KEY"] = "dGVzdC1tYXN0ZXIta2V5LWZvci10ZXN0aW5nLW9ubHk="  # base64 test key


@pytest.fixture(scope="session")
def _postgres_url() -> Generator[str, None, None]:
    """
    Provide a PostgreSQL connection URL for tests.

    - If TEST_DATABASE_URL is set (e.g. in CI), use it directly.
    - Otherwise, spin up a PostgreSQL container via testcontainers.
    """
    explicit_url = os.environ.get("TEST_DATABASE_URL")
    if explicit_url:
        yield explicit_url
        return

    with PostgresContainer(
        image="postgres:18",
        username="open-wearables",
        password="open-wearables",
        dbname="open_wearables_test",
        driver="psycopg",
    ) as pg:
        yield pg.get_connection_url()


@pytest.fixture(scope="session")
def engine(_postgres_url: str) -> Any:
    """Create test database engine and tables."""
    test_engine = create_engine(
        _postgres_url,
        pool_pre_ping=True,
        pool_size=5,
        max_overflow=10,
    )
    BaseDbModel.metadata.create_all(bind=test_engine)
    # PostgreSQL functions/triggers are operational schema, absent from create_all.
    # Install the actual new migration in this private Testcontainers database.

    migration_path = (
        Path(__file__).parents[1] / "migrations/versions/2026_10_21_0700-a29691004b01_wearable_history_sources.py"
    )
    migration_spec = importlib.util.spec_from_file_location("history_schema", migration_path)
    migration = importlib.util.module_from_spec(migration_spec)
    migration_spec.loader.exec_module(migration)
    with test_engine.begin() as connection, Operations.context(MigrationContext.configure(connection)):
        Operations(MigrationContext.configure(connection)).drop_table("wearable_history_sources")
        Operations(MigrationContext.configure(connection)).drop_column(
            "data_point_series_archive", "history_start_date"
        )
        migration.upgrade()
        # 2.96.9.2: the purge-state migration builds on the table the migration above just made.
        purge_path = migration_path.parent / "2026_10_21_2300-c4e1d2b7a9f3_wearable_history_purge_state.py"
        purge_spec = importlib.util.spec_from_file_location("history_purge_schema", purge_path)
        purge_migration = importlib.util.module_from_spec(purge_spec)
        purge_spec.loader.exec_module(purge_migration)
        Operations(MigrationContext.configure(connection)).drop_table("xml_uploads")
        purge_migration.upgrade()
        # Calibra 2.71.3.2: Garmin's nightly HRV joins the night-metric list of the two functions.
        nightly_path = migration_path.parent / "2026_10_28_1900-7c2f4e9a1b30_garmin_nightly_hrv_is_night_physiology.py"
        nightly_spec = importlib.util.spec_from_file_location("garmin_nightly_schema", nightly_path)
        nightly_migration = importlib.util.module_from_spec(nightly_spec)
        nightly_spec.loader.exec_module(nightly_migration)
        nightly_migration.upgrade()
        # Calibra 2.72.2: Google's daily HRV joins the night-metric list of the two functions.
        google_path = migration_path.parent / "2026_10_29_1200-9d3b6f2e8a41_google_hrv_daily_is_night_physiology.py"
        google_spec = importlib.util.spec_from_file_location("google_daily_schema", google_path)
        google_migration = importlib.util.module_from_spec(google_spec)
        google_spec.loader.exec_module(google_migration)
        google_migration.upgrade()
        # FORK: that migration makes xml_uploads without the column added later; take it from the model.
        refused = BaseDbModel.metadata.tables["xml_uploads"].c.refused
        Operations(MigrationContext.configure(connection)).add_column(
            "xml_uploads",
            Column(refused.name, refused.type, server_default=refused.server_default.arg, nullable=refused.nullable),
        )

    # Seed series type definitions (these need to exist for foreign key constraints)
    with Session(bind=test_engine) as session:
        for type_id, enum, unit in SERIES_TYPE_DEFINITIONS:
            # Skip series types with codes exceeding VARCHAR(32) limit
            if len(enum.value) > 32:
                continue
            existing = session.query(SeriesTypeDefinition).filter(SeriesTypeDefinition.id == type_id).first()
            if not existing:
                series_type = SeriesTypeDefinition(id=type_id, code=enum.value, unit=unit)
                session.add(series_type)
        session.commit()
        # Reset the sequence so auto-generated IDs don't collide with seeded ones
        session.execute(
            text("SELECT setval('series_type_definition_id_seq', (SELECT MAX(id) FROM series_type_definition))")
        )
        session.commit()

    try:
        yield test_engine
    finally:
        # Operational functions/triggers survive metadata.drop_all. Remove them while
        # their tables still exist so a second TEST_DATABASE_URL invocation can start.
        with test_engine.begin() as connection, Operations.context(MigrationContext.configure(connection)):
            migration.downgrade()
        BaseDbModel.metadata.drop_all(bind=test_engine)
        test_engine.dispose()


@pytest.fixture(scope="session")
def session_factory(engine: Any) -> Any:
    """Create session factory bound to test engine."""
    return sessionmaker(autocommit=False, autoflush=False, bind=engine)


@pytest.fixture
def db(engine: Any, session_factory: Any) -> Generator[Session, None, None]:
    """
    Create a test database session with transaction rollback.
    Each test runs in its own transaction that gets rolled back.
    """
    connection = engine.connect()
    transaction = connection.begin()
    session = session_factory(bind=connection)

    # Begin a nested transaction (savepoint)
    nested = connection.begin_nested()

    # If the application code calls commit, restart the savepoint
    @event.listens_for(session, "after_transaction_end")
    def restart_savepoint(session: Session, transaction: Any) -> None:
        nonlocal nested
        if not nested.is_active:
            nested = connection.begin_nested()

    yield session

    # Rollback everything
    session.close()
    transaction.rollback()
    connection.close()


@pytest.fixture(autouse=True)
def set_factory_session(db: Session) -> Generator[None, None, None]:
    """Set database session for all factory-boy factories."""
    for name, obj in vars(factories).items():
        if isinstance(obj, type) and hasattr(obj, "_meta") and hasattr(obj._meta, "sqlalchemy_session"):
            obj._meta.sqlalchemy_session = db
    yield
    # Clear session after test
    for name, obj in vars(factories).items():
        if isinstance(obj, type) and hasattr(obj, "_meta") and hasattr(obj._meta, "sqlalchemy_session"):
            obj._meta.sqlalchemy_session = None


@pytest.fixture
def client(db: Session) -> Generator[TestClient, None, None]:
    """
    Create a test client with database dependency override.
    """

    def override_get_db() -> Generator[Session, None, None]:
        yield db

    api.dependency_overrides[_get_db_dependency] = override_get_db

    with TestClient(api) as test_client:
        yield test_client

    api.dependency_overrides.clear()


# ============================================================================
# Infrastructure: Redis
# ============================================================================


@pytest.fixture(scope="session")
def _redis_url() -> Generator[str, None, None]:
    """
    Provide a Redis connection URL for tests.

    - If TEST_REDIS_URL is set (e.g. in CI), use it directly.
    - Otherwise, spin up a Redis container via testcontainers.
    """
    explicit_url = os.environ.get("TEST_REDIS_URL")
    if explicit_url:
        yield explicit_url
        return

    with RedisContainer(image="redis:7") as r:
        host = r.get_container_host_ip()
        port = r.get_exposed_port(6379)
        yield f"redis://{host}:{port}/0"


@pytest.fixture(scope="session", autouse=True)
def _configure_redis(_redis_url: str) -> Generator[None, None, None]:
    """
    Point app settings at the test Redis instance for the whole session.

    Uses patch.object instead of env vars because settings is already
    instantiated from config/.env at import time.
    """
    parsed = urlparse(_redis_url)
    with (
        patch.object(settings, "redis_host", parsed.hostname or "localhost"),
        patch.object(settings, "redis_port", parsed.port or 6379),
    ):
        yield


@pytest.fixture(autouse=True)
def flush_redis(_redis_url: str) -> Generator[None, None, None]:
    """Flush Redis state before each test to ensure isolation."""
    redis_lib.from_url(_redis_url).flushdb()
    get_redis_client.cache_clear()
    yield
    redis_lib.from_url(_redis_url).flushdb()
    get_redis_client.cache_clear()


# ============================================================================
# Auto-use fixtures for global mocking
# ============================================================================


@pytest.fixture(scope="session", autouse=True)
def mock_svix_lifespan() -> Generator[MagicMock, None, None]:
    """Prevent register_event_types() from making ~170 HTTP calls to Svix on
    every TestClient lifespan startup during tests."""
    with patch("app.services.outgoing_webhooks.svix.register_event_types") as mock:
        yield mock


@pytest.fixture(autouse=True)
def mock_webhook_dispatch() -> Generator[MagicMock, None, None]:
    """Prevent outgoing webhook tasks from attempting real Redis/Celery connections.

    Patches the Celery task's delay so tests that don't care about webhook
    emission never hang on a missing broker.  Tests that DO verify dispatch
    behaviour override this via their own @patch decorator (innermost wins).
    """
    with patch("app.integrations.celery.tasks.emit_webhook_event_task.emit_webhook_event") as mock:
        mock.delay.return_value = None
        yield mock


@pytest.fixture(autouse=True)
def mock_finalize_workout_zones() -> Generator[MagicMock, None, None]:
    """Prevent the workout settle-debounce task from attempting a real Redis/Celery enqueue.

    Ingest now schedules ``finalize_workout_zones`` for every workout (deferring
    ``workout.created`` until the HR trace settles), so tests that don't care about the
    debounce must not enqueue a real task. Patches ONLY ``.apply_async`` on the real task
    object (mirrors ``mock_webhook_dispatch``): the task's own reschedule uses its
    module-global name, so patching the whole object would swallow that call — patching the
    method leaves the task callable while stubbing the enqueue. Tests that verify scheduling
    override ``.apply_async`` via their own @patch (innermost wins)."""
    with patch("app.integrations.celery.tasks.finalize_workout_zones_task.finalize_workout_zones.apply_async") as mock:
        yield mock


@pytest.fixture(autouse=True)
def mock_dashboard_stats_refresh() -> Generator[MagicMock, None, None]:
    """Prevent the on-demand dashboard stats refresh task from hitting a real broker.

    ``get_total_data_points`` dispatches this task on a cold/stale cache; without this patch the
    dispatch would try to connect to a missing broker and hang the test.
    """
    with patch(
        "app.integrations.celery.tasks.refresh_dashboard_stats_task.refresh_dashboard_total_data_points"
    ) as mock:
        mock.apply_async.return_value = None
        mock.delay.return_value = None
        yield mock


@pytest.fixture(autouse=True)
def mock_celery_tasks(monkeypatch: pytest.MonkeyPatch) -> Generator[MagicMock, None, None]:
    """Mock Celery tasks to run synchronously."""
    mock_task = MagicMock()
    mock_task.delay.return_value = MagicMock()
    mock_task.apply_async.return_value = MagicMock()

    mock_handler_celery = MagicMock()
    mock_handler_celery.send_task.return_value.id = "mock-task-id"

    with (
        patch("celery.current_app") as mock_celery,
        # Prevent webhook handler from dispatching the backfill Celery task
        patch("app.services.providers.garmin.webhook_handler.celery_app", mock_handler_celery),
    ):
        # Configure Celery to use in-memory broker and result backend
        # We Mock the conf object to return our test settings
        mock_conf = MagicMock()
        mock_conf.__getitem__ = lambda s, k: {
            "task_always_eager": True,
            "task_eager_propagates": True,
            "broker_url": "memory://",
            "result_backend": "cache+memory://",
        }.get(k)

        # When update is called, we don't want to actually connect to Redis
        mock_conf.update = MagicMock()
        mock_celery.conf = mock_conf

        yield mock_task


@pytest.fixture(autouse=True)
def mock_external_apis() -> Generator[dict[str, MagicMock], None, None]:
    """Mock external API calls (Garmin, Polar, Suunto, AWS)."""
    mocks: dict[str, MagicMock] = {}

    # Configure boto3 S3 mock
    mock_s3 = MagicMock()
    mock_s3.generate_presigned_url.return_value = "https://test-bucket.s3.amazonaws.com/test-key"
    mock_s3.generate_presigned_post.return_value = {
        "url": "https://test-bucket.s3.amazonaws.com",
        "fields": {
            "key": "test-user/raw/test.xml",
            "Content-Type": "application/xml",
            "policy": "test-policy",
            "x-amz-algorithm": "AWS4-HMAC-SHA256",
            "x-amz-credential": "test-credential",
            "x-amz-date": "20251217T000000Z",
            "x-amz-signature": "test-signature",
        },
    }
    mock_s3.head_bucket.return_value = {}
    mock_s3.put_object.return_value = {"ETag": "test-etag"}
    mock_s3.create_multipart_upload.return_value = {"UploadId": "test-upload-id"}
    mock_s3.list_parts.return_value = {
        "Parts": [{"PartNumber": 1, "ETag": "e1"}],
        "IsTruncated": False,
    }
    mock_s3.complete_multipart_upload.return_value = {"ETag": "test-etag", "Key": "test-user/raw/test.xml"}
    mock_s3.abort_multipart_upload.return_value = {}

    garmin_handler = "app.services.providers.garmin.webhook_handler"

    with (
        patch("httpx.AsyncClient") as mock_httpx,
        patch("boto3.client", return_value=mock_s3) as mock_boto3,
        patch("requests.Session") as mock_requests,
        patch.object(settings, "aws_bucket_name", "test-bucket"),
        patch("app.services.apple.apple_xml.aws_service.get_s3_client", return_value=mock_s3),
        patch("app.services.apple.apple_xml.presigned_url_service.get_s3_client", return_value=mock_s3),
        patch("app.services.apple.apple_xml.multipart_upload_service.get_s3_client", return_value=mock_s3),
        patch("app.services.apple.apple_xml.presigned_url_service.get_public_s3_client", return_value=mock_s3),
        patch("app.services.apple.apple_xml.multipart_upload_service.get_public_s3_client", return_value=mock_s3),
        patch("app.integrations.celery.tasks.process_aws_upload_task.get_s3_client", return_value=mock_s3),
        patch(
            "app.services.apple.apple_xml.presigned_url_service.presigned_url_service.s3_client", mock_s3, create=True
        ),
        patch(
            "app.services.apple.apple_xml.presigned_url_service.presigned_url_service.public_s3_client",
            mock_s3,
            create=True,
        ),
        patch(
            "app.services.apple.apple_xml.multipart_upload_service.multipart_upload_service.s3_client",
            mock_s3,
            create=True,
        ),
        patch(
            "app.services.apple.apple_xml.multipart_upload_service.multipart_upload_service.public_s3_client",
            mock_s3,
            create=True,
        ),
        patch(f"{garmin_handler}.mark_type_success", return_value=False),
        patch(
            f"{garmin_handler}.get_backfill_status",
            return_value={"overall_status": "complete", "current_window": 0, "total_windows": 0},
        ),
    ):
        mocks["httpx"] = mock_httpx
        mocks["boto3"] = mock_boto3
        mocks["requests"] = mock_requests
        mocks["s3"] = mock_s3

        yield mocks


@pytest.fixture(autouse=True)
def fast_password_hashing(monkeypatch: pytest.MonkeyPatch) -> None:
    """Speed up tests by using simple password hashing."""

    def simple_hash(password: str) -> str:
        return f"hashed_{password}"

    def simple_verify(plain: str, hashed: str) -> bool:
        return hashed == f"hashed_{plain}"

    # Patch in the source module
    monkeypatch.setattr("app.utils.security.get_password_hash", simple_hash)
    monkeypatch.setattr("app.utils.security.verify_password", simple_verify)
    # Also patch in modules that import these functions directly (use sys.modules to avoid name shadowing)
    if "app.services.developer_service" in sys.modules:
        monkeypatch.setattr(sys.modules["app.services.developer_service"], "get_password_hash", simple_hash)
    monkeypatch.setattr("app.api.routes.v1.auth.verify_password", simple_verify)


# ============================================================================
# Shared test utilities
# ============================================================================


@pytest.fixture
def api_v1_prefix() -> str:
    """Return the API v1 prefix."""
    return "/api/v1"
