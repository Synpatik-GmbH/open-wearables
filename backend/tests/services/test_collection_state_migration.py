"""Migration e5a2c7d94b18: the tables it makes carry the whole feature, not only the models' own."""

import importlib.util
from datetime import UTC, datetime, timedelta
from pathlib import Path

from alembic.migration import MigrationContext
from alembic.operations import Operations
from sqlalchemy import inspect, text
from sqlalchemy.orm import Session

from app.schemas.collection_state import CollectionStateWrite
from app.services.collection_state_service import collection_state_service
from tests.factories import UserConnectionFactory, UserFactory

PATH = Path(__file__).parents[2] / "migrations/versions/2026_12_25_1200-e5a2c7d94b18_collection_state.py"
TABLES = ("collection_state", "collection_catch_up")
COMPARED = (*TABLES, "xml_uploads")
UPLOAD = "INSERT INTO xml_uploads (id, user_id, bucket, object_key) VALUES (gen_random_uuid(), :u, 'b', 'k')"
EPOCH_MS = 1_767_600_000_000


def _columns(db: Session) -> dict:
    inspector = inspect(db.connection())
    return {
        table: (
            [(c["name"], str(c["type"]), c["nullable"], c["default"]) for c in inspector.get_columns(table)],
            inspector.get_pk_constraint(table)["constrained_columns"],
            [(f["constrained_columns"], f["referred_table"], f["options"]) for f in inspector.get_foreign_keys(table)],
        )
        for table in COMPARED
    }


def test_down_and_up_give_the_tables_the_models_describe_and_they_work_for_an_existing_user(db: Session) -> None:
    spec = importlib.util.spec_from_file_location("collection_state_migration", PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    user = UserFactory()
    connection = UserConnectionFactory(user=user, provider="oura")
    db.flush()
    from_models = {table: (sorted(columns), *rest) for table, (columns, *rest) in _columns(db).items()}

    with Operations.context(MigrationContext.configure(db.connection())):
        module.downgrade()
        assert not set(TABLES) & set(inspect(db.connection()).get_table_names())
        db.execute(text(UPLOAD), {"u": user.id})
        module.upgrade()

    assert {table: (sorted(columns), *rest) for table, (columns, *rest) in _columns(db).items()} == from_models
    # A user from before the migration is not paused and has no limits.
    assert collection_state_service.snapshot(db, user.id) is None
    # Nor was an upload from before it refused.
    assert db.scalar(text("SELECT refused FROM xml_uploads WHERE user_id = :u"), {"u": user.id}) is False

    now = datetime.now(UTC)
    state = CollectionStateWrite(
        version=EPOCH_MS, paused_from=now, paused_until=now + timedelta(days=1), not_before=None
    )
    assert collection_state_service.write(db, user.id, state) == EPOCH_MS
    assert collection_state_service.is_paused(db, user.id)
    assert collection_state_service.catch_up_mark(db, connection.id) is not None

    db.execute(text("DELETE FROM user_connection WHERE id = :c"), {"c": connection.id})
    assert db.scalar(text("SELECT count(*) FROM collection_catch_up")) == 0
    db.execute(text('DELETE FROM "user" WHERE id = :u'), {"u": user.id})
    assert db.scalar(text("SELECT count(*) FROM collection_state")) == 0
