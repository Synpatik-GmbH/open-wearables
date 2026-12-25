"""Collection paused for a user: the one place every way in asks.

A state that is missing or cannot be read counts as not paused and without limits: a fault here
must never stop the collection of a user who is not paused.
"""

from collections.abc import Callable
from datetime import datetime
from logging import getLogger
from uuid import UUID

from fastapi import HTTPException, status
from sqlalchemy import Connection
from sqlalchemy.orm import Session

from app.repositories.collection_state_repository import CatchUpMark, CollectionSnapshot, CollectionStateRepository
from app.schemas.collection_state import CollectionStateWrite
from app.services.sync_error_code import error_code
from app.utils.collection_limits import CollectionLimits
from app.utils.structured_logging import log_structured

logger = getLogger(__name__)

# What a way in that answers with a reason says while collection is paused.
COLLECTION_PAUSED = "collection_paused"
COLLECTION_PAUSED_DETAIL = "Collection is paused for this user"


class CollectionStateService:
    def __init__(self) -> None:
        self.repo = CollectionStateRepository()

    def write(self, db: Session, user_id: UUID, state: CollectionStateWrite) -> int:
        """Store ``state`` if it is newer than the stored one, and return the version stored now.

        A state that leaves the user paused also marks every active connection in the same
        transaction, so that the first pull after the pause goes back to where it began.
        """
        if not self.repo.lock_user(db, user_id):
            db.rollback()
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"User with ID: {user_id} not found.")
        applied = self.repo.replace(
            db,
            user_id,
            version=state.version,
            paused_from=state.paused_from,
            paused_until=state.paused_until,
            not_before=state.not_before,
        )
        if applied and state.paused_from is not None:
            snapshot = self.repo.get(db.connection(), user_id)
            if snapshot is not None and snapshot.paused:
                self.repo.mark_active_connections(db, user_id, state.paused_from, state.version)
        stored = state.version if applied else self.repo.stored_version(db, user_id)
        db.commit()
        return stored if stored is not None else state.version

    def snapshot(self, db: Session, user_id: UUID | str | None) -> CollectionSnapshot | None:
        """The user's state now. None when there is none, or when it cannot be read."""
        try:
            user_uuid = user_id if isinstance(user_id, UUID) else UUID(str(user_id))
        except ValueError:
            return None
        return self._read(db, lambda connection: self.repo.get(connection, user_uuid), user_id=str(user_uuid))

    def is_paused(self, db: Session, user_id: UUID | str | None) -> bool:
        snapshot = self.snapshot(db, user_id)
        return snapshot is not None and snapshot.paused

    def limits(self, db: Session, user_id: UUID | str | None) -> CollectionLimits | None:
        """How far back data is taken in for the user. None: everything is."""
        snapshot = self.snapshot(db, user_id)
        return snapshot.limits if snapshot is not None else None

    def refuse_if_paused(self, db: Session, user_id: UUID | str) -> None:
        """For a route that was asked to fetch or take in data: 409 while collection is paused."""
        if self.is_paused(db, user_id):
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=COLLECTION_PAUSED_DETAIL)

    def catch_up_mark(self, db: Session, connection_id: UUID) -> CatchUpMark | None:
        return self._read(
            db, lambda connection: self.repo.get_mark(connection, connection_id), user_connection_id=str(connection_id)
        )

    def mark_refused_connect_pull(self, db: Session, connection_id: UUID, from_at: datetime, version: int) -> None:
        """Remember what the pull at connect would have asked for, for the first pull after the pause."""
        self.repo.mark_connection(db, connection_id, from_at, version)
        db.commit()

    def clear_mark(self, db: Session, connection_id: UUID, mark: CatchUpMark) -> None:
        """The pull that ``mark`` was read for succeeded. A mark set again since then stays."""
        self.repo.delete_mark(db, connection_id, mark.version)
        db.commit()

    @staticmethod
    def _read[T](db: Session, read: Callable[[Connection], T | None], **attributes: str) -> T | None:
        """Read in a savepoint of its own, so that a failed read leaves the caller's transaction usable."""
        try:
            connection = db.connection()
            with connection.begin_nested():
                return read(connection)
        except Exception as e:
            log_structured(
                logger,
                "error",
                "Could not read the collection state; treated as not paused",
                error_code=error_code(e),
                **attributes,
            )
            return None


collection_state_service = CollectionStateService()
