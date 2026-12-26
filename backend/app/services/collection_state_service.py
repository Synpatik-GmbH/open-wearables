"""Collection paused for a user: the one place every way in asks.

A state that is missing or cannot be read counts as not paused and without limits (see the repository).
"""

from datetime import UTC, datetime, timedelta
from logging import getLogger
from uuid import UUID

from fastapi import HTTPException, status
from sqlalchemy.orm import Session

from app.repositories.collection_state_repository import CatchUpMark, CollectionSnapshot, CollectionStateRepository
from app.schemas.collection_state import CollectionStateWrite
from app.utils.structured_logging import log_structured

logger = getLogger(__name__)

# What a way in that answers with a reason says while collection is paused.
COLLECTION_PAUSED = "collection_paused"
COLLECTION_PAUSED_DETAIL = "Collection is paused for this user"

# How long a mark waits after each pull from it that was not complete. The pull after the last wait
# is the last one: eight in all, over a little more than three days. In between, and afterwards, the
# connection is pulled from its cursor as usual.
CATCH_UP_RETRY_AFTER = tuple(timedelta(hours=hours) for hours in (1, 2, 4, 8, 16, 24, 24))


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
        return self.repo.snapshot(db, user_id)

    def is_paused(self, db: Session, user_id: UUID | str | None) -> bool:
        snapshot = self.snapshot(db, user_id)
        return snapshot is not None and snapshot.paused

    def refuse_if_paused(self, db: Session, user_id: UUID | str) -> None:
        """For a route that was asked to fetch or take in data: 409 while collection is paused."""
        if self.is_paused(db, user_id):
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=COLLECTION_PAUSED_DETAIL)

    def catch_up_mark(self, db: Session, connection_id: UUID) -> CatchUpMark | None:
        """The mark the next pull starts from. None when there is none, or while it waits for its next attempt."""
        mark = self.repo.mark_of(db, connection_id)
        if mark is None or (mark.retry_at is not None and datetime.now(UTC) < mark.retry_at):
            return None
        if mark.attempts > len(CATCH_UP_RETRY_AFTER):
            log_structured(
                logger,
                "warning",
                "Gave up on the pull after a pause: no attempt was complete",
                user_connection_id=str(connection_id),
                attempts=mark.attempts,
            )
            self.clear_mark(db, connection_id, mark)
            return None
        return mark

    def count_catch_up(self, db: Session, connection_id: UUID, mark: CatchUpMark) -> None:
        """Before the pull asks for anything, so that one that is killed counts too."""
        waits = (*CATCH_UP_RETRY_AFTER, timedelta(0))
        self.repo.count_attempt(db, connection_id, mark, datetime.now(UTC) + waits[mark.attempts])
        db.commit()

    def mark_refused_history(self, db: Session, connection_id: UUID, from_at: datetime, version: int) -> None:
        """Remember what a refused historical pull would have asked for, for the first pull after the pause."""
        self.repo.mark_connection(db, connection_id, from_at, version)
        db.commit()

    def clear_mark(self, db: Session, connection_id: UUID, mark: CatchUpMark) -> None:
        """The pull that ``mark`` was read for was complete. A mark set again since then stays."""
        self.repo.delete_mark(db, connection_id, mark.version)
        db.commit()


collection_state_service = CollectionStateService()
