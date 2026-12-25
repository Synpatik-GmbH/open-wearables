"""Statements for ``collection_state`` and ``collection_catch_up``; the service owns the transactions.

``snapshot`` and ``mark_of`` never raise. A state that cannot be read counts as none: a fault here
must never stop the collection of a user who is not paused.
"""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from logging import getLogger
from uuid import UUID

from sqlalchemy import BigInteger, Connection, Row, Select, delete, func, literal, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.orm import Session

from app.models import CollectionCatchUp, CollectionState, User, UserConnection
from app.schemas.auth import ConnectionStatus
from app.utils.collection_limits import CollectionLimits
from app.utils.structured_logging import log_structured

logger = getLogger(__name__)


@dataclass(frozen=True)
class CollectionSnapshot:
    """A user's state as read at one moment of the database's clock."""

    version: int
    paused: bool
    limits: CollectionLimits

    @classmethod
    def at(
        cls, now: datetime, *, version: int, paused_until: datetime | None, not_before: datetime | None
    ) -> "CollectionSnapshot":
        return cls(
            version=version,
            paused=paused_until is not None and now < paused_until,
            limits=CollectionLimits.at(now, not_before),
        )


@dataclass(frozen=True)
class CatchUpMark:
    from_at: datetime
    version: int
    attempts: int = 0
    retry_at: datetime | None = None


class CollectionStateRepository:
    def snapshot(self, db: Session, user_id: UUID | str | None) -> CollectionSnapshot | None:
        """The user's state now. None when there is none, or when it cannot be read."""
        try:
            user_uuid = user_id if isinstance(user_id, UUID) else UUID(str(user_id))
        except ValueError:
            return None
        return self._read(db, lambda connection: self.get(connection, user_uuid), user_id=str(user_uuid))

    def mark_of(self, db: Session, connection_id: UUID) -> CatchUpMark | None:
        return self._read(
            db, lambda connection: self.get_mark(connection, connection_id), user_connection_id=str(connection_id)
        )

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
                error_code=type(e).__name__,
                **attributes,
            )
            return None

    def get(self, connection: Connection, user_id: UUID) -> CollectionSnapshot | None:
        """Takes the bare connection: a read through the session could flush the caller's pending rows."""
        row: Row | None = connection.execute(
            select(
                CollectionState.version,
                CollectionState.paused_until,
                CollectionState.not_before,
                func.clock_timestamp().label("now"),
            ).where(CollectionState.user_id == user_id)
        ).one_or_none()
        if row is None:
            return None
        return CollectionSnapshot.at(
            row.now, version=row.version, paused_until=row.paused_until, not_before=row.not_before
        )

    def lock_user(self, db: Session, user_id: UUID) -> bool:
        """Hold the user row against deletion until the transaction ends. False when there is none."""
        return (
            db.scalar(select(User.id).where(User.id == user_id).with_for_update(read=True, key_share=True)) is not None
        )

    def replace(
        self,
        db: Session,
        user_id: UUID,
        *,
        version: int,
        paused_from: datetime | None,
        paused_until: datetime | None,
        not_before: datetime | None,
    ) -> bool:
        """Store the whole state if its version is newer than the stored one. False: nothing changed."""
        statement = insert(CollectionState).values(
            user_id=user_id,
            version=version,
            paused_from=paused_from,
            paused_until=paused_until,
            not_before=not_before,
        )
        new = statement.excluded
        return (
            db.scalar(
                statement.on_conflict_do_update(
                    index_elements=[CollectionState.user_id],
                    set_={
                        "version": new.version,
                        "paused_from": new.paused_from,
                        "paused_until": new.paused_until,
                        "not_before": new.not_before,
                    },
                    where=new.version > CollectionState.version,
                ).returning(CollectionState.version)
            )
            is not None
        )

    def stored_version(self, db: Session, user_id: UUID) -> int | None:
        return db.scalar(select(CollectionState.version).where(CollectionState.user_id == user_id))

    def mark_active_connections(self, db: Session, user_id: UUID, from_at: datetime, version: int) -> None:
        self._mark(
            db,
            select(UserConnection.id, literal(from_at), literal(version, BigInteger)).where(
                UserConnection.user_id == user_id, UserConnection.status == ConnectionStatus.ACTIVE
            ),
        )

    def mark_connection(self, db: Session, connection_id: UUID, from_at: datetime, version: int) -> None:
        self._mark(
            db,
            select(UserConnection.id, literal(from_at), literal(version, BigInteger)).where(
                UserConnection.id == connection_id
            ),
        )

    @staticmethod
    def _mark(db: Session, connections: Select) -> None:
        """Set marks; one that exists keeps its earlier start, takes the later version and starts counting anew."""
        statement = insert(CollectionCatchUp).from_select(["user_connection_id", "from_at", "version"], connections)
        db.execute(
            statement.on_conflict_do_update(
                index_elements=[CollectionCatchUp.user_connection_id],
                set_={
                    "from_at": func.least(CollectionCatchUp.from_at, statement.excluded.from_at),
                    "version": func.greatest(CollectionCatchUp.version, statement.excluded.version),
                    "attempts": 0,
                    "retry_at": None,
                },
            )
        )

    def get_mark(self, connection: Connection, connection_id: UUID) -> CatchUpMark | None:
        row = connection.execute(
            select(
                CollectionCatchUp.from_at,
                CollectionCatchUp.version,
                CollectionCatchUp.attempts,
                CollectionCatchUp.retry_at,
            ).where(CollectionCatchUp.user_connection_id == connection_id)
        ).one_or_none()
        return CatchUpMark(**row._mapping) if row is not None else None

    def count_attempt(self, db: Session, connection_id: UUID, mark: CatchUpMark, retry_at: datetime) -> None:
        """One more pull starts from ``mark``. A mark that a later pause has set again is left alone."""
        db.execute(
            update(CollectionCatchUp)
            .where(CollectionCatchUp.user_connection_id == connection_id, CollectionCatchUp.version == mark.version)
            .values(attempts=mark.attempts + 1, retry_at=retry_at)
        )

    def delete_mark(self, db: Session, connection_id: UUID, version: int) -> None:
        """Delete the mark unless a later pause has set it again since ``version`` was read."""
        db.execute(
            delete(CollectionCatchUp).where(
                CollectionCatchUp.user_connection_id == connection_id, CollectionCatchUp.version == version
            )
        )
