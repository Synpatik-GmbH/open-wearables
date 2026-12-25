from datetime import datetime
from uuid import UUID

from sqlalchemy import BigInteger, ForeignKey
from sqlalchemy.orm import Mapped, mapped_column

from app.database import BaseDbModel
from app.mappings import FKUser


class CollectionState(BaseDbModel):
    """Whether collection is paused for a user, and from when on data may be taken in.

    One row per user, written only by ``PUT /users/{user_id}/collection-state``, always as a
    whole. A user without a row is collected as if this table did not exist. An ended pause has
    neither ``paused_from`` nor ``paused_until``; a pause also ends by itself at ``paused_until``.
    ``version`` orders the writes: one that is not newer than the stored one changes nothing.
    Deleted with the user.
    """

    __tablename__ = "collection_state"

    user_id: Mapped[FKUser] = mapped_column(primary_key=True)
    version: Mapped[int] = mapped_column(BigInteger)
    paused_from: Mapped[datetime | None]
    paused_until: Mapped[datetime | None]
    not_before: Mapped[datetime | None]


class CollectionCatchUp(BaseDbModel):
    """Where a connection's next pull has to start, because a pause kept earlier pulls from running.

    ``version`` is the version of the state that set the mark last. A pull that succeeds deletes
    the mark only if that is still the version it read before it began, so a pause that starts
    during the pull keeps its mark. After a pull that was not complete the mark is used again from
    ``retry_at`` on, and after the last of a fixed number of ``attempts`` not any more (see
    ``CollectionStateService``). Deleted with the connection, which is deleted with the user.
    """

    __tablename__ = "collection_catch_up"

    user_connection_id: Mapped[UUID] = mapped_column(
        ForeignKey("user_connection.id", ondelete="CASCADE"), primary_key=True
    )
    from_at: Mapped[datetime]
    version: Mapped[int] = mapped_column(BigInteger)
    attempts: Mapped[int] = mapped_column(server_default="0")
    retry_at: Mapped[datetime | None]
