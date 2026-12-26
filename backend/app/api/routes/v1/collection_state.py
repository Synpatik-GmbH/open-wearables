from uuid import UUID

from fastapi import APIRouter

from app.database import DbSession
from app.schemas.collection_state import CollectionStateVersion, CollectionStateWrite
from app.services import ApiKeyDep
from app.services.collection_state_service import collection_state_service

router = APIRouter()


@router.put("/users/{user_id}/collection-state")
def put_collection_state(
    user_id: UUID, state: CollectionStateWrite, db: DbSession, _api_key: ApiKeyDep
) -> CollectionStateVersion:
    """Pause or resume the collection of a user's data, on every way in.

    The body is the whole state. It replaces the stored one only if its version is newer; the
    answer is the version stored afterwards. Connections, tokens and provider registrations stay.
    """
    return CollectionStateVersion(version=collection_state_service.write(db, user_id, state))
