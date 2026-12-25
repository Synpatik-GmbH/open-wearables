"""Garmin wellness webhook handler.

Processes a batch of wellness notifications for a single data type.
Supports both PUSH (inline records) and PING (callbackURL) per notification.
"""

import logging
from functools import cache
from typing import Any
from uuid import UUID

from app.database import DbSession
from app.repositories import UserConnectionRepository
from app.schemas.sync_status import SyncSource, SyncStatus
from app.services.collection_state_service import collection_state_service
from app.services.providers.garmin.backfill_state import get_trace_id
from app.services.providers.garmin.data_247 import Garmin247Data
from app.services.sync_status_service import emit_sync_completed, new_run_id
from app.utils.structured_logging import log_structured
from app.utils.wearable_history_ingress import (
    WearableHistoryMetadataUnavailableError,
    is_history_boundary_failure,
)

logger = logging.getLogger(__name__)


def process_wellness_items(
    db: DbSession,
    connection_repo: UserConnectionRepository,
    garmin_247: Garmin247Data,
    summary_type: str,
    notifications: list[dict[str, Any]],
    errors: list[str],
    synced_user_ids: set[UUID],
    request_trace_id: str,
) -> dict[str, Any]:
    """Process wellness notifications for a single data type.

    Detects PING (items have ``callbackURL``) vs PUSH (inline data) per item.
    Groups resolved records by user_id before calling ``process_items_batch``
    to minimise DB round-trips.  All OW profiles sharing a Garmin account
    receive the data; the first connection per garmin_user_id is primary
    (WEBHOOK source), any others are secondaries (LINKED_ACCOUNT source).

    Returns:
        {"processed": int, "saved": int, "succeeded_users": list[str]}
    """
    user_items: dict[UUID, list[dict[str, Any]]] = {}
    # Maps secondary user_id → primary user_id for LINKED_ACCOUNT events.
    secondary_primary: dict[UUID, UUID] = {}

    @cache  # A payload can carry many notifications for the same few users.
    def is_paused(user_id: UUID) -> bool:
        return collection_state_service.is_paused(db, user_id)

    for notification in notifications:
        garmin_user_id: str | None = notification.get("userId")
        if not garmin_user_id:
            log_structured(
                logger,
                "warning",
                "No user ID in notification",
                provider="garmin",
                trace_id=request_trace_id,
                summary_type=summary_type,
            )
            errors.append(f"{summary_type}: missing userId")
            continue

        connections = connection_repo.get_all_by_provider_user_id(db, "garmin", garmin_user_id)
        if not connections:
            log_structured(
                logger,
                "warning",
                "No connection found for Garmin user",
                provider="garmin",
                trace_id=request_trace_id,
                summary_type=summary_type,
                garmin_user_id=garmin_user_id,
            )
            errors.append(f"User {garmin_user_id} not connected")
            continue

        if "callbackURL" in notification and summary_type != "activityFiles":
            # PING not supported; Garmin must be configured for PUSH-only delivery.
            # Exception: activityFiles always carries a callbackURL for FIT download.
            continue

        connections = [c for c in connections if not is_paused(c.user_id)]
        if not connections:
            continue

        primary_user_id = connections[0].user_id
        for i, connection in enumerate(connections):
            user_id = connection.user_id
            user_items.setdefault(user_id, []).append(notification)
            if i > 0:
                secondary_primary.setdefault(user_id, primary_user_id)

    total_processed = sum(len(items) for items in user_items.values())
    total_saved = 0
    succeeded_users: list[str] = []
    blocked_users: list[str] = []

    retry_error: WearableHistoryMetadataUnavailableError | None = None
    db.commit()  # Earlier payload work is not this loop's to roll back.
    for uid, items in user_items.items():
        trace_id = get_trace_id(uid) or request_trace_id
        is_secondary = uid in secondary_primary
        sync_source = SyncSource.LINKED_ACCOUNT if is_secondary else SyncSource.WEBHOOK
        try:
            count = garmin_247.process_items_batch(db, uid, summary_type, items)
            # Commit per member: the deferred wh_ingress check then fails inside this
            # member's try, and a boundary rollback below discards only this batch.
            db.commit()
            total_saved += count
            synced_user_ids.add(uid)
            succeeded_users.append(str(uid))
            log_structured(
                logger,
                "debug" if is_secondary else "info",
                "Saved wellness data",
                provider="garmin",
                trace_id=trace_id,
                summary_type=summary_type,
                saved=count,
                user_id=str(uid),
                is_secondary=is_secondary,
            )
            emit_sync_completed(
                uid,
                "garmin",
                sync_source,
                run_id=new_run_id(prefix=f"garmin_webhook_{summary_type}"),
                status=SyncStatus.SUCCESS,
                message=f"Garmin live data received: {summary_type}",
                items_processed=count,
                primary_user_id=secondary_primary.get(uid),
                metadata={
                    "trace_id": trace_id,
                    "summary_type": summary_type,
                    "items": len(items),
                },
            )
        except WearableHistoryMetadataUnavailableError as exc:
            # Raised by the gate before this member's writes. A blocked profile must not
            # consume the shared account's other profiles, and it is never chained.
            retry_error = retry_error or exc
            blocked_users.append(str(uid))
            continue
        except Exception as e:
            if is_history_boundary_failure(e):
                # The batch met the freeze or a source change at flush/commit. Earlier
                # members are committed; this session still holds the rolled-back
                # batch's after-commit callbacks, so it is not reused: the task retry
                # redelivers the payload, and the gate then sees the current cutoff.
                db.rollback()
                raise WearableHistoryMetadataUnavailableError(
                    "Wearable history boundary moved during the batch; retry"
                ) from e
            log_structured(
                logger,
                "error",
                f"Error processing {summary_type}",
                provider="garmin",
                trace_id=trace_id,
                user_id=str(uid),
                error=str(e),
            )
            errors.append(f"{summary_type} error: {e}")

    # The caller marks the members that succeeded before it raises the retry.
    return {
        "processed": total_processed,
        "saved": total_saved,
        "succeeded_users": succeeded_users,
        "blocked_users": blocked_users,
        "retry_error": retry_error,
    }
