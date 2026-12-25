import contextlib
import json
import math
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from logging import getLogger
from types import SimpleNamespace
from uuid import UUID, uuid4

from app.config import settings
from app.constants.devices_map.device_types import is_apple_own_source
from app.constants.series_types.sdk import (
    SleepPhase,
    get_apple_sleep_phase,
)
from app.constants.sleep import SleepStageType
from app.database import DbSession
from app.integrations.redis_client import get_redis_client
from app.repositories.wearable_history_ingress_repository import WearableHistoryIngressRepository
from app.schemas.enums import ProviderName
from app.schemas.model_crud.activities import (
    EventRecordCreate,
    EventRecordDetailCreate,
    SleepStage,
)
from app.schemas.providers.mobile_sdk import (
    SLEEP_START_STATES,
    SleepState,
    SleepStateStage,
    SourceInfo,
)
from app.schemas.providers.mobile_sdk import (
    SyncRequest as SDKSyncRequest,
)
from app.services.event_record_service import event_record_service
from app.services.sdk.device_resolution import extract_device_info
from app.services.sdk.sleep_stages import _calculate_final_metrics, normalized_sleep_window, ordered_sleep_stages
from app.utils.dates import as_utc
from app.utils.exceptions import SleepLockBusyError
from app.utils.sleep_interval import interval_gap
from app.utils.structured_logging import log_structured
from app.utils.wearable_history_ingress import PreStartDataRejectedError

logger = getLogger(__name__)


def key(user_id: str) -> str:
    """Generate a key for the sleep state."""
    return f"sleep:active:{user_id}"


def active_users_key() -> str:
    """Generate a key for the active users."""
    return "sleep:active_users"


def load_sleep_state(user_id: str) -> SleepState | None:
    """Load the sleep state from Redis."""
    sleep_state_key = key(user_id)
    state = get_redis_client().get(sleep_state_key)
    if not state:
        return None
    try:
        if isinstance(state, bytes):
            state = state.decode("utf-8")
        return SleepState.model_validate_json(state)
    except Exception as e:
        logger.error(f"Failed to parse sleep state for user {user_id}: {e}")
        try:
            raw = json.loads(state)
            return SleepState.model_validate(raw)
        except Exception as fallback_e:
            logger.error(f"Legacy state migration failed for user {user_id}: {fallback_e}; session will be dropped")
            return None


def save_sleep_state(user_id: str, state: SleepState) -> None:
    get_redis_client().set(key(user_id), state.model_dump_json())
    get_redis_client().expire(key(user_id), settings.redis_sleep_ttl_seconds)
    get_redis_client().sadd(active_users_key(), user_id)


def delete_sleep_state(user_id: str) -> None:
    get_redis_client().delete(key(user_id))
    get_redis_client().srem(active_users_key(), user_id)


def is_ready_to_finish(state: SleepState, now: datetime) -> bool:
    """True after the end gap, or for a session with Apple Watch sleep once it can close early."""
    if now - as_utc(state.end_time) >= timedelta(minutes=settings.sleep_end_gap_minutes):
        return True
    ready_at = _apple_watch_ready_at(state)
    return ready_at is not None and now >= ready_at


def _apple_watch_ready_at(state: SleepState) -> datetime | None:
    """When a session with Apple Watch sleep can close, or None for any other session.

    FORK: ``sleep_watch_end_quiet_minutes`` after its last sample, so time already passed when the
    phone uploads is not waited again, and not before its last upload has settled, so batches of
    one sync that follow each other closely join one night. A piece that arrives later opens its
    own session and merges into the stored night when that closes (``finish_sleep``); the awake
    samples it starts with are dropped, and without Apple Watch sleep it waits the end gap.
    """
    if not state.has_apple_watch_sleep or state.last_received_at is None:
        return None
    received_at = as_utc(state.last_received_at)
    # A sample can end after the last upload (a clock ahead of ours): it counts from that upload.
    ended_at = min(as_utc(state.end_time), received_at)
    return max(
        ended_at + timedelta(minutes=settings.sleep_watch_end_quiet_minutes),
        received_at + timedelta(seconds=settings.sleep_upload_settle_seconds),
    )


def _is_apple_watch_sample(source: SourceInfo | None) -> bool:
    """A sample Apple's own HealthKit source recorded on a Watch (upstream #1892's test)."""
    if source is None or source.device_type is None:
        return False
    return str(source.device_type).lower() == "watch" and is_apple_own_source(source.app_id or source.bundle_identifier)


def _create_new_sleep_state(
    start_time: datetime,
    end_time: datetime,
    id: str | None = None,
    provider: str | None = None,
    source_name: str | None = None,
    device_model: str | None = None,
    zone_offset: str | None = None,
) -> SleepState:
    return SleepState(
        uuid=id or str(uuid4()),
        source_name=source_name or "unknown",
        device_model=device_model,
        provider=provider,
        zone_offset=zone_offset,
        start_time=start_time,
        end_time=end_time,
        last_start_timestamp=start_time,
        last_end_timestamp=end_time,
        in_bed_seconds=0,
        awake_seconds=0,
        sleeping_seconds=0,
        light_seconds=0,
        deep_seconds=0,
        rem_seconds=0,
        stages=[],
    )


def _apply_transition(
    db_session: DbSession,
    user_id: str,
    state: SleepState,
    sleep_phase: SleepPhase,
    start_time: datetime,
    end_time: datetime,
    provider: str,
    uuid: str | None = None,
    source_name: str | None = None,
    device_model: str | None = None,
    zone_offset: str | None = None,
    is_apple_watch: bool = False,
) -> SleepState:
    """Apply a transition to the sleep state."""

    # Compute the gap using session boundaries (start_time / end_time) rather than
    # the timestamps of the last-processed sample.  This correctly handles payloads
    # that arrive out of chronological order: a sample that chains directly onto an
    # earlier part of the night will have a near-zero distance to the session window
    # even if it was enqueued after a later-night payload was already processed.
    delta_seconds = interval_gap(start_time, end_time, state.start_time, state.end_time)

    if delta_seconds > settings.sleep_end_gap_minutes * 60:
        finish_sleep(db_session, user_id, state)
        state = _create_new_sleep_state(start_time, end_time, uuid, provider, source_name, device_model, zone_offset)

    if zone_offset and not state.zone_offset:
        state.zone_offset = zone_offset
    if is_apple_watch:
        state.has_apple_watch_sleep = True

    duration_seconds = (end_time - start_time).total_seconds()

    stage_label: SleepStageType

    match sleep_phase:
        case SleepPhase.IN_BED:
            state.in_bed_seconds += duration_seconds
            stage_label = SleepStageType.IN_BED
        case SleepPhase.AWAKE:
            state.awake_seconds += duration_seconds
            stage_label = SleepStageType.AWAKE
        case SleepPhase.ASLEEP_LIGHT:
            state.light_seconds += duration_seconds
            stage_label = SleepStageType.LIGHT
        case SleepPhase.ASLEEP_DEEP:
            state.deep_seconds += duration_seconds
            stage_label = SleepStageType.DEEP
        case SleepPhase.SLEEPING:
            state.sleeping_seconds += duration_seconds
            stage_label = SleepStageType.SLEEPING
        case SleepPhase.ASLEEP_REM:
            state.rem_seconds += duration_seconds
            stage_label = SleepStageType.REM
        case _:
            stage_label = SleepStageType.UNKNOWN

    if end_time > state.end_time:
        state.end_time = end_time
    elif start_time < state.start_time:
        state.start_time = start_time

    state.last_start_timestamp = start_time
    state.last_end_timestamp = end_time

    state.stages.append(
        SleepStateStage(
            stage=stage_label,
            start_time=start_time,
            end_time=end_time,
        )
    )

    return state


def handle_sleep_data(
    db_session: DbSession,
    request: SDKSyncRequest,
    user_id: str,
    *,
    raise_when_busy: bool = False,
) -> None:
    """
    Process SDK sleep data and track sleep sessions using Redis state.

    Sleep sessions are tracked in Redis and finalized to the database when ``is_ready_to_finish``
    holds: a gap of more than 2 hours (configurable) since the session's last sample, or, for a
    session holding Apple Watch sleep, 15 minutes (configurable) since its last sample once its
    uploads have settled.

    A per-user Redis lock serializes concurrent calls so that parallel Celery tasks
    (e.g. from a bulk historical upload) accumulate stages into the same session instead
    of overwriting each other's state.

    Stale detection uses ``end_time`` (the last sleep-sample timestamp), and for a session with
    Apple Watch sleep also ``last_received_at`` (the last upload that added samples).  When a bulk
    historical upload finalizes a session whose ``end_time`` is in the past, the new
    session is merged with any adjacent record already in the database, so consecutive
    payloads within the same night are combined into a single session rather than being
    stored as separate fragments.

    Args:
        db_session: Database session for persisting finalized sleep records
        request: Parsed SDKSyncRequest containing sleep records
        user_id: User identifier for associating sleep data

    Flow:
        - Acquire a per-user Redis lock to prevent concurrent state corruption
        - Deduplicate incoming data based on start/end/stage/source
        - If no active session exists: Create new session in Redis (only for valid start states)
        - If active session exists: Check gap between new sample and the session window
          * Gap > 2 hours: Finalize existing session, start new one
          * Otherwise: Accumulate sleep stage durations in existing session
        - Persist state once after the whole batch; dispatch the stale-sleep task, and again for
          the moment an Apple Watch night this upload added to can close
    """
    redis_client = get_redis_client()
    lock = redis_client.lock(f"sleep:lock:{user_id}", timeout=30, blocking_timeout=15)

    try:
        acquired = lock.acquire()
        if not acquired:
            # FORK (2.96.6.1, spec 3.3, Apple Health cause 3): the SDK import passes
            # raise_when_busy, so a busy lock makes its batch retryable (process_sdk_upload) rather
            # than dropping the batch's sleep. Opt-in per call: the XML and AWS imports call this
            # per chunk with no retry, and raising there would abort the rest of the file.
            if raise_when_busy:
                logger.warning("Could not acquire sleep processing lock for user %s; batch will be retried", user_id)
                raise SleepLockBusyError()
            logger.warning("Could not acquire sleep processing lock for user %s; skipping batch", user_id)
            return

        current_state = load_sleep_state(user_id)
        provider = request.provider
        received = False
        check_in_seconds: int | None = None

        for sjson in ordered_sleep_stages(request.data.sleep):
            # Extract device info
            device_model, software_version, original_source_name = extract_device_info(sjson.source)

            sleep_phase = get_apple_sleep_phase(sjson.stage)

            if sleep_phase is None:
                continue

            if not current_state:
                if sleep_phase not in SLEEP_START_STATES:
                    continue

                current_state = _create_new_sleep_state(
                    sjson.startDate,
                    sjson.endDate,
                    sjson.id,
                    provider,
                    original_source_name,
                    device_model,
                    sjson.zoneOffset,
                )

            current_state = _apply_transition(
                db_session,
                user_id,
                current_state,
                sleep_phase,
                sjson.startDate,
                sjson.endDate,
                provider,
                sjson.id,
                original_source_name,
                device_model,
                sjson.zoneOffset,
                is_apple_watch=_is_apple_watch_sample(sjson.source),
            )
            received = True

        now = datetime.now(timezone.utc)
        if current_state and received:
            current_state.last_received_at = now

        # Persist the accumulated state to Redis only once after processing the entire batch
        if current_state:
            gate = WearableHistoryIngressRepository(db_session)
            normalized_start, normalized_end = normalized_sleep_window(
                current_state.stages, current_state.start_time, current_state.end_time
            )
            if not gate.event_admitted(
                SimpleNamespace(
                    category="sleep",
                    user_id=UUID(user_id),
                    provider=current_state.provider,
                    start_datetime=normalized_start,
                    end_datetime=normalized_end,
                    zone_offset=current_state.zone_offset,
                )
            ):
                raise PreStartDataRejectedError("Frozen source rejects pre-start sleep state")
            save_sleep_state(user_id, current_state)

        # Finalise synchronously if the session is already stale.  Historical
        # uploads have end_time far in the past so this fires immediately, but
        # finish_sleep now merges the result with any adjacent record already in
        # the DB — so each payload extends the growing record rather than
        # creating a separate session.
        if current_state and is_ready_to_finish(current_state, now):
            finish_sleep(db_session, user_id, current_state)
        elif current_state and received and (ready_at := _apple_watch_ready_at(current_state)):
            # One second past the moment, so the check never runs just before it.
            check_in_seconds = math.ceil((ready_at - now).total_seconds()) + 1

    finally:
        with contextlib.suppress(Exception):
            lock.release()

    # import not at module level in order to avoid circular import
    from app.integrations.celery.tasks.finalize_stale_sleep_task import finalize_stale_sleeps  # noqa: PLC0415

    # Dispatch the stale-sleep task so sessions that have gone quiet (including
    # other users' sessions) are finalised promptly without waiting for the next beat.
    finalize_stale_sleeps.delay()
    # FORK: and once more when this night can close, rather than at the next periodic run.
    if check_in_seconds is not None:
        finalize_stale_sleeps.apply_async(countdown=check_in_seconds)


def _keep_uncovered_generic_sleep(
    stored: list[SleepStateStage], new: list[SleepStateStage], metrics: dict, cleaned: list[SleepStage]
) -> tuple[dict, list[SleepStage]]:
    """FORK (reviews of #56): add back the generic ``sleeping`` time that no kept stage covers.

    ``_calculate_final_metrics`` drops every generic ``sleeping`` stage once any light/deep/REM
    stage is present: right for one writer's wrapper around its own detailed stages, wrong for two
    writers' records that a cross-writer merge now joins where they used to stay separate (generic
    00:00-07:00 plus another writer's light 07:00-07:45 would store 45 min). Where a kept stage
    overlaps a generic span, that stage counts; the rest of the span is added back, once.

    The new piece's generic stages are offered only when the piece has no detailed stage of its
    own: a generic stage beside the same piece's detailed stages is that writer's wrapper, which
    keeps the existing rule. Stored stages were cleaned when stored, so they carry no wrapper.
    """
    detailed = (SleepStageType.LIGHT, SleepStageType.DEEP, SleepStageType.REM)
    if not any(s.stage in detailed for s in stored + new):
        return metrics, cleaned
    sources = stored if any(s.stage in detailed for s in new) else stored + new
    spans: list[tuple[datetime, datetime]] = []
    for start, end in sorted((s.start_time, s.end_time) for s in sources if s.stage == SleepStageType.SLEEPING):
        if spans and start < spans[-1][1]:
            spans[-1] = (spans[-1][0], max(spans[-1][1], end))
        elif start < end:
            spans.append((start, end))
    covered = sorted((c.start_time, c.end_time) for c in cleaned)
    pieces: list[tuple[datetime, datetime]] = []
    for start, end in spans:
        cursor = start
        for c_start, c_end in covered:
            if c_end <= cursor or c_start >= end:
                continue
            if c_start > cursor:
                pieces.append((cursor, c_start))
            cursor = max(cursor, c_end)
            if cursor >= end:
                break
        if cursor < end:
            pieces.append((cursor, end))
    if not pieces:
        return metrics, cleaned
    kept = dict(metrics)
    kept["sleeping_seconds"] += sum((end - start).total_seconds() for start, end in pieces)
    restored = [SleepStage(stage=SleepStageType.SLEEPING, start_time=start, end_time=end) for start, end in pieces]
    return kept, sorted(cleaned + restored, key=lambda s: s.start_time)


def finish_sleep(db_session: DbSession, user_id: str, state: SleepState) -> None:
    """Finish a sleep session and save the record to the database.

    Before creating a new record the function checks whether an existing adjacent
    sleep session is already in the database (gap ≤ ``sleep_end_gap_minutes``).
    When found, the two sessions are merged: the existing record is deleted and a
    new record is created from the combined stages.  This handles the Apple SDK
    pattern of sending one night's sleep as many consecutive small payloads — each
    payload is finalized immediately (historical data is available right away) and
    each merge step extends the accumulated DB record until the whole night is
    represented as a single session.
    """

    # Recalculate metrics from stages to handle overlaps/duplicates
    # state.stages is a list[SleepStateStage]
    metrics, cleaned_stages = _calculate_final_metrics(state.stages)

    if cleaned_stages:
        start_time = cleaned_stages[0].start_time
        end_time = cleaned_stages[-1].end_time
    else:
        end_time = state.end_time
        start_time = state.start_time

    # FORK: asked for the new piece alone. Merged into a stored night it may begin earlier, and
    # that night must not be lost.
    if not WearableHistoryIngressRepository(db_session).event_within_limits(
        SimpleNamespace(user_id=UUID(user_id), start_datetime=start_time)
    ):
        delete_sleep_state(user_id)
        return

    # --- Merge with an adjacent existing session if one exists ---
    source_for_lookup = state.source_name if state.source_name != "unknown" else None
    # FORK (with the port of upstream #1892): an Apple Health night can close before all of
    # it has arrived, so a piece that arrives later — another app's copy, or a Watch piece in a
    # night the iPhone opened — merges into it whichever writer recorded it, as it would have
    # joined the one open session. Every other provider keeps the per-writer merge.
    cross_writer = state.provider == ProviderName.APPLE
    adjacent = event_record_service.find_adjacent_sleep_record(
        db_session,
        UUID(user_id),
        start_time,
        end_time,
        settings.sleep_end_gap_minutes,
        source=None if cross_writer else source_for_lookup,
        provider=state.provider,
    )
    record_source_name = state.source_name or "unknown"
    record_data_source_id: UUID | None = None

    if adjacent is not None:
        # Deserialise the stored stages back to SleepStateStage so we can feed
        # them into _calculate_final_metrics together with the new stages.
        existing_state_stages: list[SleepStateStage] = []
        if adjacent.sleep_detail and adjacent.sleep_detail.sleep_stages:
            for s in adjacent.sleep_detail.sleep_stages:
                with contextlib.suppress(Exception):
                    existing_state_stages.append(SleepStateStage.model_validate(s))

        # Recalculate from the union of both stage lists.
        merged_stages = existing_state_stages + state.stages
        metrics, cleaned_stages = _calculate_final_metrics(merged_stages)
        # FORK: an Apple Health merge keeps generic sleep that no detailed stage covers when it
        # joins two writers, or when the stored record already holds both kinds — a state only
        # such a merge leaves, so a later piece from the writer the record is named for keeps it.
        stored_has_both = any(s.stage == SleepStageType.SLEEPING for s in existing_state_stages) and any(
            s.stage in (SleepStageType.LIGHT, SleepStageType.DEEP, SleepStageType.REM) for s in existing_state_stages
        )
        if cross_writer and (adjacent.source_name != record_source_name or stored_has_both):
            metrics, cleaned_stages = _keep_uncovered_generic_sleep(
                existing_state_stages, state.stages, metrics, cleaned_stages
            )

        # Expand the session window to cover both records.
        start_time = min(adjacent.start_datetime, start_time)
        end_time = max(adjacent.end_datetime, end_time)
        if cleaned_stages:
            start_time = min(start_time, cleaned_stages[0].start_time)
            end_time = max(end_time, cleaned_stages[-1].end_time)

        # FORK: an Apple Health merged night stays on the stored night's data source (its writer
        # and device) and keeps its name, as the open session kept the writer that opened it.
        # Other providers land on the late piece's, as before.
        if cross_writer:
            record_source_name = adjacent.source_name
            record_data_source_id = adjacent.data_source_id

        # Remove the old record before creating the merged one (cascade deletes detail).
        event_record_service.delete(db_session, adjacent.id)

    # ---

    total_duration = (end_time - start_time).total_seconds()
    total_sleep_seconds = (
        metrics["sleeping_seconds"] + metrics["light_seconds"] + metrics["deep_seconds"] + metrics["rem_seconds"]
    )
    time_in_bed_seconds = max(metrics["in_bed_seconds"], total_sleep_seconds + metrics["awake_seconds"])
    sleep_efficiency = (
        Decimal(str(total_sleep_seconds / time_in_bed_seconds * 100)) if time_in_bed_seconds > 0 else None
    )

    sleep_record = EventRecordCreate(
        id=uuid4(),
        external_id=state.uuid,
        user_id=UUID(user_id),
        start_datetime=start_time,
        end_datetime=end_time,
        zone_offset=state.zone_offset,
        duration_seconds=int(total_duration),
        category="sleep",
        type="sleep_session",
        source_name=record_source_name,
        data_source_id=record_data_source_id,
        source=source_for_lookup,
        provider=state.provider,
        device_model=state.device_model,
    )

    detail = EventRecordDetailCreate(
        record_id=sleep_record.id,
        sleep_total_duration_minutes=int(total_sleep_seconds // 60),
        sleep_time_in_bed_minutes=int(time_in_bed_seconds // 60),
        sleep_deep_minutes=int(metrics["deep_seconds"] // 60),
        sleep_rem_minutes=int(metrics["rem_seconds"] // 60),
        sleep_light_minutes=int(metrics["light_seconds"] // 60),
        sleep_awake_minutes=int(metrics["awake_seconds"] // 60),
        sleep_efficiency_score=sleep_efficiency,
        is_nap=False,
        sleep_stages=cleaned_stages or None,
    )

    try:
        created_or_existing_record = event_record_service.create(db_session, sleep_record)
        # Always use the returned record's ID (whether newly created or existing)
        detail_for_record = detail.model_copy(update={"record_id": created_or_existing_record.id})
        event_record_service.create_detail(db_session, detail_for_record, detail_type="sleep")
        # Delete from Redis only after a successful DB write so a transient error
        # keeps the session available for the next periodic finalization attempt.
        delete_sleep_state(user_id)
    except Exception as e:
        log_structured(
            logger,
            "error",
            f"Error saving sleep record {sleep_record.id} for user {user_id}: {e}",
            provider=state.provider or "unknown",
            action="sleep_record_save_error",
            user_id=user_id,
            event_record_id=sleep_record.id,
            error=str(e),
        )
