from contextlib import suppress
from datetime import datetime, timedelta, timezone
from logging import getLogger
from typing import Any, cast
from uuid import UUID, uuid4

from celery import shared_task

from app.config import settings
from app.database import SessionLocal
from app.repositories.provider_settings_repository import ProviderSettingsRepository
from app.repositories.user_connection_repository import UserConnectionRepository
from app.schemas.auth import LiveSyncMode
from app.schemas.responses.upload import ProviderSyncResult, SyncVendorDataResult
from app.schemas.sync_status import (
    DataTypeFailure,
    DataTypeKind,
    DataTypeOutcome,
    SyncScope,
    SyncSource,
    SyncStage,
    SyncStatus,
)
from app.services.collection_state_service import COLLECTION_PAUSED, collection_state_service
from app.services.providers.factory import ProviderFactory
from app.services.providers.failed_fetches import failed_fetches
from app.services.sync_coordination import (
    bind_primary_lease,
    clear_primary_lease,
    release_primary,
    release_stale_primary,
    try_become_primary,
)
from app.services.sync_error_code import ALL_SUBTASKS_FAILED, PULL_CLAIM_FAILED, UNCLASSIFIED, error_code
from app.services.sync_status_service import (
    emit_sync_completed,
    emit_sync_failed,
    emit_sync_progress,
    emit_sync_started,
    new_run_id,
    run_status_from,
    try_record_data_types,
)
from app.utils.collection_limits import CollectionLimits
from app.utils.config_utils import format_duration
from app.utils.context import trace_id_var
from app.utils.dates import as_utc
from app.utils.sentry_helpers import log_and_capture_error
from app.utils.structured_logging import log_structured
from app.utils.sync_params import build_sync_params

logger = getLogger(__name__)

# Keys of load_and_save_all results that are not record counts, so they are not data
# types either. Whoop reports a partial sleep fetch this way.
_NON_COUNT_RESULT_KEYS = frozenset({"sleep_partial"})


def _reports_a_gap(results: dict[str, Any]) -> bool:
    """FORK: whether ``load_and_save_all`` says itself that something is missing from what it saved."""
    return any(
        bool(value) and (key.endswith("_partial") or key in ("failed_days", "errors")) for key, value in results.items()
    )


# FORK (2.96.6.1, spec R1): what a pull skipped by the provider's call budget reports.
PULL_INTERVAL_SKIP = "pull_interval"


def _emit_sync_status(fn: Any, /, *args: Any, **kwargs: Any) -> None:
    """Best-effort sync status emission — never aborts the sync flow."""
    try:
        fn(*args, **kwargs)
    except Exception as exc:
        log_and_capture_error(
            exc,
            logger,
            "Failed to emit sync status event",
            extra={"detail": str(exc)},
        )


# FORK (2.96.6.1, spec Q5, AC4): how far back a held cursor may fall.
CURSOR_HOLD_MAX = timedelta(days=90)


def cursor_after_failed_pull(last: datetime | None, run_start: datetime, now: datetime) -> datetime | None:
    """Where the cursor goes after a live pull in which a data type failed. None leaves it as it is.

    FORK (2.96.6.1, spec cause 3, AC4). The cursor is held so the failed span is asked for again,
    but not without end: "no later date is marked synced past it until it succeeds or turns 90 days
    old". So:

    - no cursor yet: it is set to the start of this pull, which the next pull then asks from (left
      unset, the next pull would start at its own "now" and never ask for the failed span);
    - a cursor more than 90 days back: it moves up to 90 days back, so a type that fails on every
      pull cannot widen every later pull past the 90-day window (spec section 6);
    - otherwise: unchanged.
    """
    floor = now - CURSOR_HOLD_MAX
    if last is None:
        return max(run_start, floor)
    if last.tzinfo is None:
        last = last.replace(tzinfo=timezone.utc)
    return floor if last < floor else None


def _parse_start(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _include_in_periodic_pull(caps: Any, live_sync_mode: LiveSyncMode | None, is_historical: bool) -> bool:
    """True if the provider should be included in this REST pull run.

    Historical backfill always uses REST for all rest_pull providers.
    For live sync, only providers explicitly in pull mode are polled periodically.
    """
    if not caps.rest_pull:
        return False
    if is_historical:
        return True
    return live_sync_mode == LiveSyncMode.PULL


# FORK (data protection, Notion 2.47.17.2): ignore_result, because a task that raises
# would have its exception, text and traceback, kept in the result backend for three
# days. Nothing reads this task's result.
@shared_task(ignore_result=True)
def sync_vendor_data(
    user_id: str,
    start_date: str | None = None,
    end_date: str | None = None,
    providers: list[str] | None = None,
    is_historical: bool = False,
    _skip_linked_fan_out: bool = False,
    _linked_primary_user_id: str | None = None,
    ignore_pull_interval: bool = False,
) -> dict[str, Any]:
    """
    Synchronize workout/exercise/activity data from all providers the user is connected to.

    Args:
        user_id: UUID of the user to sync data for
        start_date: ISO 8601 date string for start of sync period.
            When None, defaults to connection.last_synced_at (or now for first-ever sync)
            so that live syncs never re-pull history.
        end_date: ISO 8601 date string for end of sync period (None = current time)
        providers: Optional list of provider names to sync (None = all active providers)
        is_historical: When True, skips updating last_synced_at so the live-sync
            cursor is not clobbered by a user-initiated historical pull.
        _skip_linked_fan_out: Internal flag set to True when this task was triggered
            by another profile's fan-out.  Prevents infinite fan-out loops.
        ignore_pull_interval: FORK (2.96.6.1, spec R1). Run even if the provider's call budget
            would skip a pull this soon after the last one (see claim_pull). The pull at
            connect sets it.

    Returns:
        dict with sync results per provider
    """
    factory = ProviderFactory()
    user_connection_repo = UserConnectionRepository()
    provider_settings_repo = ProviderSettingsRepository()
    trace_id = str(uuid4())[:8]
    trace_id_var.set(trace_id)

    try:
        user_uuid = UUID(user_id)
    except ValueError as e:
        log_structured(
            logger,
            "error",
            f"Invalid user_id format: {user_id}",
            task="sync_vendor_data",
            user_id=user_id,
        )
        log_and_capture_error(
            e,
            logger,
            f"Invalid user_id format: {user_id}",
            extra={"user_id": user_id, "task": "sync_vendor_data", "trace_id": trace_id},
        )
        return SyncVendorDataResult(
            user_id=user_id,
            start_date=start_date,
            end_date=end_date,
            # FORK (2.47.17.2): the result is stored and logged, so a code, as below.
            errors={"user_id": error_code(e) or UNCLASSIFIED},
        ).model_dump()

    result = SyncVendorDataResult(
        user_id=user_uuid,
        start_date=start_date,
        end_date=end_date,
    )

    with SessionLocal() as db:
        try:
            connections = user_connection_repo.get_all_active_by_user(db, user_uuid)

            if providers:
                connections = [c for c in connections if c.provider in providers]

            # Load provider settings once (live_sync_mode per provider).
            provider_settings = provider_settings_repo.get_all(db)

            # Only sync providers in pull mode. Push-only providers (Garmin, Apple SDK)
            # deliver data via webhooks/SDK and must not be polled here.
            # Historical backfill always uses REST regardless of live_sync_mode.
            connections = [
                c
                for c in connections
                if _include_in_periodic_pull(
                    factory.get_provider(c.provider).capabilities,
                    provider_settings[c.provider].live_sync_mode
                    if c.provider in provider_settings
                    else LiveSyncMode.PULL,
                    is_historical,
                )
            ]

            if not connections:
                log_structured(
                    logger,
                    "info",
                    f"No active connections found for user {user_id}",
                    task="sync_vendor_data",
                    user_id=user_id,
                )
                result.message = "No active provider connections found"
                return result.model_dump()

            log_structured(
                logger,
                "info",
                f"Found {len(connections)} active connections for user {user_id}",
                task="sync_vendor_data",
                user_id=user_id,
            )

            for connection in connections:
                provider_name = connection.provider

                # FORK: before the shared-account lock and the call budget, neither of which a
                # refused pull may spend. Asked for each connection, so a pause that starts while
                # an earlier provider is being pulled is honoured for the next one.
                collection = collection_state_service.snapshot(db, user_uuid)
                if collection is not None and collection.paused:
                    log_structured(
                        logger,
                        "info",
                        "Skipping the pull: collection is paused for this user",
                        provider=provider_name,
                        task="sync_vendor_data",
                        user_id=user_id,
                    )
                    # Nobody asks for history a second time, so what this pull would have asked for
                    # is remembered for the first pull after the pause.
                    if is_historical and start_date:
                        collection_state_service.mark_refused_history(
                            db, connection.id, _parse_start(start_date), collection.version
                        )
                    result.providers_synced[provider_name] = ProviderSyncResult(
                        success=True, params={"skipped": COLLECTION_PAUSED}
                    )
                    continue

                log_structured(
                    logger,
                    "info",
                    f"Syncing data from {provider_name} for user {user_id}",
                    provider=provider_name,
                    task="sync_vendor_data",
                    user_id=user_id,
                )

                run_id = new_run_id(prefix="pull")
                primary_uuid: UUID | None = None
                if _linked_primary_user_id:
                    with suppress(ValueError):
                        primary_uuid = UUID(_linked_primary_user_id)
                sync_source = (
                    SyncSource.LINKED_ACCOUNT
                    if _linked_primary_user_id
                    else (SyncSource.BACKFILL if is_historical else SyncSource.PULL)
                )
                sync_scope = SyncScope.HISTORICAL if is_historical else SyncScope.LIVE

                # If this provider account is shared across OW profiles, only one
                # should make the API call at a time.  The first to acquire the lock
                # is primary; concurrent duplicates skip and wait for the fan-out.
                # Fan-out tasks (_skip_linked_fan_out=True) bypass this check entirely.
                shared_token: str = ""
                if connection.provider_user_id and not _skip_linked_fan_out:
                    is_pull_primary, shared_token, existing_primary = try_become_primary(
                        provider_name, connection.provider_user_id, user_uuid, scope="pull"
                    )
                    if not is_pull_primary and existing_primary:
                        # If the lock holder no longer has an active connection (e.g. user
                        # deleted), the lock is stale and will never be released naturally.
                        # Steal it so this profile can become primary.
                        active = user_connection_repo.get_active_connection(db, existing_primary, provider_name)
                        if not active:
                            log_structured(
                                logger,
                                "info",
                                f"Stealing stale {provider_name} primary lock — holder has no active connection",
                                provider=provider_name,
                                task="sync_vendor_data",
                                user_id=user_id,
                                stale_primary_user_id=str(existing_primary),
                            )
                            release_stale_primary(provider_name, connection.provider_user_id, scope="pull")
                            is_pull_primary, shared_token, existing_primary = try_become_primary(
                                provider_name, connection.provider_user_id, user_uuid, scope="pull"
                            )

                    if not is_pull_primary:
                        log_structured(
                            logger,
                            "info",
                            f"Skipping {provider_name} pull — this provider account is already syncing",
                            provider=provider_name,
                            task="sync_vendor_data",
                            user_id=user_id,
                            primary_user_id=str(existing_primary) if existing_primary else None,
                        )
                        # last_synced_at stays put: nothing was fetched, and the primary's
                        # fan-out resolves its window from this cursor.
                        _emit_sync_status(
                            emit_sync_completed,
                            user_uuid,
                            provider_name,
                            sync_source,
                            scope=sync_scope,
                            run_id=run_id,
                            status=SyncStatus.SKIPPED,
                            message=f"Skipped {provider_name} pull — another profile is syncing this account",
                            items_processed=0,
                            primary_user_id=existing_primary,
                            metadata={"is_historical": is_historical, "linked_account": True, "skipped": True},
                        )
                        result.providers_synced[provider_name] = ProviderSyncResult(
                            success=True, params={"linked_account": True, "skipped": True}
                        )
                        continue

                # FORK (2.96.6.1, spec R1, AC17): a provider with a call budget skips a pull that
                # starts too soon after its last one. Nothing is fetched, no run is opened (a run
                # every 15 minutes would be noise, and would reach the outgoing webhook), and the
                # cursor stays put. What was due stays due for the next pull. It comes after the
                # shared-account check (Codex 4271871209): a profile that loses that check pulls
                # nothing, so it must not spend the claim its fan-out from the primary needs.
                # A claim that cannot be made skips the pull too (Codex 4271871240, Andrei's
                # ruling): with the interval unrecorded nothing would hold the budget, and the
                # next pull tries again. That is recorded in the sync status with a code, not
                # only logged.
                try:
                    claimed = factory.get_provider(provider_name).claim_pull(
                        db, connection, ignore_interval=ignore_pull_interval
                    )
                except Exception as e:
                    log_structured(
                        logger,
                        "warning",
                        f"Could not claim the {provider_name} pull; skipping it",
                        provider=provider_name,
                        task="sync_vendor_data",
                        user_id=user_id,
                        error_code=error_code(e),
                    )
                    _emit_sync_status(
                        emit_sync_failed,
                        user_uuid,
                        provider_name,
                        sync_source,
                        scope=sync_scope,
                        run_id=run_id,
                        error=PULL_CLAIM_FAILED,
                        message=f"Skipped {provider_name} pull: its call budget could not be recorded",
                        primary_user_id=primary_uuid,
                        metadata={"is_historical": is_historical, "cause": error_code(e)},
                    )
                    if shared_token and connection.provider_user_id:
                        release_primary(
                            provider_name, connection.provider_user_id, user_uuid, shared_token, scope="pull"
                        )
                    result.errors[provider_name] = error_code(e) or UNCLASSIFIED
                    continue
                if not claimed:
                    log_structured(
                        logger,
                        "info",
                        f"Skipping {provider_name} pull — the last one started less than its interval ago",
                        provider=provider_name,
                        task="sync_vendor_data",
                        user_id=user_id,
                    )
                    if shared_token and connection.provider_user_id:
                        release_primary(
                            provider_name, connection.provider_user_id, user_uuid, shared_token, scope="pull"
                        )
                    result.providers_synced[provider_name] = ProviderSyncResult(
                        success=True, params={"skipped": PULL_INTERVAL_SKIP}
                    )
                    continue

                _emit_sync_status(
                    emit_sync_started,
                    user_uuid,
                    provider_name,
                    sync_source,
                    scope=sync_scope,
                    run_id=run_id,
                    message=(
                        f"Historical sync from {provider_name} started"
                        if is_historical
                        else f"Live sync from {provider_name} started"
                    ),
                    primary_user_id=primary_uuid,
                    metadata={
                        "trace_id": trace_id,
                        "is_historical": is_historical,
                        "start_date": start_date,
                        "end_date": end_date,
                    },
                )

                try:
                    # Inside the try: the finally below is what stops the renewal thread.
                    bind_primary_lease(provider_name, connection.provider_user_id, user_uuid, shared_token)

                    strategy = factory.get_provider(provider_name)
                    provider_result = ProviderSyncResult(success=True, params={})

                    # New-vs-updated split for the sync-log (timeseries upserts report it
                    # via WriteCounts). items_processed is derived from these so the headline
                    # count always equals "X new, Y updated".
                    pull_inserted = 0
                    pull_updated = 0
                    data_type_outcomes: list[DataTypeOutcome] = []
                    applied_lookback: timedelta | None = None  # set when the lookback actually widened the window

                    # FORK: read before anything is fetched. Only this version of the mark is
                    # deleted below, so one that a new pause sets during the pull stays.
                    catch_up = (
                        collection_state_service.catch_up_mark(db, connection.id)
                        if start_date is None and not is_historical
                        else None
                    )

                    # Resolve effective start: explicit arg > last_synced_at > now
                    # This ensures live syncs never re-pull history.
                    effective_start = start_date
                    if effective_start is None:
                        last = connection.last_synced_at
                        if last is not None:
                            if last.tzinfo is None:
                                last = last.replace(tzinfo=timezone.utc)
                            # Optional trailing lookback so late provider revisions get
                            # re-fetched (live pull only; capped by max_historical_days).
                            lookback = settings.pull_sync_lookback
                            if lookback is not None and not is_historical:
                                last -= lookback
                                max_days = strategy.capabilities.max_historical_days
                                if max_days is not None:
                                    last = max(last, datetime.now(timezone.utc) - timedelta(days=max_days))
                                applied_lookback = lookback
                            effective_start = last.isoformat()
                        else:
                            # First ever sync — start from now, historical must be explicit
                            effective_start = datetime.now(timezone.utc).isoformat()

                    # effective_start is always set above; parse into datetime objects
                    start_dt = _parse_start(effective_start)
                    end_dt = datetime.now(timezone.utc)
                    if end_date:
                        with suppress(ValueError):
                            end_dt = datetime.fromisoformat(end_date.replace("Z", "+00:00"))

                    # FORK: the window is changed only for a user with a collection state or a mark.
                    if collection is not None or catch_up is not None:
                        limits = collection.limits if collection else CollectionLimits.at(end_dt, None)
                        wanted = as_utc(start_dt)
                        if catch_up is not None and strategy.capabilities.pulls_from_cursor:
                            wanted = min(wanted, catch_up.from_at)
                        # A window that ends before the limit is left alone: nothing of it is stored.
                        if wanted < limits.start < as_utc(end_dt):
                            wanted = limits.start
                        if wanted != as_utc(start_dt):
                            start_dt = as_utc(wanted)
                            effective_start = start_dt.isoformat()

                    # FORK (2.96.6.1, spec cause 4): a provider may refuse the pull until it is
                    # ready (Polar: until Polar accepted the user's registration). The refusal is a
                    # FAILED outcome with its code, nothing is fetched, and the cursor stays put.
                    not_ready = strategy.prepare_pull(db, connection)
                    if not isinstance(not_ready, str):  # the contract is a code or None
                        not_ready = None
                    if not_ready is not None:
                        provider_result.params["registration"] = {"success": False, "error": not_ready}
                        data_type_outcomes.append(
                            DataTypeOutcome(
                                data_type="registration",
                                kind=DataTypeKind.TASK,
                                native_type="registration",
                                status=SyncStatus.FAILED,
                                error_code=not_ready,
                            )
                        )

                    # FORK (2.96.6.1, spec R1): set when a failure means the rest of the pull would
                    # fail the same way (Polar's 429). Nothing more is asked for.
                    stopped: str | None = None

                    # FORK: what the pull from a mark must not miss. Counted before the first request.
                    failed_before = failed_fetches()
                    reported_gap = False
                    if catch_up is not None and not_ready is None:
                        collection_state_service.count_catch_up(db, connection.id, catch_up)

                    # Sync workouts
                    if strategy.workouts and not_ready is None:
                        params = build_sync_params(effective_start, end_date)
                        _emit_sync_status(
                            emit_sync_progress,
                            user_uuid,
                            provider_name,
                            sync_source,
                            run_id=run_id,
                            stage=SyncStage.FETCHING,
                            message=f"Fetching workouts from {provider_name}",
                        )
                        try:
                            success = strategy.workouts.load_data(db, user_uuid, **params)
                            provider_result.params["workouts"] = {"success": success, **params}
                            # load_data returns how many workouts it wrote, not a boolean.
                            data_type_outcomes.append(
                                DataTypeOutcome(
                                    data_type="workouts",
                                    kind=DataTypeKind.TASK,
                                    native_type="workouts",
                                    status=SyncStatus.SUCCESS if success else SyncStatus.SKIPPED,
                                    items_inserted=int(success or 0),
                                    # Workouts are event records, which do not report a
                                    # written span, so coverage stays unknown here.
                                )
                            )
                        except Exception as e:
                            # FORK (2.96.6.1, spec cause 3): a failure is logged as a code, never
                            # the exception's text (R-2026-10-06-b); no traceback.
                            log_structured(
                                logger,
                                "warning",
                                "Workouts sync failed",
                                provider=provider_name,
                                task="sync_vendor_data",
                                user_id=user_id,
                                trace_id=trace_id,
                                error_code=error_code(e),
                            )
                            provider_result.params["workouts"] = {"success": False, "error": error_code(e)}
                            data_type_outcomes.append(
                                DataTypeOutcome(
                                    data_type="workouts",
                                    kind=DataTypeKind.TASK,
                                    native_type="workouts",
                                    status=SyncStatus.FAILED,
                                    # A code goes in error_code; error stays empty (AC5).
                                    error_code=error_code(e),
                                )
                            )
                            if strategy.pull_stops_on(error_code(e)):
                                stopped = error_code(e)

                    if stopped is not None:
                        provider_result.params["data_247"] = {"success": False, "error": stopped}
                        data_type_outcomes.append(
                            DataTypeOutcome(
                                data_type="data_247",
                                kind=DataTypeKind.TASK,
                                native_type="data_247",
                                status=SyncStatus.FAILED,
                                error_code=stopped,
                            )
                        )

                    # Sync 247 data (sleep, recovery, activity) and SAVE to database
                    if hasattr(strategy, "data_247") and strategy.data_247 and not_ready is None and stopped is None:
                        # Determine if this is first sync (for API compatibility with providers)
                        is_first_sync = connection.last_synced_at is None

                        _emit_sync_status(
                            emit_sync_progress,
                            user_uuid,
                            provider_name,
                            sync_source,
                            run_id=run_id,
                            stage=SyncStage.FETCHING,
                            message=f"Fetching 24/7 data (sleep / recovery / activity) from {provider_name}",
                        )

                        try:
                            # Use load_and_save_all if available (saves data to DB)
                            # Otherwise fallback to load_all_247_data (just returns data)
                            provider_any = cast(Any, strategy.data_247)
                            if hasattr(provider_any, "load_and_save_all"):
                                results_247 = provider_any.load_and_save_all(
                                    db,
                                    user_uuid,
                                    start_time=start_dt,
                                    end_time=end_dt,
                                    is_first_sync=is_first_sync,
                                )
                                provider_result.params["data_247"] = {
                                    "success": True,
                                    "saved": True,
                                    **{
                                        k: {"error": v.code} if isinstance(v, DataTypeFailure) else v
                                        for k, v in results_247.items()
                                    },
                                }
                                reported_gap = _reports_a_gap(results_247)
                                for _task, _count in results_247.items():
                                    # Some providers put flags in the same dict as counts.
                                    if _task in _NON_COUNT_RESULT_KEYS:
                                        continue
                                    # FORK (2.96.6.1, spec cause 3, AC4/AC5): a type the provider
                                    # reports as failed is FAILED with its code, not "nothing new".
                                    if isinstance(_count, DataTypeFailure):
                                        data_type_outcomes.append(
                                            DataTypeOutcome(
                                                data_type=_task,
                                                kind=DataTypeKind.TASK,
                                                native_type=_task,
                                                status=SyncStatus.FAILED,
                                                items_inserted=_count.saved,
                                                error_code=_count.code,
                                            )
                                        )
                                        continue
                                    pull_inserted += getattr(_count, "inserted", 0)
                                    pull_updated += getattr(_count, "updated", 0)
                                    # Pull reports per fetch task, not per series type: one
                                    # task can write several types and returns a single count.
                                    data_type_outcomes.append(
                                        DataTypeOutcome(
                                            data_type=_task,
                                            kind=DataTypeKind.TASK,
                                            native_type=_task,
                                            status=SyncStatus.SUCCESS
                                            if getattr(_count, "inserted", _count) or getattr(_count, "updated", 0)
                                            else SyncStatus.SKIPPED,
                                            items_inserted=getattr(_count, "inserted", 0),
                                            items_updated=getattr(_count, "updated", 0),
                                            # A plain int only says how many rows the provider
                                            # saved, with no insert/update split to record.
                                            reported_records=None if hasattr(_count, "inserted") else int(_count),
                                            # Span of the rows written, not the window asked
                                            # for. Absent when the task wrote nothing.
                                            covered_start=getattr(_count, "covered_start", None),
                                            covered_end=getattr(_count, "covered_end", None),
                                        )
                                    )
                            else:
                                results_247 = strategy.data_247.load_all_247_data(
                                    db,
                                    user_uuid,
                                    start_time=start_dt,
                                    end_time=end_dt,
                                )
                                provider_result.params["data_247"] = {"success": True, "saved": False, **results_247}
                            log_structured(
                                logger,
                                "info",
                                f"247 data synced for {provider_name}: {results_247}",
                                provider=provider_name,
                                task="sync_vendor_data",
                                user_id=user_id,
                            )
                        except Exception as e:
                            # FORK (2.96.6.1, spec cause 3): a failure is logged as a code, never
                            # the exception's text (R-2026-10-06-b); no traceback.
                            log_structured(
                                logger,
                                "warning",
                                "247 data sync failed",
                                provider=provider_name,
                                task="sync_vendor_data",
                                user_id=user_id,
                                trace_id=trace_id,
                                error_code=error_code(e),
                            )
                            provider_result.params["data_247"] = {"success": False, "error": error_code(e)}
                            data_type_outcomes.append(
                                DataTypeOutcome(
                                    data_type="data_247",
                                    kind=DataTypeKind.TASK,
                                    native_type="data_247",
                                    status=SyncStatus.FAILED,
                                    # A code goes in error_code; error stays empty (AC5).
                                    error_code=error_code(e),
                                )
                            )

                    # FORK (2.96.6.1, spec cause 3, AC4): the cursor does not move past a pull in
                    # which any data type failed, so the next pull asks for that span again, up to
                    # the 90-day window (see cursor_after_failed_pull).
                    if not is_historical:
                        if not any(o.status == SyncStatus.FAILED for o in data_type_outcomes):
                            user_connection_repo.update_last_synced_at(db, connection)
                            # Most providers log a request that failed and go on, so no outcome is
                            # FAILED. The cursor moves as ever; the mark stays for another attempt.
                            if catch_up is not None and failed_fetches() == failed_before and not reported_gap:
                                collection_state_service.clear_mark(db, connection.id, catch_up)
                        elif (
                            held := cursor_after_failed_pull(
                                connection.last_synced_at, start_dt, datetime.now(timezone.utc)
                            )
                        ) is not None:
                            user_connection_repo.update_last_synced_at(db, connection, at=held)

                    if shared_token and connection.provider_user_id:
                        # Stop renewing first, or the renewer can retake the lock we just released.
                        clear_primary_lease()
                        release_primary(
                            provider_name, connection.provider_user_id, user_uuid, shared_token, scope="pull"
                        )
                        # Fan-out: trigger sync for every other OW profile sharing this
                        # provider account so they receive the same data.
                        linked_connections = user_connection_repo.get_all_by_provider_user_id(
                            db, provider_name, connection.provider_user_id
                        )
                        for linked_conn in linked_connections:
                            if linked_conn.user_id == user_uuid:
                                continue
                            log_structured(
                                logger,
                                "info",
                                f"Fanning out {provider_name} sync to linked profile",
                                provider=provider_name,
                                task="sync_vendor_data",
                                user_id=user_id,
                                linked_user_id=str(linked_conn.user_id),
                            )
                            sync_vendor_data.apply_async(
                                kwargs={
                                    "user_id": str(linked_conn.user_id),
                                    "start_date": start_date,
                                    "end_date": end_date,
                                    "providers": [provider_name],
                                    "is_historical": is_historical,
                                    "_skip_linked_fan_out": True,
                                    "_linked_primary_user_id": user_id,
                                }
                            )

                    result.providers_synced[provider_name] = provider_result
                    log_structured(
                        logger,
                        "info",
                        f"Successfully synced {provider_name} for user {user_id}",
                        provider=provider_name,
                        task="sync_vendor_data",
                        user_id=user_id,
                        effective_start=effective_start,
                        lookback=format_duration(settings.pull_sync_lookback) if settings.pull_sync_lookback else None,
                    )

                    final_status = run_status_from(data_type_outcomes)

                    if final_status == SyncStatus.FAILED:
                        _emit_sync_status(
                            emit_sync_failed,
                            user_uuid,
                            provider_name,
                            sync_source,
                            scope=sync_scope,
                            run_id=run_id,
                            error=ALL_SUBTASKS_FAILED,
                            message=f"Sync from {provider_name} failed",
                            primary_user_id=primary_uuid,
                            metadata={"is_historical": is_historical, "params": provider_result.params},
                        )
                        # FORK (2.96.6.1, AC5): a failed run keeps its per-type outcomes too, so the
                        # failure record says which type failed and with what code.
                        try_record_data_types(run_id, data_type_outcomes, scope=sync_scope)
                    else:
                        # inserted/updated are run-level totals across all timeseries
                        # types: a single sync (historical included) can have both —
                        # e.g. new days inserted while overlapping days are refreshed.
                        completed_metadata: dict[str, Any] = {
                            "is_historical": is_historical,
                            "params": provider_result.params,
                        }
                        # SKIPPED means every task found nothing to fetch, which is the
                        # normal outcome of a live sync and not an error.
                        match final_status:
                            case SyncStatus.SUCCESS:
                                completed_message = f"Sync from {provider_name} completed"
                            case SyncStatus.SKIPPED:
                                completed_message = f"Sync from {provider_name} completed, nothing new"
                            case _:
                                completed_message = f"Sync from {provider_name} completed with errors"
                        if pull_inserted or pull_updated:
                            completed_metadata["inserted"] = pull_inserted
                            completed_metadata["updated"] = pull_updated
                            completed_message += f" · {pull_inserted} new, {pull_updated} updated"
                        if applied_lookback is not None:
                            lookback_label = format_duration(applied_lookback)
                            completed_metadata["lookback"] = lookback_label
                            completed_message += f" · lookback {lookback_label}"
                        _emit_sync_status(
                            emit_sync_completed,
                            user_uuid,
                            provider_name,
                            sync_source,
                            scope=sync_scope,
                            run_id=run_id,
                            status=final_status,
                            message=completed_message,
                            items_processed=pull_inserted + pull_updated,
                            primary_user_id=primary_uuid,
                            metadata=completed_metadata,
                            window_start=start_dt,
                            window_end=end_dt,
                        )
                        try_record_data_types(run_id, data_type_outcomes, scope=sync_scope)

                except Exception as e:
                    if shared_token and connection.provider_user_id:
                        clear_primary_lease()
                        release_primary(
                            provider_name, connection.provider_user_id, user_uuid, shared_token, scope="pull"
                        )
                    _emit_sync_status(
                        emit_sync_failed,
                        user_uuid,
                        provider_name,
                        sync_source,
                        scope=sync_scope,
                        run_id=run_id,
                        error=error_code(e),
                        message=f"Sync from {provider_name} failed",
                        metadata={"is_historical": is_historical},
                    )
                    log_and_capture_error(
                        e,
                        logger,
                        f"Error syncing {provider_name} for user {user_id}: {str(e)}",
                        extra={
                            "user_id": user_id,
                            "provider": provider_name,
                            "task": "sync_vendor_data",
                            "trace_id": trace_id,
                        },
                    )
                    result.errors[provider_name] = error_code(e) or UNCLASSIFIED
                    continue
                finally:
                    clear_primary_lease()

            return result.model_dump()

        except Exception as e:
            log_and_capture_error(
                e,
                logger,
                f"Error processing user {user_id}: {str(e)}",
                extra={"user_id": user_id, "task": "sync_vendor_data", "trace_id": trace_id},
            )
            result.errors["general"] = error_code(e) or UNCLASSIFIED
            return result.model_dump()
