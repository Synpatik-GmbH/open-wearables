"""Nothing a pull loses may stay unsaid: every catch on a provider's pull path calls ``note_gap``."""

import ast
from collections import Counter
from collections.abc import Iterator
from pathlib import Path

import pytest
from fastapi import HTTPException
from sqlalchemy.exc import OperationalError

from app.schemas.enums import ProviderName
from app.services.providers.factory import ProviderFactory
from app.services.providers.pull_gaps import note_gap, pull_gaps
from app.utils.wearable_history_ingress import PreStartDataRejectedError

PROVIDERS = Path(__file__).parents[2] / "app/services/providers"
NOT_THE_PULL = {
    "base_oauth.py",
    "deregistration.py",
    "last_night.py",
    "oauth.py",
    "revocation.py",
    "webhook_handler.py",
    "webhook_service.py",
}
# A catch that names only these leaves out one value or record that cannot be read, on purpose.
UNREADABLE = {
    "AttributeError",
    "KeyError",
    "OverflowError",
    "TypeError",
    "ValidationError",
    "ValueError",
    "ZoneInfoNotFoundError",
}
ELSEWHERE = {
    ("polar/data_247.py", "_make_api_request"): "404 and 204 are 'nothing here', anything else is raised",
    ("polar/data_247.py", "sleep_listing"): "raised again to every type that reads the listing",
    ("polar/data_247.py", "_save_missing_sleep"): "returns DataTypeFailure, so the pull has failed",
    ("polar/data_247.py", "load_and_save_all"): "returns DataTypeFailure, so the pull has failed",
    ("polar/pull_budget.py", "claim_continuous_hr_webhook"): "webhook only",
    ("whoop/data_247.py", "load_single_sleep"): "webhook only",
    ("whoop/data_247.py", "load_single_recovery"): "webhook only",
    ("whoop/data_247.py", "load_single_cycle"): "webhook only",
    ("whoop/workouts.py", "load_single_workout"): "webhook only",
}
# Where one record is left out and the others are saved: one that cannot be read is no gap there.
ONE_RECORD = {
    ("fitbit/workouts.py", "load_data"): 1,
    ("google_health/workouts.py", "load_data"): 1,
    ("oura/data_247.py", "normalize_personal_info"): 1,
    ("oura/data_247.py", "save_activity_data"): 1,
    ("oura/data_247.py", "save_cardiovascular_age_data"): 1,
    ("oura/data_247.py", "save_heart_rate_data"): 1,
    ("oura/data_247.py", "save_readiness_data"): 1,
    ("oura/data_247.py", "save_sleep_data"): 2,
    ("oura/data_247.py", "save_spo2_data"): 2,
    ("oura/data_247.py", "save_vo2_data"): 1,
    ("sensorbio/data_247.py", "load_and_save_daily_activity"): 1,
    ("sensorbio/data_247.py", "load_and_save_recovery"): 1,
    ("sensorbio/data_247.py", "load_and_save_sleep"): 1,
    ("strava/workouts.py", "load_data"): 1,
    ("suunto/data_247.py", "load_and_save_recovery"): 1,
    ("suunto/data_247.py", "load_and_save_sleep"): 1,
    ("ultrahuman/data_247.py", "_build_activity_samples"): 1,
    ("whoop/data_247.py", "load_and_save_body_measurement"): 2,
    ("whoop/data_247.py", "load_and_save_cycles"): 1,
    ("whoop/data_247.py", "load_and_save_recovery"): 1,
    ("whoop/data_247.py", "load_and_save_sleep"): 1,
    ("whoop/data_247.py", "save_recovery_data"): 1,
    ("whoop/data_247.py", "save_sleep_data"): 1,
    ("withings/data_247.py", "save_sleep"): 1,
}


def _pulled() -> list[str]:
    names = [name.value for name in ProviderName]
    strategies = {}
    for name in names:
        try:
            strategies[name] = ProviderFactory().get_provider(name)
        except ValueError:
            continue
    return [name for name, strategy in strategies.items() if strategy.capabilities.rest_pull]


def _files() -> list[Path]:
    folders = [*(PROVIDERS / name for name in _pulled()), PROVIDERS / "templates"]
    return [path for folder in folders for path in sorted(folder.rglob("*.py")) if path.name not in NOT_THE_PULL]


def _names(node: ast.expr | None) -> set[str]:
    if node is None:
        return {"everything"}
    parts = node.elts if isinstance(node, ast.Tuple) else [node]
    return {part.attr if isinstance(part, ast.Attribute) else ast.unparse(part) for part in parts}


def _notes(handler: ast.ExceptHandler) -> ast.Call | None:
    """The ``note_gap`` of a handler, with the error it caught, on every path through it."""
    for statement in handler.body:
        call = statement.value if isinstance(statement, ast.Expr) else None
        if isinstance(call, ast.Call) and ast.unparse(call.func) == "note_gap":
            return call if ast.unparse(call.args[0]) == handler.name else None
        if any(isinstance(node, (ast.Return, ast.Break, ast.Continue)) for node in ast.walk(statement)):
            return None
    return None


def _always_raises(handler: ast.ExceptHandler) -> bool:
    leaves = any(isinstance(node, (ast.Return, ast.Break, ast.Continue)) for node in ast.walk(handler))
    return isinstance(handler.body[-1], ast.Raise) and not leaves


def _catches(node: ast.AST, function: str = "") -> Iterator[tuple[str, ast.ExceptHandler | ast.Call]]:
    """Every handler and ``suppress``; a handler inside one that notes the gap is covered by it."""
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
        function = node.name
    if isinstance(node, ast.ExceptHandler) or (
        isinstance(node, ast.Call) and ast.unparse(node.func).endswith("suppress")
    ):
        yield function, node
    if isinstance(node, ast.ExceptHandler) and _notes(node):
        return
    for child in ast.iter_child_nodes(node):
        yield from _catches(child, function)


CATCHES = [
    (str(path.relative_to(PROVIDERS)), function, catch)
    for path in _files()
    for function, catch in _catches(ast.parse(path.read_text()))
]


def test_every_catch_on_the_pull_path_reaches_the_signal() -> None:
    silent, used = [], set()
    for file, function, catch in CATCHES:
        if isinstance(catch, ast.Call):
            if not {name for argument in catch.args for name in _names(argument)} <= UNREADABLE:
                silent.append(f"{file}:{catch.lineno} {function}")
        elif not (_names(catch.type) <= UNREADABLE or _notes(catch) or _always_raises(catch)):
            used.add((file, function))
            if (file, function) not in ELSEWHERE:
                silent.append(f"{file}:{catch.lineno} {function}")
    assert silent == []
    assert used == set(ELSEWHERE)


def test_only_these_leave_out_one_record_on_purpose() -> None:
    calls = [(file, function, _notes(c)) for file, function, c in CATCHES if isinstance(c, ast.ExceptHandler)]
    assert Counter((file, function) for file, function, call in calls if call and call.keywords) == ONE_RECORD


def test_the_sweep_reads_every_provider_that_is_pulled() -> None:
    expected = {
        *("fitbit", "google_health", "oura", "polar", "sensorbio"),
        *("strava", "suunto", "ultrahuman", "whoop", "withings"),
    }
    assert set(_pulled()) == expected
    assert {file.split("/")[0] for file, *_ in CATCHES} >= expected


DATABASE = OperationalError("INSERT", {}, Exception("connection lost"))


@pytest.mark.parametrize(
    ("error", "anywhere", "one_record"),
    [
        (HTTPException(500), 1, 1),
        (HTTPException(429), 1, 1),
        (HTTPException(404), 0, 0),
        (DATABASE, 1, 1),
        (ConnectionError(), 1, 1),
        (ValueError("not a number"), 1, 0),
        (TypeError(), 1, 0),
        (KeyError("start"), 1, 0),
        (AttributeError(), 1, 0),
        (ZeroDivisionError(), 1, 0),
        (PreStartDataRejectedError(), 1, 0),
    ],
    ids=repr,
)
def test_what_counts_as_a_gap(error: Exception, anywhere: int, one_record: int) -> None:
    before = pull_gaps()
    note_gap(error)
    assert pull_gaps() - before == anywhere
    note_gap(error, one_record=True)
    assert pull_gaps() - before == anywhere + one_record
