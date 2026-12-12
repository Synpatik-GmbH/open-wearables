"""FORK (Calibra gate "Blood glucose and pressure: ingestion backstop", decided 21 Oct 2026).

Blood glucose and systolic and diastolic blood pressure, from any source, are never stored or
announced. They ride the same backstop as skin and body temperature (``NOT_KEPT_SERIES``): every
write into ``data_point_series`` goes through ``DataPointSeriesRepository.create`` or
``bulk_create``, both drop them, and ``TimeSeriesService.bulk_create_samples`` drops them before
its webhooks. A batch that also carries other series keeps the rest.

The tests below hold the set, the two repository writes and the service, then drive each real
producer of these series end to end (Apple Health, Health Connect and Samsung through the SDK
import in ``tests/integrations/test_sdk_import.py``; the Apple XML import, Garmin and Withings
here), and finally check that nothing else in ``app/`` writes the table.
"""

import re
from collections.abc import Iterator
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.api.routes.v1.meta import _build_coverage
from app.constants.series_types.not_kept import GLUCOSE_AND_PRESSURE_NOT_KEPT, NOT_KEPT_SERIES
from app.integrations.celery.tasks.process_xml_upload_task import _import_xml_data
from app.models import DataPointSeries, DataSource, SeriesTypeDefinition
from app.repositories.data_point_series_repository import DataPointSeriesRepository
from app.repositories.user_connection_repository import UserConnectionRepository
from app.schemas.enums import ProviderName, SeriesType
from app.schemas.model_crud.activities import TimeSeriesSampleCreate
from app.services.providers.garmin.data_247 import Garmin247Data
from app.services.providers.garmin.oauth import GarminOAuth
from app.services.providers.withings.data_247 import Withings247Data
from app.services.timeseries_service import timeseries_service
from tests.factories import UserFactory

T0 = datetime(2026, 10, 11, 7, 0, tzinfo=timezone.utc)

DROPPED = [SeriesType.blood_glucose, SeriesType.blood_pressure_systolic, SeriesType.blood_pressure_diastolic]
VALUES = {
    SeriesType.blood_glucose: 105,
    SeriesType.blood_pressure_systolic: 121,
    SeriesType.blood_pressure_diastolic: 79,
}
CONTROL = SeriesType.heart_rate
# Every provider label a producer of these series writes under, so a filter that keys on the
# source as well as the series is caught.
SOURCES = [
    (ProviderName.APPLE, "Health"),
    (ProviderName.APPLE, "apple_health_xml"),
    (ProviderName.HEALTH_CONNECT, "Health Connect"),
    (ProviderName.SAMSUNG, "Samsung Health"),
    (ProviderName.GARMIN, ProviderName.GARMIN),
    (ProviderName.WITHINGS, ProviderName.WITHINGS),
]


def _sample(
    user_id: Any,
    series: SeriesType,
    value: float,
    provider: str = ProviderName.WITHINGS,
    source: str = ProviderName.WITHINGS,
) -> TimeSeriesSampleCreate:
    return TimeSeriesSampleCreate(
        id=uuid4(),
        user_id=user_id,
        provider=provider,
        source=source,
        recorded_at=T0,
        value=value,
        series_type=series,
    )


def _stored(db: Session, user_id: Any) -> list[str]:
    rows = db.execute(
        select(SeriesTypeDefinition.code)
        .join(DataPointSeries, DataPointSeries.series_type_definition_id == SeriesTypeDefinition.id)
        .join(DataSource, DataSource.id == DataPointSeries.data_source_id)
        .where(DataSource.user_id == user_id)
    )
    return sorted(code for (code,) in rows)


class _SyncThread:
    """Runs the webhook thread's target inline, so the test sees what it emitted."""

    def __init__(self, target: Any, args: tuple, daemon: bool) -> None:  # noqa: ARG002
        self._target, self._args = target, args

    def start(self) -> None:
        self._target(*self._args)


@pytest.fixture
def emitted() -> Iterator[list[dict]]:
    calls: list[dict] = []
    with (
        patch("app.services.timeseries_service.svix_service.is_enabled", return_value=True),
        patch("app.services.timeseries_service.threading.Thread", _SyncThread),
        patch("app.services.timeseries_service.on_timeseries_batch_saved", side_effect=lambda **kw: calls.append(kw)),
    ):
        yield calls


# ---------------------------------------------------------------- the set


def test_the_set_is_every_glucose_and_blood_pressure_series() -> None:
    assert frozenset(DROPPED) == GLUCOSE_AND_PRESSURE_NOT_KEPT
    assert {s for s in SeriesType if "glucose" in s.value or "blood_pressure" in s.value} == set(DROPPED)
    assert GLUCOSE_AND_PRESSURE_NOT_KEPT <= NOT_KEPT_SERIES


def test_insulin_delivery_is_not_in_the_set_and_is_still_stored(db: Session) -> None:
    """Insulin delivery is not a glucose or pressure reading; the gate does not cover it."""
    user = UserFactory()

    DataPointSeriesRepository(DataPointSeries).bulk_create(db, [_sample(user.id, SeriesType.insulin_delivery, 4)])

    assert SeriesType.insulin_delivery not in NOT_KEPT_SERIES
    assert _stored(db, user.id) == ["insulin_delivery"]


# ---------------------------------------------------------------- the choke point


@pytest.mark.parametrize(("provider", "source"), SOURCES)
@pytest.mark.parametrize("series", DROPPED)
def test_bulk_create_stores_no_glucose_or_pressure_and_keeps_the_rest(
    db: Session, series: SeriesType, provider: str, source: str
) -> None:
    user = UserFactory()
    repo = DataPointSeriesRepository(DataPointSeries)

    counts = repo.bulk_create(
        db,
        [_sample(user.id, series, VALUES[series], provider, source), _sample(user.id, CONTROL, 61, provider, source)],
    )

    assert (counts.inserted, counts.updated) == (1, 0)
    assert _stored(db, user.id) == [CONTROL.value]


@pytest.mark.parametrize(("provider", "source"), SOURCES)
@pytest.mark.parametrize("series", DROPPED)
def test_create_stores_no_glucose_or_pressure(db: Session, series: SeriesType, provider: str, source: str) -> None:
    user = UserFactory()
    repo = DataPointSeriesRepository(DataPointSeries)

    assert repo.create(db, _sample(user.id, series, VALUES[series], provider, source)) is None
    assert repo.create(db, _sample(user.id, CONTROL, 61, provider, source)) is not None
    assert _stored(db, user.id) == [CONTROL.value]


@pytest.mark.parametrize("series", DROPPED)
def test_the_service_neither_stores_nor_announces_glucose_or_pressure(
    db: Session, emitted: list[dict], series: SeriesType
) -> None:
    user = UserFactory()

    timeseries_service.bulk_create_samples(
        db, [_sample(user.id, series, VALUES[series]), _sample(user.id, CONTROL, 61)]
    )
    db.commit()

    assert _stored(db, user.id) == [CONTROL.value]
    assert [s["type"] for call in emitted for s in call["samples"]] == [CONTROL.value]


@pytest.mark.parametrize("series", DROPPED)
def test_the_service_create_of_a_glucose_or_pressure_sample_stores_nothing(db: Session, series: SeriesType) -> None:
    user = UserFactory()

    assert timeseries_service.create(db, _sample(user.id, series, VALUES[series])) is None
    assert _stored(db, user.id) == []


def test_the_coverage_endpoint_offers_no_glucose_or_pressure() -> None:
    offered = {metric.code for category in _build_coverage().timeseries for metric in category.metrics}
    assert offered.isdisjoint(s.value for s in DROPPED)
    assert CONTROL.value in offered


APP = Path(__file__).resolve().parents[2] / "app"
REPOSITORY = APP / "repositories" / "data_point_series_repository.py"
# Every shape in which code could write a row into the series table other than through the
# repository's two filtered methods. A shape that only reads (a query, the model's column types,
# the filtered repository itself) must not match.
WRITES = [
    # SQL text: INSERT / COPY / UPDATE / MERGE into the table, schema-qualified or quoted or not.
    # Not data_point_series_staging or _archive.
    re.compile(
        r"\b(?:insert\s+into|copy|update|merge\s+into)\s+(?:\"?\w+\"?\.)?\"?data_point_series\b(?!_)",
        re.IGNORECASE,
    ),
    # SQLAlchemy Core: insert(DataPointSeries...), update(...), and any use of the Table object
    # other than reading its columns (DataPointSeries.__table__.insert(), insert(...__table__)).
    re.compile(r"\b(?:insert|update|merge)\(\s*DataPointSeries\b"),
    re.compile(r"\bDataPointSeries\.__table__(?!\.c\b)"),
    # The ORM: constructing the model (session.add(DataPointSeries(...)), DataPointSeries(**row)).
    re.compile(r"\bDataPointSeries\("),
    # Bulk ORM writes, whatever they are handed.
    re.compile(r"\bbulk_(?:insert|save|update)_(?:mappings|objects)\("),
    # A repository over the model other than the filtered one: the base CrudRepository.create
    # does not filter. Also a second subclass of CrudRepository[DataPointSeries, ...].
    re.compile(r"\b(?!DataPointSeriesRepository\b)\w*Repository\(\s*DataPointSeries\b"),
    re.compile(r"\bCrudRepository\[\s*DataPointSeries\b"),
]

WRITE_SHAPES = [
    'db.execute(text("INSERT INTO data_point_series (id) VALUES (:id)"))',
    'db.execute(text("insert into public.data_point_series (id) values (:id)"))',
    "db.execute(text('INSERT INTO \"data_point_series\" (id) VALUES (:id)'))",
    "db.execute(text('INSERT INTO public.\"data_point_series\" (id) VALUES (:id)'))",
    'cursor.copy("COPY data_point_series (id) FROM STDIN")',
    'db.execute(text("UPDATE data_point_series SET value = 1"))',
    "db.execute(insert(DataPointSeries).values(rows))",
    "db.execute(insert(DataPointSeries.__table__).values(rows))",
    "db.execute(DataPointSeries.__table__.insert().values(rows))",
    "db.execute(update(DataPointSeries).values(value=1))",
    "db.add(DataPointSeries(**row))",
    "db.bulk_insert_mappings(DataPointSeries, rows)",
    "db.bulk_save_objects(objects)",
    "CrudRepository(DataPointSeries).create(db, sample)",
    "repo = SomeOtherRepository(DataPointSeries)",
    "class Raw(CrudRepository[DataPointSeries, A, B]):",
]

READ_SHAPES = [
    "self.data_point_repo = DataPointSeriesRepository(DataPointSeries)",
    "model_columns = DataPointSeries.__table__.c",
    "select(DataPointSeries.value).where(DataPointSeries.recorded_at >= start)",
    "db.query(DataPointSeries).filter(DataPointSeries.data_source_id == source_id)",
    'cursor.execute("TRUNCATE data_point_series_staging")',
    "stmt = insert(DataPointSeriesArchive).values(chunk)",
    'if row.relname == "data_point_series":',
    "Recovery is stored as DataPointSeries (no external_id index), so",
    'text("SELECT value FROM data_point_series WHERE id = :id")',
]


@pytest.mark.parametrize("shape", WRITE_SHAPES)
def test_every_write_shape_is_caught(shape: str) -> None:
    assert any(pattern.search(shape) for pattern in WRITES), shape


@pytest.mark.parametrize("shape", READ_SHAPES)
def test_a_read_or_the_filtered_repository_is_not_flagged(shape: str) -> None:
    assert not any(pattern.search(shape) for pattern in WRITES), shape


def test_nothing_but_the_repository_writes_the_series_table() -> None:
    """The backstop is only a backstop if every write goes through the repository's two methods."""
    writers = sorted(
        str(path.relative_to(APP))
        for path in APP.rglob("*.py")
        if path != APP / "models" / "data_point_series.py"
        and any(pattern.search(path.read_text()) for pattern in WRITES)
    )
    assert writers == ["repositories/data_point_series_repository.py"]
    # ...and inside it, only `create` (one model) and `bulk_create` (the merge) write.
    source = REPOSITORY.read_text()
    assert len(WRITES[0].findall(source)) == 1
    assert source.count("self._insert_data_points(") == 1
    assert source.count("self.model(**creation_data)") == 1


# ---------------------------------------------------------------- the producers, end to end


@pytest.mark.parametrize(
    ("record_type", "unit", "value"),
    [
        ("HKQuantityTypeIdentifierBloodGlucose", "mg/dL", "105"),
        ("HKQuantityTypeIdentifierBloodPressureSystolic", "mmHg", "121"),
        ("HKQuantityTypeIdentifierBloodPressureDiastolic", "mmHg", "79"),
    ],
)
def test_the_apple_xml_import_stores_no_glucose_or_pressure(
    db: Session, tmp_path: Path, record_type: str, unit: str, value: str
) -> None:
    user = UserFactory()
    db.commit()
    when = "2026-10-11 09:00:00 +0200"
    export = tmp_path / "export.xml"
    export.write_text(
        '<?xml version="1.0" encoding="UTF-8"?>\n<HealthData locale="en_US">\n'
        f'<Record type="{record_type}" sourceName="Health" unit="{unit}" '
        f'creationDate="{when}" startDate="{when}" endDate="{when}" value="{value}"/>\n'
        '<Record type="HKQuantityTypeIdentifierHeartRate" sourceName="Watch" unit="count/min" '
        f'creationDate="{when}" startDate="{when}" endDate="{when}" value="61"/>\n'
        "</HealthData>\n"
    )

    _import_xml_data(db, str(export), str(user.id))

    assert _stored(db, user.id) == [CONTROL.value]


def _garmin() -> Garmin247Data:
    oauth = GarminOAuth(
        user_repo=MagicMock(),
        connection_repo=UserConnectionRepository(),
        provider_name="garmin",
        api_base_url="https://apis.garmin.com",
    )
    return Garmin247Data(provider_name="garmin", api_base_url="https://apis.garmin.com", oauth=oauth)


GARMIN_BP = {
    "summaryId": "bp-1",
    "systolic": 121,
    "diastolic": 79,
    "pulse": 61,
    "sourceType": "MANUAL",
    "measurementTimeInSeconds": int(T0.timestamp()),
    "measurementTimeOffsetInSeconds": 7200,
}


def test_garmin_blood_pressure_is_not_stored(db: Session) -> None:
    user = UserFactory()
    garmin = _garmin()
    assert {s.series_type for s in garmin._build_blood_pressure_samples(user.id, GARMIN_BP)} == {
        SeriesType.blood_pressure_systolic,
        SeriesType.blood_pressure_diastolic,
    }, "the builder still produces both, so this test reaches the write"

    garmin.save_blood_pressure_data(db, user.id, GARMIN_BP)
    garmin.process_items_batch(db, user.id, "bloodPressures", [GARMIN_BP])

    assert _stored(db, user.id) == []


def test_withings_getmeas_stores_no_glucose_or_pressure(db: Session) -> None:
    user = UserFactory()
    when = int(T0.timestamp())
    page = MagicMock(
        rows=[
            {
                "grpid": 1,
                "date": when,
                "measures": [
                    {"value": 79, "type": 9, "unit": 0},  # diastolic
                    {"value": 121, "type": 10, "unit": 0},  # systolic
                    {"value": 61, "type": 11, "unit": 0},  # heart rate: kept
                ],
            },
            {"grpid": 2, "date": when + 60, "measures": [{"value": 105, "type": 119, "unit": 0}]},  # glucose
        ],
        envelope={"timezone": "Europe/Berlin"},
    )
    withings = Withings247Data(provider_name="withings", api_base_url="https://wbsapi.withings.net", oauth=MagicMock())

    with (
        patch("app.services.providers.withings.data_247.paginate", return_value=page),
        patch.object(Withings247Data, "_active_connection_id", return_value=None),
    ):
        withings.save_measures(db, user.id, T0, T0)

    assert _stored(db, user.id) == [CONTROL.value]
