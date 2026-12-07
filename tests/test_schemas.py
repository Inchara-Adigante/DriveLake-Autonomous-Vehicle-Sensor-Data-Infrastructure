import pytest

from drivelake import schemas
from drivelake.sensors import SENSOR_TYPES

COMMON = ["recording_id", "topic", "sensor_id", "sequence", "sensor_time_ns", "log_time_ns"]


def test_every_sensor_table_has_a_schema():
    assert {s.table for s in SENSOR_TYPES} == set(schemas.SENSOR_SCHEMAS)


@pytest.mark.parametrize("table", sorted(schemas.SENSOR_SCHEMAS))
def test_schemas_share_identity_and_timing_columns(table):
    schema = schemas.schema_for(table)
    assert schema.names[: len(COMMON)] == COMMON
    assert str(schema.field("event_time").type) == "timestamp[us, tz=UTC]"


@pytest.mark.parametrize("table", sorted(schemas.SENSOR_SCHEMAS))
def test_schemas_carry_table_name_and_version(table):
    meta = schemas.schema_for(table).metadata
    assert meta[b"drivelake.table"] == table.encode()
    assert meta[b"drivelake.schema_version"] == schemas.SCHEMA_VERSION.encode()


def test_unknown_table_raises():
    with pytest.raises(KeyError, match="unknown table"):
        schemas.schema_for("sonar")
