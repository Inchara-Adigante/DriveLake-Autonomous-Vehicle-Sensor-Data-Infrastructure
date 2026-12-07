from mcap_ros2._dynamic import generate_dynamic

from drivelake import msgdefs
from drivelake.sensors import SENSOR_TYPES, table_for_schema


def test_every_msgdef_parses_as_ros2msg():
    for schema_name, text in msgdefs.MSGDEFS.items():
        decoders = generate_dynamic(schema_name, text)
        assert schema_name in decoders


def test_every_sensor_type_has_a_msgdef():
    for sensor in SENSOR_TYPES:
        assert sensor.schema_name in msgdefs.MSGDEFS


def test_table_lookup_accepts_both_type_name_spellings():
    assert table_for_schema("sensor_msgs/msg/PointCloud2") == "lidar"
    assert table_for_schema("sensor_msgs/PointCloud2") == "lidar"
    assert table_for_schema("drivelake_msgs/msg/RadarScan") == "radar"


def test_unknown_types_are_not_mapped():
    assert table_for_schema("tf2_msgs/msg/TFMessage") is None
