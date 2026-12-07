"""ROS 2 message definitions used by DriveLake.

MCAP files written with the ``ros2`` profile store each schema as ``ros2msg``
text: the main definition followed by every nested type it depends on,
separated by a line of ``=`` characters and a ``MSG: <type>`` header. These
strings follow that format, so they can be registered with an MCAP writer and
decoded later without installing ROS 2.

Camera, lidar and IMU use standard ``sensor_msgs`` types, so real drive logs
recorded with ``ros2 bag record -s mcap`` decode the same way. Radar and
vehicle telemetry have no standard ROS 2 message, so DriveLake defines its own
types under ``drivelake_msgs``.
"""

from __future__ import annotations

_SEP = "=" * 80

# --- Shared dependency definitions -----------------------------------------

_TIME = """MSG: builtin_interfaces/Time
int32 sec
uint32 nanosec"""

_HEADER = """MSG: std_msgs/Header
builtin_interfaces/Time stamp
string frame_id"""

_QUATERNION = """MSG: geometry_msgs/Quaternion
float64 x 0
float64 y 0
float64 z 0
float64 w 1"""

_VECTOR3 = """MSG: geometry_msgs/Vector3
float64 x
float64 y
float64 z"""

_POINT_FIELD = """MSG: sensor_msgs/PointField
uint8 INT8    = 1
uint8 UINT8   = 2
uint8 INT16   = 3
uint8 UINT16  = 4
uint8 INT32   = 5
uint8 UINT32  = 6
uint8 FLOAT32 = 7
uint8 FLOAT64 = 8
string name
uint32 offset
uint8  datatype
uint32 count"""

_RADAR_DETECTION = """MSG: drivelake_msgs/RadarDetection
float32 range_m
float32 azimuth_rad
float32 elevation_rad
float32 range_rate_mps
float32 rcs_dbsm"""


def _join(main: str, *deps: str) -> str:
    """Join a main definition with its dependencies in ros2msg format."""
    parts = [main.strip()]
    for dep in deps:
        parts.append(_SEP)
        parts.append(dep.strip())
    return "\n".join(parts) + "\n"


# --- Sensor message definitions -------------------------------------------

COMPRESSED_IMAGE = "sensor_msgs/msg/CompressedImage"
POINT_CLOUD2 = "sensor_msgs/msg/PointCloud2"
IMU = "sensor_msgs/msg/Imu"
RADAR_SCAN = "drivelake_msgs/msg/RadarScan"
VEHICLE_STATE = "drivelake_msgs/msg/VehicleState"

MSGDEFS: dict[str, str] = {
    COMPRESSED_IMAGE: _join(
        """
std_msgs/Header header
string format
uint8[] data
""",
        _HEADER,
        _TIME,
    ),
    POINT_CLOUD2: _join(
        """
std_msgs/Header header
uint32 height
uint32 width
sensor_msgs/PointField[] fields
bool    is_bigendian
uint32  point_step
uint32  row_step
uint8[] data
bool is_dense
""",
        _HEADER,
        _TIME,
        _POINT_FIELD,
    ),
    IMU: _join(
        """
std_msgs/Header header
geometry_msgs/Quaternion orientation
float64[9] orientation_covariance
geometry_msgs/Vector3 angular_velocity
float64[9] angular_velocity_covariance
geometry_msgs/Vector3 linear_acceleration
float64[9] linear_acceleration_covariance
""",
        _HEADER,
        _TIME,
        _QUATERNION,
        _VECTOR3,
    ),
    RADAR_SCAN: _join(
        """
std_msgs/Header header
drivelake_msgs/RadarDetection[] detections
""",
        _HEADER,
        _TIME,
        _RADAR_DETECTION,
    ),
    VEHICLE_STATE: _join(
        """
std_msgs/Header header
float32 speed_mps
float32 steering_angle_rad
float32 throttle
float32 brake
uint8 gear
""",
        _HEADER,
        _TIME,
    ),
}
