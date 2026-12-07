"""Generate a synthetic ROS 2 drive log in MCAP format.

The output looks like a real recording from a test vehicle:

* Six sensor streams at realistic rates (two cameras at 12 Hz, lidar at 20 Hz,
  radar at 13 Hz, IMU at 100 Hz, vehicle state at 50 Hz).
* Two timestamps per message, like rosbag2: the sensor's own ``header.stamp``
  (capture time on the sensor clock) and the recorder's ``log_time`` (when the
  message arrived). The gap between them is transport latency with jitter.
* Per-sensor clock offsets, so sensor clocks disagree by a few milliseconds.
* Randomly dropped messages.
* Physically consistent signals: IMU and vehicle state follow the same
  trajectory, and radar detections track the same objects every scan.

Messages are written in arrival (log time) order, as a recorder would.
Everything is driven by a seeded random generator, so a given config always
produces the same file.
"""

from __future__ import annotations

import io
import math
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
from mcap_ros2.writer import Writer

from drivelake import msgdefs

NS_PER_S = 1_000_000_000
NS_PER_MS = 1_000_000
GRAVITY = 9.80665
WHEELBASE_M = 2.9
LIDAR_HEIGHT_M = 1.8


@dataclass(frozen=True)
class SensorStream:
    """One sensor stream in the synthetic drive log."""

    topic: str
    schema_name: str
    frame_id: str
    rate_hz: float
    clock_offset_ms: float = 0.0
    latency_ms: float = 5.0
    latency_jitter_ms: float = 1.0
    drop_rate: float = 0.0


DEFAULT_STREAMS: tuple[SensorStream, ...] = (
    SensorStream(
        "/sensors/camera/front/compressed", msgdefs.COMPRESSED_IMAGE, "CAM_FRONT", 12.0,
        clock_offset_ms=0.0, latency_ms=35.0, latency_jitter_ms=8.0, drop_rate=0.01,
    ),
    SensorStream(
        "/sensors/camera/rear/compressed", msgdefs.COMPRESSED_IMAGE, "CAM_REAR", 12.0,
        clock_offset_ms=3.0, latency_ms=35.0, latency_jitter_ms=8.0, drop_rate=0.01,
    ),
    SensorStream(
        "/sensors/lidar/top/points", msgdefs.POINT_CLOUD2, "LIDAR_TOP", 20.0,
        clock_offset_ms=0.0, latency_ms=15.0, latency_jitter_ms=3.0, drop_rate=0.005,
    ),
    SensorStream(
        "/sensors/radar/front/detections", msgdefs.RADAR_SCAN, "RADAR_FRONT", 13.0,
        clock_offset_ms=-2.0, latency_ms=10.0, latency_jitter_ms=2.0, drop_rate=0.01,
    ),
    SensorStream(
        "/sensors/imu", msgdefs.IMU, "IMU", 100.0,
        clock_offset_ms=0.5, latency_ms=2.0, latency_jitter_ms=0.5, drop_rate=0.001,
    ),
    SensorStream(
        "/vehicle/state", msgdefs.VEHICLE_STATE, "BASE_LINK", 50.0,
        clock_offset_ms=0.0, latency_ms=5.0, latency_jitter_ms=1.0, drop_rate=0.002,
    ),
)  # fmt: skip


@dataclass
class GenerationConfig:
    """Settings for one synthetic drive log."""

    duration_s: float = 20.0
    start_time: datetime = field(
        default_factory=lambda: datetime(2026, 1, 15, 14, 0, 0, tzinfo=timezone.utc)
    )
    seed: int = 7
    vehicle_id: str = "dl-test-01"
    location: str = "boston-seaport"
    lidar_points: int = 4096
    image_size: tuple[int, int] = (320, 180)
    streams: tuple[SensorStream, ...] = DEFAULT_STREAMS


@dataclass
class GenerationSummary:
    """What was written to the drive log."""

    path: Path
    start_ns: int
    duration_s: float
    messages_per_topic: dict[str, int]
    dropped_per_topic: dict[str, int]

    @property
    def total_messages(self) -> int:
        return sum(self.messages_per_topic.values())


# --- Vehicle motion --------------------------------------------------------


class _Trajectory:
    """Smooth, closed-form vehicle motion shared by every sensor."""

    def speed(self, t: float) -> float:
        return 10.0 + 3.0 * math.sin(2 * math.pi * t / 15.0)

    def accel(self, t: float) -> float:
        return 3.0 * (2 * math.pi / 15.0) * math.cos(2 * math.pi * t / 15.0)

    def yaw_rate(self, t: float) -> float:
        return 0.1 * math.sin(2 * math.pi * t / 20.0)

    def yaw(self, t: float) -> float:
        period = 20.0
        return 0.1 * period / (2 * math.pi) * (1 - math.cos(2 * math.pi * t / period))


def _stamp(ns: int) -> dict[str, int]:
    return {"sec": ns // NS_PER_S, "nanosec": ns % NS_PER_S}


def _header(ns: int, frame_id: str) -> dict:
    return {"stamp": _stamp(ns), "frame_id": frame_id}


# --- Per-sensor message builders ------------------------------------------


class _MessageFactory:
    def __init__(self, cfg: GenerationConfig, rng: np.random.Generator):
        self.cfg = cfg
        self.rng = rng
        self.traj = _Trajectory()
        # Three tracked objects ahead of the vehicle: (initial range m, azimuth rad, closing m/s)
        self.objects = [(35.0, 0.05, -1.5), (60.0, -0.2, 0.8), (22.0, 0.35, -0.4)]

    def build(self, stream: SensorStream, t: float, header_ns: int) -> dict:
        builder = {
            msgdefs.COMPRESSED_IMAGE: self._camera,
            msgdefs.POINT_CLOUD2: self._lidar,
            msgdefs.RADAR_SCAN: self._radar,
            msgdefs.IMU: self._imu,
            msgdefs.VEHICLE_STATE: self._vehicle_state,
        }[stream.schema_name]
        msg = builder(t)
        msg["header"] = _header(header_ns, stream.frame_id)
        return msg

    def _camera(self, t: float) -> dict:
        from PIL import Image  # optional dependency: pip install drivelake[sample]

        width, height = self.cfg.image_size
        img = np.zeros((height, width, 3), dtype=np.uint8)
        horizon = height // 2
        img[:horizon] = (110, 160, 220)  # sky
        img[horizon:] = (70, 70, 75)  # road
        # A lane marking that moves with vehicle speed, so frames differ over time.
        offset = int(t * self.traj.speed(t) * 4) % 40
        for y in range(horizon, height, 40):
            y0 = y + offset
            img[y0 : min(y0 + 20, height), width // 2 - 2 : width // 2 + 2] = 240
        img = np.clip(img.astype(np.int16) + self.rng.integers(-6, 7, img.shape), 0, 255)
        buf = io.BytesIO()
        Image.fromarray(img.astype(np.uint8)).save(buf, format="JPEG", quality=70)
        return {"format": "jpeg", "data": buf.getvalue()}

    def _lidar(self, t: float) -> dict:
        rings = 32
        per_ring = max(1, self.cfg.lidar_points // rings)
        elevation = np.repeat(np.radians(np.linspace(-25.0, 5.0, rings)), per_ring)
        azimuth = np.tile(np.linspace(-math.pi, math.pi, per_ring, endpoint=False), rings)
        rng_m = np.where(
            elevation < 0,
            np.minimum(LIDAR_HEIGHT_M / np.tan(-np.minimum(elevation, -1e-3)), 80.0),
            60.0,
        )
        # The nearest tracked object shows up as a closer surface in the sweep.
        obj_range, obj_az = self._object_position(self.objects[0], t)
        on_object = (np.abs(azimuth - obj_az) < 0.06) & (elevation > np.radians(-8))
        rng_m = np.where(on_object, np.minimum(rng_m, obj_range), rng_m)
        rng_m = rng_m + self.rng.normal(0, 0.02, rng_m.shape)

        points = np.zeros(
            rng_m.size, dtype=[("x", "<f4"), ("y", "<f4"), ("z", "<f4"), ("intensity", "<f4")]
        )
        points["x"] = rng_m * np.cos(elevation) * np.cos(azimuth)
        points["y"] = rng_m * np.cos(elevation) * np.sin(azimuth)
        points["z"] = rng_m * np.sin(elevation)
        points["intensity"] = self.rng.uniform(0.05, 1.0, rng_m.size)
        fields = [
            {"name": name, "offset": 4 * i, "datatype": 7, "count": 1}
            for i, name in enumerate(("x", "y", "z", "intensity"))
        ]
        return {
            "height": 1,
            "width": int(rng_m.size),
            "fields": fields,
            "is_bigendian": False,
            "point_step": 16,
            "row_step": 16 * int(rng_m.size),
            "data": points.tobytes(),
            "is_dense": True,
        }

    def _object_position(self, obj: tuple[float, float, float], t: float) -> tuple[float, float]:
        r0, az, closing = obj
        r = r0 + closing * t
        r = 5.0 + (r - 5.0) % 70.0  # wrap so objects stay within radar range
        return r, az

    def _radar(self, t: float) -> dict:
        detections = []
        for obj in self.objects:
            r, az = self._object_position(obj, t)
            for _ in range(int(self.rng.integers(1, 4))):
                detections.append(
                    {
                        "range_m": float(r + self.rng.normal(0, 0.15)),
                        "azimuth_rad": float(az + self.rng.normal(0, 0.01)),
                        "elevation_rad": float(self.rng.normal(0, 0.01)),
                        "range_rate_mps": float(obj[2] + self.rng.normal(0, 0.1)),
                        "rcs_dbsm": float(self.rng.normal(10.0, 3.0)),
                    }
                )
        for _ in range(int(self.rng.integers(0, 4))):  # clutter
            detections.append(
                {
                    "range_m": float(self.rng.uniform(2, 90)),
                    "azimuth_rad": float(self.rng.uniform(-0.6, 0.6)),
                    "elevation_rad": float(self.rng.normal(0, 0.05)),
                    "range_rate_mps": float(-self.traj.speed(t) + self.rng.normal(0, 0.3)),
                    "rcs_dbsm": float(self.rng.normal(-5.0, 4.0)),
                }
            )
        return {"detections": detections}

    def _imu(self, t: float) -> dict:
        yaw = self.traj.yaw(t)
        noise = self.rng.normal(0, 0.02, 6)
        return {
            "orientation": {"x": 0.0, "y": 0.0, "z": math.sin(yaw / 2), "w": math.cos(yaw / 2)},
            "orientation_covariance": [0.0] * 9,
            "angular_velocity": {
                "x": float(noise[0]),
                "y": float(noise[1]),
                "z": self.traj.yaw_rate(t) + float(noise[2]),
            },
            "angular_velocity_covariance": [0.0] * 9,
            "linear_acceleration": {
                "x": self.traj.accel(t) + float(noise[3]),
                "y": self.traj.speed(t) * self.traj.yaw_rate(t) + float(noise[4]),
                "z": GRAVITY + float(noise[5]),
            },
            "linear_acceleration_covariance": [0.0] * 9,
        }

    def _vehicle_state(self, t: float) -> dict:
        speed = self.traj.speed(t)
        accel = self.traj.accel(t)
        return {
            "speed_mps": speed + float(self.rng.normal(0, 0.05)),
            "steering_angle_rad": math.atan(WHEELBASE_M * self.traj.yaw_rate(t) / max(speed, 0.1)),
            "throttle": min(max(accel / 3.0, 0.0), 1.0),
            "brake": min(max(-accel / 5.0, 0.0), 1.0),
            "gear": 3,  # drive
        }


# --- Public entry point ----------------------------------------------------


def generate_drive_log(
    path: str | Path, config: GenerationConfig | None = None
) -> GenerationSummary:
    """Write a synthetic ROS 2 drive log to ``path`` and return what was written."""
    cfg = config or GenerationConfig()
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(cfg.seed)
    start_ns = int(cfg.start_time.timestamp() * NS_PER_S)

    # Plan every message first, then write them in arrival order.
    events: list[tuple[int, int, SensorStream, float, int]] = []
    dropped: Counter[str] = Counter()
    for stream in cfg.streams:
        period_s = 1.0 / stream.rate_hz
        phase_s = float(rng.uniform(0, period_s))
        for i in range(int(cfg.duration_s * stream.rate_hz)):
            t = phase_s + i * period_s + float(rng.normal(0, 0.0002))
            if t >= cfg.duration_s:
                break
            if rng.random() < stream.drop_rate:
                dropped[stream.topic] += 1
                continue
            capture_ns = start_ns + int(t * NS_PER_S)
            header_ns = capture_ns + int(stream.clock_offset_ms * NS_PER_MS)
            latency_ms = max(0.1, rng.normal(stream.latency_ms, stream.latency_jitter_ms))
            log_ns = capture_ns + int(latency_ms * NS_PER_MS)
            events.append((log_ns, header_ns, stream, t, i))
    events.sort(key=lambda e: e[0])

    factory = _MessageFactory(cfg, rng)
    written: Counter[str] = Counter()
    with open(path, "wb") as f:
        writer = Writer(f)
        schemas = {
            name: writer.register_msgdef(name, text) for name, text in msgdefs.MSGDEFS.items()
        }
        writer.add_metadata(
            "recording_info",
            {
                "vehicle_id": cfg.vehicle_id,
                "location": cfg.location,
                "start_time": cfg.start_time.isoformat(),
                "generator": "drivelake.synth",
                "seed": str(cfg.seed),
            },
        )
        for log_ns, header_ns, stream, t, seq in events:
            writer.write_message(
                topic=stream.topic,
                schema=schemas[stream.schema_name],
                message=factory.build(stream, t, header_ns),
                log_time=log_ns,
                publish_time=header_ns,
                sequence=seq,
            )
            written[stream.topic] += 1
        writer.finish()

    return GenerationSummary(
        path=path,
        start_ns=start_ns,
        duration_s=cfg.duration_s,
        messages_per_topic=dict(written),
        dropped_per_topic=dict(dropped),
    )
