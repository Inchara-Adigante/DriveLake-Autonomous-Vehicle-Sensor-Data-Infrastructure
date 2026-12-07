import io

from PIL import Image

from drivelake.ingest.decoders import decoder_for
from drivelake.ingest.decoders.camera import image_size
from drivelake.ingest.reader import McapLogReader


def _encode(fmt: str, size=(40, 30)) -> bytes:
    buf = io.BytesIO()
    Image.new("RGB", size, (10, 20, 30)).save(buf, format=fmt)
    return buf.getvalue()


def test_image_size_reads_jpeg_header():
    assert image_size(_encode("JPEG", (40, 30))) == (40, 30)


def test_image_size_reads_png_header():
    assert image_size(_encode("PNG", (17, 9))) == (17, 9)


def test_image_size_returns_none_for_unknown_bytes():
    assert image_size(b"not an image") is None


def test_camera_rows_from_drive_log(drive_log, small_config):
    path, _ = drive_log
    msg = next(McapLogReader(path).iter_messages(topics=["/sensors/camera/front/compressed"]))
    [row] = decoder_for("camera")(msg, "rec-1")
    assert row["format"] == "jpeg"
    assert (row["width"], row["height"]) == small_config.image_size
    assert row["size_bytes"] == len(row["image"]) > 0
    assert row["sensor_id"] == "CAM_FRONT"
