import pytest

from drivelake.synth import GenerationConfig, generate_drive_log


@pytest.fixture(scope="session")
def small_config() -> GenerationConfig:
    """A short, light drive log so the test suite stays fast."""
    return GenerationConfig(duration_s=3.0, lidar_points=512, image_size=(64, 36), seed=11)


@pytest.fixture(scope="session")
def drive_log(tmp_path_factory, small_config):
    """Path and generation summary of a synthetic drive log shared by tests."""
    path = tmp_path_factory.mktemp("logs") / "drive.mcap"
    summary = generate_drive_log(path, small_config)
    return path, summary
