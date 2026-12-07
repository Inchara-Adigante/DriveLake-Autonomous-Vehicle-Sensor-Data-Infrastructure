import json

from drivelake.cli import main


def test_generate_inspect_and_ingest(tmp_path, capsys):
    log = tmp_path / "raw" / "drive.mcap"
    assert main(["generate-sample", "--out", str(log), "--duration", "1",
                 "--lidar-points", "128"]) == 0  # fmt: skip
    assert "Wrote" in capsys.readouterr().out

    assert main(["inspect", str(log)]) == 0
    out = capsys.readouterr().out
    assert "/sensors/lidar/top/points" in out and "lidar" in out

    assert main(["inspect", str(log), "--json"]) == 0
    data = json.loads(capsys.readouterr().out)
    assert data["topics"]["/sensors/imu"]["table"] == "imu"

    assert main(["ingest", str(tmp_path / "raw"), "--out", str(tmp_path / "out"), "--json"]) == 0
    [result] = json.loads(capsys.readouterr().out)
    assert result["rows_per_table"]["imu"] > 0
    assert (tmp_path / "out" / "lidar").is_dir()


def test_ingest_reports_failures_and_keeps_going(tmp_path, capsys):
    bad = tmp_path / "bad.mcap"
    bad.write_bytes(b"not an mcap file")
    assert main(["ingest", str(bad), "--out", str(tmp_path / "out")]) == 1
    assert "FAILED" in capsys.readouterr().err


def test_ingest_with_no_inputs_fails(tmp_path, capsys):
    assert main(["ingest", str(tmp_path), "--out", str(tmp_path / "out")]) == 1
