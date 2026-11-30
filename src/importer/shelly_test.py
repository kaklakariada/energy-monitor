import datetime
from pathlib import Path

import pytest
import requests

from importer.config_model import DeviceConfig
from importer.shelly import MissingRange, Shelly, _find_gap, _split_range


def _dt(hours: int) -> datetime.datetime:
    return datetime.datetime(2026, 1, 1, tzinfo=datetime.timezone.utc) + datetime.timedelta(hours=hours)


def test_split_range():
    windows = list(_split_range(_dt(0), _dt(30), datetime.timedelta(hours=12)))
    assert windows == [(_dt(0), _dt(12)), (_dt(12), _dt(24)), (_dt(24), _dt(30))]


def test_split_range_empty():
    assert not list(_split_range(_dt(0), _dt(0), datetime.timedelta(hours=12)))


class _FakeResponse:
    def __init__(self, content: bytes):
        self.content = content

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        pass


def _shelly() -> Shelly:
    return Shelly(DeviceConfig(name="dev", ip="1.2.3.4"))


def test_download_csv_data_merges_chunks(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    # window boundary row (ts=180) is returned by both chunks
    chunks = [b"timestamp,x\n60,a\n120,b\n180,c\n", b"timestamp,x\n180,c\n240,d\n"]
    monkeypatch.setattr("importer.shelly.CSV_CHUNK_SIZE", datetime.timedelta(hours=1))
    shelly = _shelly()
    calls = []

    def fake_response(start, end):
        calls.append((start, end))
        return _FakeResponse(chunks[len(calls) - 1])

    monkeypatch.setattr(shelly, "_get_data_response", fake_response)
    target = tmp_path / "dev" / "out.csv"
    result = shelly.download_csv_data(target, timestamp=_dt(0), end_timestamp=_dt(2))
    assert target.read_text() == "timestamp,x\n60,a\n120,b\n180,c\n240,d\n"
    assert not target.with_name("out.csv.part").exists()
    assert result.size == len(target.read_bytes())
    assert len(calls) == 2


def test_download_csv_data_retries(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr("importer.shelly.CSV_RETRY_DELAY_SECONDS", 0)
    shelly = _shelly()
    attempts = []

    def fake_response(_start, _end):
        attempts.append(1)
        if len(attempts) < 3:
            raise requests.ConnectionError("reset")
        return _FakeResponse(b"timestamp,x\n60,a\n")

    monkeypatch.setattr(shelly, "_get_data_response", fake_response)
    target = tmp_path / "out.csv"
    shelly.download_csv_data(target, timestamp=_dt(0), end_timestamp=_dt(1))
    assert len(attempts) == 3
    assert target.read_text() == "timestamp,x\n60,a\n"


def test_download_csv_data_failure_keeps_no_final_file(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr("importer.shelly.CSV_RETRY_DELAY_SECONDS", 0)
    shelly = _shelly()

    def fake_response(_start, _end):
        raise requests.ConnectionError("reset")

    monkeypatch.setattr(shelly, "_get_data_response", fake_response)
    target = tmp_path / "out.csv"
    with pytest.raises(requests.ConnectionError):
        shelly.download_csv_data(target, timestamp=_dt(0), end_timestamp=_dt(1))
    assert not target.exists()


def test_find_gap_none():
    assert _find_gap(1000, 1060) is None


def test_find_gap():
    assert _find_gap(1000, 1240) == MissingRange(first=1060, last=1180, record_count=3)


def test_download_csv_data_reports_missing_minute(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog):
    shelly = _shelly()
    monkeypatch.setattr(
        shelly, "_get_data_response", lambda _s, _e: _FakeResponse(b"timestamp,x\n60,a\n120,b\n240,c\n")
    )
    target = tmp_path / "out.csv"
    with caplog.at_level("WARNING"):
        result = shelly.download_csv_data(target, timestamp=_dt(0), end_timestamp=_dt(1))
    assert target.read_text() == "timestamp,x\n60,a\n120,b\n240,c\n"
    assert not target.with_name("out.csv.part").exists()
    assert result.missing_ranges == [MissingRange(first=180, last=180, record_count=1)]
    assert "missing 1 minute records in 1 gaps" in caplog.text


def test_download_csv_data_reports_missing_minute_across_chunks(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr("importer.shelly.CSV_CHUNK_SIZE", datetime.timedelta(hours=1))
    chunks = [b"timestamp,x\n60,a\n120,b\n", b"timestamp,x\n240,c\n"]
    shelly = _shelly()
    calls = []

    def fake_response(_s, _e):
        calls.append(1)
        return _FakeResponse(chunks[len(calls) - 1])

    monkeypatch.setattr(shelly, "_get_data_response", fake_response)
    result = shelly.download_csv_data(tmp_path / "out.csv", timestamp=_dt(0), end_timestamp=_dt(2))
    assert result.missing_ranges == [MissingRange(first=180, last=180, record_count=1)]


def test_download_csv_data_header_only_chunk(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr("importer.shelly.CSV_CHUNK_SIZE", datetime.timedelta(hours=1))
    chunks = [b"timestamp,x\n", b"timestamp,x\n60,a\n"]
    shelly = _shelly()
    calls = []

    def fake_response(_s, _e):
        calls.append(1)
        return _FakeResponse(chunks[len(calls) - 1])

    monkeypatch.setattr(shelly, "_get_data_response", fake_response)
    target = tmp_path / "out.csv"
    shelly.download_csv_data(target, timestamp=_dt(0), end_timestamp=_dt(2))
    assert target.read_text() == "timestamp,x\n60,a\n"
