import csv
import datetime
import json
import logging
import threading
import time
import traceback
from pathlib import Path
from typing import Any, BinaryIO, Callable, Generator, Iterable, NamedTuple, Optional

import requests
import tqdm
from websockets.sync.client import connect as connect_websocket
from websockets.sync.connection import Connection

from importer.config_model import DeviceConfig
from importer.logger import MAIN_LOGGER
from importer.model import (
    ALL_FIELD_NAMES,
    CsvRow,
    DeviceInfo,
    EnergyMeterData,
    EnergyMeterRecords,
    EnergyMeterStatus,
    EnergyMeterStatusRaw,
    NotifyStatusEvent,
    ShellyStatus,
    SystemStatus,
)

logger = MAIN_LOGGER.getChild("shelly")

# The device resets the connection after ~60s. At ~22 KiB/s a 12h window takes ~11s.
CSV_CHUNK_SIZE = datetime.timedelta(hours=12)
CSV_CHUNK_ATTEMPTS = 3
RECORD_INTERVAL_SECONDS = 60
CSV_RETRY_DELAY_SECONDS = 2
# Maximum age of data stored on the device
MAX_DATA_AGE = datetime.timedelta(days=60, hours=12)


class RpcError(Exception):
    pass


NotificationCallback = Callable[["Shelly", NotifyStatusEvent], None]


class MissingRange(NamedTuple):
    """Missing minute records: first and last missing timestamp (Unix seconds, inclusive) and the number of records."""

    first: int
    last: int
    record_count: int

    def __str__(self) -> str:
        first = datetime.datetime.fromtimestamp(self.first, tz=datetime.timezone.utc).isoformat()
        last = datetime.datetime.fromtimestamp(self.last, tz=datetime.timezone.utc).isoformat()
        return f"{first} - {last} ({self.record_count} records)"


class MissingDataError(Exception):
    """Downloaded CSV data does not contain a record for every minute."""

    def __init__(self, device_name: str, gaps: list[MissingRange]) -> None:
        total = sum(gap.record_count for gap in gaps)
        shown = "; ".join(str(gap) for gap in gaps[:5])
        more = f"; ... and {len(gaps) - 5} more gaps" if len(gaps) > 5 else ""
        super().__init__(f"{device_name}: {total} missing minute records in {len(gaps)} gaps: {shown}{more}")
        self.device_name = device_name
        self.gaps = gaps


class CsvDownloadResult(NamedTuple):
    device_name: str
    target_file: Path
    size: int
    duration: datetime.timedelta


class Shelly:
    ip: str
    name: str
    device_info: Optional[DeviceInfo]

    def __init__(self, config: DeviceConfig) -> None:
        self.ip = config.ip
        self.name = config.name
        self.device_info = None
        logger.debug(f"Connected to '{self.name}' at {self.ip}")

    def get_device_info(self) -> DeviceInfo:
        if self.device_info is None:
            data = self._rpc_call("Shelly.GetDeviceInfo", {"ident": True})
            self.device_info = DeviceInfo.from_dict(data)
        return self.device_info

    @property
    def device_name(self):
        return self.name

    @property
    def device_id(self):
        return self.get_device_info().id

    @property
    def rpc_url(self):
        return f"http://{self.ip}/rpc"

    def get_status(self) -> ShellyStatus:
        data = self._rpc_call("Shelly.GetStatus", {})
        return ShellyStatus.from_dict(self.get_device_info(), data)

    def get_system_status(self) -> SystemStatus:
        data = self._rpc_call("Sys.GetStatus", {})
        return SystemStatus.from_dict(data)

    def get_emdata_status(self) -> EnergyMeterData:
        data = self._rpc_call("EMData.GetStatus", {"id": 0})
        return EnergyMeterData.from_dict(self.get_device_info(), data)

    def get_em_status(self) -> EnergyMeterStatus:
        data = self._rpc_call("EM.GetStatus", {"id": 0})
        raw_data = EnergyMeterStatusRaw.from_dict(data)
        return EnergyMeterStatus.from_raw(raw_data)

    def get_emdata_records(self, timestamp: int = 0) -> EnergyMeterRecords:
        data = self._rpc_call("EMData.GetRecords", {"id": 0, "ts": timestamp})
        return EnergyMeterRecords.from_dict(data)

    def get_data(
        self, timestamp: datetime.datetime, end_timestamp: Optional[datetime.datetime] = None
    ) -> Generator[CsvRow, None, None]:
        """Get energy meter data from Shelly.

        Args:
            timestamp (datetime.datetime): Timestamp of the first record.
                Any record with data having timestamp between ts and end_ts will be retrieved.
            end_timestamp (datetime.datetime, optional): Timestamp of the last record to get (if available).
                If response is too big, it will be chunked. Default is to get all available records without limit.
        Returns:
            Generator[str, None, None]: Generator of CSV rows.
        """
        response = self._get_data_response(timestamp, end_timestamp)
        reader = csv.DictReader(response.iter_lines(decode_unicode=True))
        assert reader.fieldnames is not None
        assert set(reader.fieldnames) == ALL_FIELD_NAMES
        rows = (CsvRow.from_dict(row) for row in reader)
        return rows

    def download_csv_data(
        self,
        target_file: Path,
        timestamp: Optional[datetime.datetime],
        end_timestamp: Optional[datetime.datetime] = None,
    ) -> CsvDownloadResult:
        """Download CSV data in chunks and write it to `target_file`.

        The device closes the connection after about 60 seconds, so a single request for a large time range fails.
        The range is therefore split into windows of `CSV_CHUNK_SIZE`, each downloaded with retries.
        The data is written to a temporary `.part` file which is renamed after a successful download.
        """
        end_timestamp = end_timestamp or datetime.datetime.now(tz=datetime.timezone.utc)
        timestamp = timestamp or (end_timestamp - MAX_DATA_AGE)
        _create_dir(target_file.parent)
        start_time = datetime.datetime.now(tz=datetime.timezone.utc)
        part_file = target_file.with_name(target_file.name + ".part")
        logger.debug(f"Writing CSV data to {part_file}...")
        try:
            writer = self._download_windows(part_file, _split_range(timestamp, end_timestamp, CSV_CHUNK_SIZE))
            if writer.gaps:
                raise MissingDataError(self.name, writer.gaps)
            part_file.replace(target_file)
        except BaseException:
            logger.error(f"Download to {target_file} failed, keeping partial data in {part_file}")
            raise
        duration = datetime.datetime.now(tz=datetime.timezone.utc) - start_time
        logger.debug(f"Wrote {writer.size} bytes of CSV data to {target_file} in {duration}")
        return CsvDownloadResult(target_file=target_file, size=writer.size, duration=duration, device_name=self.name)

    def _download_windows(
        self, file_path: Path, windows: Iterable[tuple[datetime.datetime, datetime.datetime]]
    ) -> "_CsvChunkWriter":
        """Download each time window and append it to `file_path`, showing progress per window."""
        windows = list(windows)
        with open(file_path, "wb") as file, tqdm.tqdm(total=len(windows), unit="part", desc=file_path.stem) as progress:
            writer = _CsvChunkWriter(file)
            for window_start, window_end in windows:
                writer.add_chunk(self._download_chunk_with_retry(window_start, window_end))
                progress.update(1)
        return writer

    def _download_chunk_with_retry(self, start: datetime.datetime, end: datetime.datetime) -> list[bytes]:
        for attempt in range(1, CSV_CHUNK_ATTEMPTS + 1):
            try:
                with self._get_data_response(start, end) as response:
                    lines: list[bytes] = response.content.splitlines()
                    return lines
            except requests.RequestException as e:
                if attempt == CSV_CHUNK_ATTEMPTS:
                    raise
                logger.warning(
                    f"{self.name}: chunk {start} - {end} failed (attempt {attempt}/{CSV_CHUNK_ATTEMPTS}): {e}"
                )
                time.sleep(CSV_RETRY_DELAY_SECONDS * attempt)
        raise AssertionError("unreachable")

    def _get_data_response(self, timestamp: Optional[datetime.datetime], end_timestamp: Optional[datetime.datetime]):
        url = f"http://{self.ip}/emdata/0/data.csv?add_keys=true"
        if timestamp:
            url += f"&ts={timestamp.timestamp()}"
        if end_timestamp:
            url += f"&end_ts={end_timestamp.timestamp()}"
        response = requests.get(url, stream=True, timeout=(3, 30))
        response.raise_for_status()
        return response

    def _rpc_call(self, method: str, params: dict[str, Any]):
        data = json.dumps({"id": 1, "method": method, "params": params})
        logger.debug(f"Sending POST with data {data} to {self.rpc_url}")
        response = requests.post(self.rpc_url, data=data, headers={"Content-Type": "application/json"}, timeout=10)
        response.raise_for_status()
        json_data = response.json()
        if "error" in json_data:
            raise RpcError(f"Error in response: {json_data['error']}")
        return json_data["result"]

    def subscribe(self, callback: NotificationCallback) -> "NotificationSubscription":
        subscription = NotificationSubscription(self, callback)
        subscription.subscribe()
        return subscription

    def __str__(self):
        return f"Shelly {self.name} at {self.ip}"


RECEIVE_TIMEOUT = datetime.timedelta(seconds=5)


class NotificationSubscription:
    _logger: logging.Logger
    _shelly: Shelly
    _callback: NotificationCallback
    _client_id: str
    _running: bool
    _thread: threading.Thread

    def __init__(self, shelly: Shelly, callback: NotificationCallback) -> None:
        self._shelly = shelly
        self._callback = callback
        self._client_id = f"client-{self._shelly.name}"
        self._logger = logger.getChild(f"ws-{self._client_id}")

    def subscribe(self):
        callback = self._handle_exception(self._subscribe_thread)
        self._thread = threading.Thread(target=callback, name=f"subscription-{self._client_id}")
        self._running = True
        self._thread.start()

    def _handle_exception(self, func: Callable[[], None]) -> Callable[[], None]:
        def callback():
            try:
                func()
            except Exception as e:  # pylint: disable=broad-exception-caught
                self._logger.error(f"Error processing subscription: {e}")
                traceback.print_exception(e)

        return callback

    def _subscribe_thread(self):
        ws_url = f"ws://{self._shelly.ip}/rpc"
        self._logger.debug(f"Connecting to {ws_url} as client {self._client_id}...")
        with connect_websocket(ws_url) as websocket:
            websocket.send('{"id": 1, "src": "' + self._client_id + '"}')
            while self._running:
                self._receive_loop(websocket)
        self._logger.info(f"Stopped thread {self._client_id} / device {self._shelly.device_name}")

    def _receive_loop(self, websocket: Connection) -> None:
        try:
            response = websocket.recv(RECEIVE_TIMEOUT.total_seconds())
        except TimeoutError:
            return
        data = json.loads(response)
        try:
            self._process_data(data)
        except Exception as e:  # pylint: disable=broad-exception-caught
            self._logger.error(f"Error processing data {data}: {e}")
            traceback.print_exception(e)

    def _process_data(self, data: dict[str, Any]):
        method = data["method"]
        if method == "NotifyEvent":
            self._logger.debug(f"Ignoring NotifyEvent {data}")
        elif method == "NotifyStatus":
            if "em:0" in data["params"]:
                status = NotifyStatusEvent.from_dict(data)
                self._callback(self._shelly, status)
            else:
                self._logger.debug(f"Ignoring NotifyStatus event with missing 'em:0' param: {data}")
        else:
            raise RpcError(f"Unexpected event method {method} in data {data}")

    def request_stop(self):
        self._running = False
        self._logger.info(f"Sent stop signal to thread {self._client_id} / device {self._shelly.device_name}...")

    def join_thread(self):
        self._logger.info(
            f"Waiting for thread {self._client_id} / device {self._shelly.device_name} to stop (timeout: {RECEIVE_TIMEOUT})..."
        )
        self._thread.join()

    def __enter__(self) -> "NotificationSubscription":
        return self

    def __exit__(self, _exc_type: Any, _exc_value: Any, _traceback: Any) -> None:
        self.request_stop()
        self.join_thread()


def _split_range(
    start: datetime.datetime, end: datetime.datetime, step: datetime.timedelta
) -> Generator[tuple[datetime.datetime, datetime.datetime], None, None]:
    current = start
    while current < end:
        window_end = min(current + step, end)
        yield current, window_end
        current = window_end


class _CsvChunkWriter:
    """Merges downloaded CSV chunks into one file and records missing minute records.

    The header is written once, rows at chunk boundaries that were already written are skipped.
    """

    def __init__(self, file: BinaryIO) -> None:
        self._file = file
        self._last_timestamp: Optional[int] = None
        self._header_written = False
        self._timestamp_index = 0
        self.size = 0
        self.gaps: list[MissingRange] = []

    def add_chunk(self, lines: list[bytes]) -> None:
        if not lines:
            return
        header, rows = lines[0], lines[1:]
        if not self._header_written:
            self._header_written = True
            self._timestamp_index = header.decode().split(",").index("timestamp")
            self._write(header)
        for row in rows:
            self._add_row(row)

    def _add_row(self, row: bytes) -> None:
        row_timestamp = int(row.split(b",")[self._timestamp_index])
        if self._last_timestamp is not None:
            if row_timestamp <= self._last_timestamp:
                return  # overlap between two chunks
            gap = _find_gap(self._last_timestamp, row_timestamp)
            if gap is not None:
                self.gaps.append(gap)
        self._last_timestamp = row_timestamp
        self._write(row)

    def _write(self, line: bytes) -> None:
        self.size += self._file.write(line + b"\n")


def _find_gap(previous: int, current: int) -> Optional[MissingRange]:
    """Return the missing minute records between two consecutive timestamps, or None if there are none."""
    if current - previous <= RECORD_INTERVAL_SECONDS:
        return None
    first = previous + RECORD_INTERVAL_SECONDS
    last = current - RECORD_INTERVAL_SECONDS
    return MissingRange(first=first, last=last, record_count=(last - first) // RECORD_INTERVAL_SECONDS + 1)


def _create_dir(path: Path) -> None:
    if not path.exists():
        path.mkdir(parents=True)
