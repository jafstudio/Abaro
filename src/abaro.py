from __future__ import annotations

import argparse
import builtins
import bisect
import collections
import contextlib
import copy
import csv
import datetime
import decimal
import functools
import glob
import gzip
import hashlib
import heapq
import hmac
import importlib
import io
import itertools
import json
import logging
import math
import os
import platform
import queue
import random
import re
import resource
import select
import shutil
import signal
import socket
import ssl
import struct
import sys
import tempfile
import threading
import time
import traceback
import types
import uuid
import weakref
import zlib

__version__ = "1.1.0"

__all__ = [
    "AbaroError", "AbaroConfigurationError", "AbaroContextError", "AbaroSessionError",
    "AbaroJobError", "AbaroJobCancelledError", "AbaroTaskError", "AbaroSerializationError",
    "AbaroFunctionTransportError", "AbaroNetworkError", "AbaroProtocolError", "AbaroAuthenticationError",
    "AbaroTimeoutError", "AbaroWorkerLostError", "AbaroShuffleError", "AbaroShuffleFetchError",
    "AbaroStorageError", "AbaroSchemaError", "AbaroTypeError", "AbaroAnalysisError", "AbaroParseError",
    "AbaroPlanError", "AbaroSQLError", "AbaroUnsupportedError", "AbaroStreamingError", "AbaroNoSuchElementError",
    "AbaroConf", "AbaroSession", "AbaroContext", "AbaroRDD", "AbaroSerializer", "AbaroFunctionSerializer",
    "AbaroStorageLevel", "AbaroBroadcast", "AbaroAccumulator", "AbaroLongAccumulator", "AbaroDoubleAccumulator",
    "AbaroCollectionAccumulator", "AbaroPartitioner", "AbaroHashPartitioner", "AbaroRangePartitioner",
    "AbaroCustomPartitioner", "AbaroCoordinator", "AbaroWorker",
    "AbaroDataFrame", "AbaroColumn", "AbaroRow", "AbaroSchema", "AbaroStructType", "AbaroField",
    "AbaroArrayType", "AbaroMapType", "AbaroByteType", "AbaroShortType", "AbaroIntegerType", "AbaroLongType",
    "AbaroFloatType", "AbaroDoubleType", "AbaroDecimalType", "AbaroStringType", "AbaroBooleanType",
    "AbaroDateType", "AbaroTimestampType", "AbaroNullType",
    "AbaroFunctions", "functions", "F", "AbaroGroupedData", "AbaroDataFrameNaFunctions",
    "AbaroSQLContext", "AbaroCatalog", "AbaroUDFRegistration", "AbaroReader", "AbaroWriter",
    "AbaroStreamingContext", "AbaroDStream", "AbaroStreamingQuery", "AbaroStreamingQueryManager", "AbaroStreamReader",
    "AbaroMonitor", "AbaroStatusTracker",
]

_ABARO_LOG = logging.getLogger("abaro")
if not _ABARO_LOG.handlers:
    _ABARO_LOG.addHandler(logging.NullHandler())


class AbaroError(Exception):
    def __init__(self, message: str):
        super().__init__(message)
        self.message = message


class AbaroConfigurationError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)

class AbaroSessionError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)

class AbaroContextError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)


class AbaroJobError(AbaroError):
    def __init__(self, message: str, job_id: int | None = None):
        super().__init__(message)
        self.jobId = job_id


class AbaroJobCancelledError(AbaroJobError):
    def __init__(self, message: str = "job cancelled", job_id: int | None = None):
        super().__init__(message, job_id)


class AbaroTaskError(AbaroError):
    def __init__(self, message: str, task_id: int | None = None, attempt: int = 0,
                 cause_type: str = "", traceback_text: str = ""):
        super().__init__(message)
        self.taskId = task_id
        self.attempt = attempt
        self.causeType = cause_type
        self.tracebackText = traceback_text

class AbaroSerializationError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)

class AbaroFunctionTransportError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)

class AbaroNetworkError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)

class AbaroProtocolError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)

class AbaroAuthenticationError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)

class AbaroTimeoutError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)

class AbaroWorkerLostError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)

class AbaroShuffleError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)


class AbaroShuffleFetchError(AbaroShuffleError):
    def __init__(self, message: str, shuffle_id: int = -1):
        super().__init__(message)
        self.shuffleId = shuffle_id

class AbaroStorageError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)

class AbaroSchemaError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)

class AbaroTypeError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)

class AbaroAnalysisError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)

class AbaroParseError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)

class AbaroPlanError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)

class AbaroSQLError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)

class AbaroUnsupportedError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)


class AbaroStreamingError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)


class AbaroNoSuchElementError(AbaroError):
    def __init__(self, message: str):
        super().__init__(message)


def _now_ms() -> int:
    return int(time.time() * 1000.0)


def _mono_ms() -> int:
    return int(time.monotonic() * 1000.0)


def _uuid_hex() -> str:
    return uuid.uuid4().hex


def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _md5_hex(data: bytes) -> str:
    return hashlib.md5(data).hexdigest()


def _atomic_write_bytes(path: str, data: bytes) -> None:
    directory = os.path.dirname(path)
    if directory:
        os.makedirs(directory, exist_ok=True)
    tmp_path = "{}.tmp-{}".format(path, _uuid_hex())
    try:
        with open(tmp_path, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, path)
    finally:
        if os.path.exists(tmp_path):
            with contextlib.suppress(OSError):
                os.unlink(tmp_path)


def _atomic_write_json(path: str, obj) -> None:
    _atomic_write_bytes(path, json.dumps(obj, separators=(",", ":")).encode("utf-8"))


def _human_bytes(count: float) -> str:
    value = float(count)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if value < 1024.0 or unit == "TiB":
            if unit == "B":
                return "{} {}".format(int(value), unit)
            return "{:.2f} {}".format(value, unit)
        value /= 1024.0
    return "{} TiB".format(value)


_DATETIME_PATTERN = re.compile(
    r"^(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?(Z|[+-]\d{2}:?\d{2})?$"
)
_DATE_PATTERN = re.compile(r"^(\d{4})-(\d{2})-(\d{2})$")
_TIME_PATTERN = re.compile(r"^(\d{2}):(\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?(Z|[+-]\d{2}:?\d{2})?$")


def _parse_iso_datetime(text: str) -> datetime.datetime | None:
    stripped = text.strip()
    match = _DATETIME_PATTERN.match(stripped)
    if not match:
        date_only = _parse_iso_date(stripped)
        if date_only is not None:
            return datetime.datetime(date_only.year, date_only.month, date_only.day)
        return None
    year, month, day = int(match.group(1)), int(match.group(2)), int(match.group(3))
    hour, minute = int(match.group(4)), int(match.group(5))
    second = int(match.group(6) or 0)
    fraction = match.group(7) or ""
    microsecond = int((fraction + "000000")[:6]) if fraction else 0
    tz_text = match.group(8)
    tzinfo = None
    try:
        if tz_text:
            if tz_text == "Z":
                tzinfo = datetime.timezone.utc
            else:
                sign = 1 if tz_text[0] == "+" else -1
                digits = tz_text[1:].replace(":", "")
                tzinfo = datetime.timezone(sign * datetime.timedelta(hours=int(digits[:2]), minutes=int(digits[2:])))
        return datetime.datetime(year, month, day, hour, minute, second, microsecond, tzinfo)
    except ValueError:
        return None


def _parse_iso_date(text: str) -> datetime.date | None:
    match = _DATE_PATTERN.match(text.strip())
    if not match:
        return None
    try:
        return datetime.date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
    except ValueError:
        return None


def _parse_iso_time(text: str) -> datetime.time | None:
    match = _TIME_PATTERN.match(text.strip())
    if not match:
        return None
    fraction = match.group(4) or ""
    microsecond = int((fraction + "000000")[:6]) if fraction else 0
    tz_text = match.group(5)
    tzinfo = None
    try:
        if tz_text:
            if tz_text == "Z":
                tzinfo = datetime.timezone.utc
            else:
                sign = 1 if tz_text[0] == "+" else -1
                digits = tz_text[1:].replace(":", "")
                tzinfo = datetime.timezone(sign * datetime.timedelta(hours=int(digits[:2]), minutes=int(digits[2:])))
        return datetime.time(int(match.group(1)), int(match.group(2)), int(match.group(3) or 0), microsecond, tzinfo)
    except ValueError:
        return None


def _read_mem_available_bytes() -> int | None:
    try:
        with open("/proc/meminfo", "r", encoding="ascii") as handle:
            for line in handle:
                if line.startswith("MemAvailable:"):
                    return int(line.split()[1]) * 1024
    except OSError:
        return None
    return None


def _cpu_slots() -> int:
    try:
        return max(1, len(os.sched_getaffinity(0)))
    except AttributeError:
        return max(1, os.cpu_count() or 1)


def _deep_size(obj, depth: int = 0) -> int:
    if depth > 4:
        return sys.getsizeof(obj)
    total = sys.getsizeof(obj)
    if isinstance(obj, (str, bytes, bytearray, int, float, bool, type(None), datetime.date, datetime.datetime)):
        return total
    if isinstance(obj, (list, tuple, set, frozenset)):
        for item in obj:
            total += _deep_size(item, depth + 1)
        return total
    if isinstance(obj, dict):
        for key, value in obj.items():
            total += _deep_size(key, depth + 1) + _deep_size(value, depth + 1)
        return total
    return total


def _format_exception(exc: BaseException) -> str:
    lines = traceback.format_exception(type(exc), exc, exc.__traceback__)
    return "".join(lines).rstrip()


def _to_bool(value, key: str) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value != 0
    if isinstance(value, str):
        lowered = value.strip().lower()
        if lowered in ("true", "1", "yes", "on"):
            return True
        if lowered in ("false", "0", "no", "off"):
            return False
    raise AbaroConfigurationError("value for {} must be boolean-like, got {!r}".format(key, value))


def _to_int(value, key: str) -> int:
    if isinstance(value, bool):
        raise AbaroConfigurationError("value for {} must be integer, got bool".format(key))
    if isinstance(value, int):
        return value
    if isinstance(value, str):
        try:
            return int(value.strip())
        except ValueError:
            raise AbaroConfigurationError("value for {} must be integer, got {!r}".format(key, value)) from None
    raise AbaroConfigurationError("value for {} must be integer, got {!r}".format(key, value))


def _to_float(value, key: str) -> float:
    if isinstance(value, bool):
        raise AbaroConfigurationError("value for {} must be numeric, got bool".format(key))
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            raise AbaroConfigurationError("value for {} must be numeric, got {!r}".format(key, value)) from None
    raise AbaroConfigurationError("value for {} must be numeric, got {!r}".format(key, value))


def _read_file_bytes(path: str) -> bytes:
    with open(path, "rb") as handle:
        return handle.read()


def _local_socket_ip() -> str:
    try:
        with contextlib.closing(socket.socket(socket.AF_INET, socket.SOCK_DGRAM)) as probe:
            probe.connect(("8.8.8.8", 80))
            return probe.getsockname()[0]
    except OSError:
        return "127.0.0.1"


def _module_state() -> dict:
    usage_self = resource.getrusage(resource.RUSAGE_SELF)
    usage_children = resource.getrusage(resource.RUSAGE_CHILDREN)
    return {
        "maxRssMB": round(usage_self.ru_maxrss / 1024.0, 1),
        "maxRssChildrenMB": round(usage_children.ru_maxrss / 1024.0, 1),
        "userCpuSeconds": round(usage_self.ru_utime, 3),
        "systemCpuSeconds": round(usage_self.ru_stime, 3),
    }
class AbaroConf:
    _KEY_SPECS = {
        "abaro.app.name": ("str", "Abaro"),
        "abaro.master": ("str", "local[*]"),
        "abaro.local.execution": ("str", "processes"),
        "abaro.default.parallelism": ("int", 0),
        "abaro.task.maxFailures": ("int", 4),
        "abaro.task.timeoutSeconds": ("float", 0.0),
        "abaro.task.stopCheckRecords": ("int", 512),
        "abaro.driver.maxResultSizeMB": ("int", 1024),
        "abaro.driver.maxBodySizeMB": ("int", 512),
        "abaro.rpc.maxMessageSizeMB": ("int", 256),
        "abaro.rpc.connectTimeoutSeconds": ("float", 10.0),
        "abaro.rpc.requestTimeoutSeconds": ("float", 180.0),
        "abaro.rpc.socketBacklog": ("int", 128),
        "abaro.cluster.token": ("str", ""),
        "abaro.cluster.requireAuth": ("bool", True),
        "abaro.cluster.address": ("str", ""),
        "abaro.cluster.sslCert": ("str", ""),
        "abaro.cluster.sslKey": ("str", ""),
        "abaro.cluster.sslCA": ("str", ""),
        "abaro.cluster.advertiseHost": ("str", ""),
        "abaro.coordinator.host": ("str", "0.0.0.0"),
        "abaro.coordinator.port": ("int", 7800),
        "abaro.coordinator.workerTimeoutSeconds": ("float", 30.0),
        "abaro.worker.id": ("str", ""),
        "abaro.worker.cores": ("int", 0),
        "abaro.worker.memoryMB": ("int", 0),
        "abaro.worker.dataPort": ("int", 0),
        "abaro.worker.spillDir": ("str", ""),
        "abaro.worker.heartbeatIntervalSeconds": ("float", 5.0),
        "abaro.worker.taskExecution": ("str", "processes"),
        "abaro.shuffle.compress": ("bool", True),
        "abaro.shuffle.compressLevel": ("int", 1),
        "abaro.shuffle.mapSideCombine": ("bool", True),
        "abaro.shuffle.combineFlushMB": ("float", 32.0),
        "abaro.shuffle.sortBufferMB": ("float", 64.0),
        "abaro.storage.memoryLimitMB": ("int", 0),
        "abaro.storage.diskLimitMB": ("int", 0),
        "abaro.sql.shufflePartitions": ("int", 0),
        "abaro.sql.autoBroadcastJoinThresholdMB": ("float", 10.0),
        "abaro.sql.caseSensitive": ("bool", False),
        "abaro.sql.strictTyping": ("bool", True),
        "abaro.read.inferLimitRows": ("int", 10000),
        "abaro.read.inferDates": ("bool", True),
        "abaro.write.driverCollect": ("bool", False),
        "abaro.broadcast.compress": ("bool", True),
        "abaro.eventLog.enabled": ("bool", False),
        "abaro.eventLog.path": ("str", ""),
        "abaro.streaming.batchIntervalSeconds": ("float", 1.0),
        "abaro.streaming.checkpointDir": ("str", ""),
        "abaro.streaming.checkpointIntervalBatches": ("int", 10),
        "abaro.streaming.maxBatchFailures": ("int", 2),
        "abaro.streaming.gracefulStopTimeoutSeconds": ("float", 30.0),
        "abaro.tmp.root": ("str", ""),
    }

    _CI_MAP = {key.lower(): key for key in _KEY_SPECS}

    def __init__(self, load_env: bool = True, values: dict | None = None):
        self._values = {}
        for key, (_, default) in self._KEY_SPECS.items():
            self._values[key] = default
        if values:
            for key, value in values.items():
                self.set(key, value)
        if load_env:
            self._load_env()

    def _load_env(self) -> None:
        prefix = "ABARO_"
        ci_map = AbaroConf._CI_MAP
        for name, raw in os.environ.items():
            if not name.startswith(prefix) or len(name) <= len(prefix):
                continue
            candidate = "abaro." + name[len(prefix):].lower().replace("_", ".")
            canonical = ci_map.get(candidate)
            if canonical is not None:
                self.set(canonical, raw)

    @classmethod
    def _normalize_key(cls, key: str) -> str:
        if not isinstance(key, str) or not key:
            raise AbaroConfigurationError("configuration key must be non-empty string")
        if key in cls._KEY_SPECS:
            return key
        lowered = key.lower()
        if lowered in cls._KEY_SPECS:
            return lowered
        if lowered in cls._CI_MAP:
            return cls._CI_MAP[lowered]
        if key.startswith("abaro.user."):
            return key
        raise AbaroConfigurationError(
            "unknown configuration key {}; available keys: {}".format(
                key, ", ".join(sorted(cls._KEY_SPECS))
            )
        )

    def set(self, key: str, value) -> "AbaroConf":
        key = self._normalize_key(key)
        if key.startswith("abaro.user."):
            self._values[key] = value if isinstance(value, str) else str(value)
            return self
        kind, _ = self._KEY_SPECS[key]
        if kind == "bool":
            self._values[key] = _to_bool(value, key)
        elif kind == "int":
            self._values[key] = _to_int(value, key)
        elif kind == "float":
            self._values[key] = _to_float(value, key)
        else:
            if isinstance(value, str):
                self._values[key] = value
            elif isinstance(value, (bool, int, float)):
                self._values[key] = str(value)
            else:
                raise AbaroConfigurationError("value for {} must be string, got {!r}".format(key, value))
        return self

    def get(self, key: str, default=None):
        key = self._normalize_key(key)
        if key in self._values:
            return self._values[key]
        if default is not None:
            return default
        raise AbaroConfigurationError("unknown configuration key {}".format(key))

    def getBool(self, key: str) -> bool:
        value = self.get(key)
        if isinstance(value, bool):
            return value
        return _to_bool(value, key)

    def getInt(self, key: str) -> int:
        value = self.get(key)
        if isinstance(value, int) and not isinstance(value, bool):
            return value
        return _to_int(value, key)

    def getFloat(self, key: str) -> float:
        value = self.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return float(value)
        return _to_float(value, key)

    def setAppName(self, name: str) -> "AbaroConf":
        return self.set("abaro.app.name", name)

    def setMaster(self, master: str) -> "AbaroConf":
        return self.set("abaro.master", master)

    def contains(self, key: str) -> bool:
        try:
            self._normalize_key(key)
        except AbaroConfigurationError:
            return False
        return self._normalize_key(key) in self._values

    def keys(self) -> list:
        return sorted(self._values.keys())

    def toDict(self) -> dict:
        return dict(self._values)

    def copy(self) -> "AbaroConf":
        return AbaroConf(load_env=False, values=self._values)
class AbaroSerializer:
    MAGIC = 0xA5
    VERSION = 1
    MAX_DEPTH = 64

    TAG_NULL = 0
    TAG_TRUE = 1
    TAG_FALSE = 2
    TAG_INT = 3
    TAG_FLOAT = 4
    TAG_STRING = 5
    TAG_BYTES = 6
    TAG_LIST = 7
    TAG_TUPLE = 8
    TAG_SET = 9
    TAG_FROZENSET = 10
    TAG_DICT = 11
    TAG_DATETIME = 12
    TAG_DATE = 13
    TAG_TIME = 14
    TAG_DECIMAL = 15
    TAG_BYTEARRAY = 16

    def __init__(self, max_depth: int = MAX_DEPTH):
        self.max_depth = max_depth

    def dumps(self, value) -> bytes:
        buffer = io.BytesIO()
        buffer.write(bytes((self.MAGIC, self.VERSION)))
        self._encode(buffer, value, 0)
        return buffer.getvalue()

    def loads(self, data):
        if not isinstance(data, (bytes, bytearray, memoryview)):
            raise AbaroSerializationError("serialized payload must be bytes, got {}".format(type(data).__name__))
        reader = _WireReader(bytes(data), self.max_depth)
        magic = reader.read_byte()
        version = reader.read_byte()
        if magic != self.MAGIC:
            raise AbaroSerializationError("invalid payload magic byte 0x{:02x}".format(magic))
        if version != self.VERSION:
            raise AbaroSerializationError("unsupported payload version {}".format(version))
        return reader.decode()

    def _encode(self, buffer: io.BytesIO, value, depth: int) -> None:
        if depth > self.max_depth:
            raise AbaroSerializationError("value nesting exceeds maximum depth {}".format(self.max_depth))
        tag = buffer.write
        if value is None:
            tag(bytes((self.TAG_NULL,)))
        elif value is True:
            tag(bytes((self.TAG_TRUE,)))
        elif value is False:
            tag(bytes((self.TAG_FALSE,)))
        elif isinstance(value, bool):
            tag(bytes((self.TAG_TRUE if value else self.TAG_FALSE,)))
        elif isinstance(value, int):
            tag(bytes((self.TAG_INT,)))
            self._write_varint(buffer, self._zigzag(value))
        elif isinstance(value, float):
            tag(bytes((self.TAG_FLOAT,)))
            buffer.write(struct.pack(">d", value))
        elif isinstance(value, str):
            encoded = value.encode("utf-8", "strict")
            tag(bytes((self.TAG_STRING,)))
            self._write_varint(buffer, len(encoded))
            buffer.write(encoded)
        elif isinstance(value, bytes):
            tag(bytes((self.TAG_BYTES,)))
            self._write_varint(buffer, len(value))
            buffer.write(value)
        elif isinstance(value, bytearray):
            tag(bytes((self.TAG_BYTEARRAY,)))
            self._write_varint(buffer, len(value))
            buffer.write(bytes(value))
        elif isinstance(value, datetime.datetime):
            tag(bytes((self.TAG_DATETIME,)))
            encoded = value.isoformat().encode("ascii", "strict")
            self._write_varint(buffer, len(encoded))
            buffer.write(encoded)
        elif isinstance(value, datetime.date):
            tag(bytes((self.TAG_DATE,)))
            encoded = value.isoformat().encode("ascii", "strict")
            self._write_varint(buffer, len(encoded))
            buffer.write(encoded)
        elif isinstance(value, datetime.time):
            tag(bytes((self.TAG_TIME,)))
            encoded = value.isoformat().encode("ascii", "strict")
            self._write_varint(buffer, len(encoded))
            buffer.write(encoded)
        elif isinstance(value, decimal.Decimal):
            tag(bytes((self.TAG_DECIMAL,)))
            encoded = str(value).encode("ascii", "strict")
            self._write_varint(buffer, len(encoded))
            buffer.write(encoded)
        elif isinstance(value, list):
            tag(bytes((self.TAG_LIST,)))
            self._write_varint(buffer, len(value))
            for item in value:
                self._encode(buffer, item, depth + 1)
        elif isinstance(value, tuple):
            tag(bytes((self.TAG_TUPLE,)))
            self._write_varint(buffer, len(value))
            for item in value:
                self._encode(buffer, item, depth + 1)
        elif isinstance(value, set):
            tag(bytes((self.TAG_SET,)))
            items = sorted(value, key=lambda item: repr(item)) if self._try_sort(value) else list(value)
            self._write_varint(buffer, len(items))
            for item in items:
                self._encode(buffer, item, depth + 1)
        elif isinstance(value, frozenset):
            tag(bytes((self.TAG_FROZENSET,)))
            items = sorted(value, key=lambda item: repr(item)) if self._try_sort(value) else list(value)
            self._write_varint(buffer, len(items))
            for item in items:
                self._encode(buffer, item, depth + 1)
        elif isinstance(value, dict):
            tag(bytes((self.TAG_DICT,)))
            self._write_varint(buffer, len(value))
            try:
                items = list(value.items())
            except RuntimeError:
                items = list(value.items())
            for key, item in items:
                self._encode(buffer, key, depth + 1)
                self._encode(buffer, item, depth + 1)
        else:
            raise AbaroSerializationError(
                "value of type {} is not serializable by the Abaro wire format; supported types: "
                "None, bool, int, float, str, bytes, bytearray, list, tuple, set, frozenset, dict, "
                "datetime, date, time, Decimal".format(type(value).__name__)
            )

    @staticmethod
    def _try_sort(value) -> bool:
        try:
            sorted(value, key=lambda item: repr(item))
            return True
        except TypeError:
            return False

    @staticmethod
    def _zigzag(value: int) -> int:
        if value >= 0:
            return value << 1
        return ((-value) << 1) - 1

    @staticmethod
    def _unzigzag(value: int) -> int:
        if value & 1 == 0:
            return value >> 1
        return -((value >> 1) + 1)

    def _write_varint(self, buffer: io.BytesIO, value: int) -> None:
        if value < 0:
            raise AbaroSerializationError("varint encoding requires non-negative integer")
        while True:
            byte = value & 0x7F
            value >>= 7
            if value:
                buffer.write(bytes((byte | 0x80,)))
            else:
                buffer.write(bytes((byte,)))
                return


class _WireReader:
    def __init__(self, data: bytes, max_depth: int):
        self._data = data
        self._pos = 0
        self._max_depth = max_depth

    def remaining(self) -> int:
        return len(self._data) - self._pos

    def read_byte(self) -> int:
        if self.remaining() < 1:
            raise AbaroSerializationError("truncated payload while reading header")
        value = self._data[self._pos]
        self._pos += 1
        return value

    def read_exact(self, count: int) -> bytes:
        if count < 0 or self.remaining() < count:
            raise AbaroSerializationError(
                "truncated payload: requested {} bytes, {} available".format(count, self.remaining())
            )
        chunk = self._data[self._pos:self._pos + count]
        self._pos += count
        return chunk

    def read_varint(self) -> int:
        result = 0
        shift = 0
        while True:
            byte = self.read_byte()
            result |= (byte & 0x7F) << shift
            if not byte & 0x80:
                return result
            shift += 7
            if shift > 1024:
                raise AbaroSerializationError("varint payload exceeds 1024 bits")

    def decode(self, depth: int = 0):
        if depth > self._max_depth:
            raise AbaroSerializationError("value nesting exceeds maximum depth {}".format(self._max_depth))
        wire = AbaroSerializer
        tag = self.read_byte()
        if tag == wire.TAG_NULL:
            return None
        if tag == wire.TAG_TRUE:
            return True
        if tag == wire.TAG_FALSE:
            return False
        if tag == wire.TAG_INT:
            return wire._unzigzag(self.read_varint())
        if tag == wire.TAG_FLOAT:
            return struct.unpack(">d", self.read_exact(8))[0]
        if tag == wire.TAG_STRING:
            length = self.read_varint()
            raw = self.read_exact(length)
            try:
                return raw.decode("utf-8", "strict")
            except UnicodeDecodeError as exc:
                raise AbaroSerializationError("invalid UTF-8 string in payload: {}".format(exc)) from None
        if tag == wire.TAG_BYTES:
            length = self.read_varint()
            return self.read_exact(length)
        if tag == wire.TAG_BYTEARRAY:
            length = self.read_varint()
            return bytearray(self.read_exact(length))
        if tag == wire.TAG_DATETIME:
            length = self.read_varint()
            text = self.read_exact(length).decode("ascii", "strict")
            value = _parse_iso_datetime(text)
            if value is None:
                raise AbaroSerializationError("malformed datetime {} in payload".format(text))
            return value
        if tag == wire.TAG_DATE:
            length = self.read_varint()
            text = self.read_exact(length).decode("ascii", "strict")
            value = _parse_iso_date(text)
            if value is None:
                raise AbaroSerializationError("malformed date {} in payload".format(text))
            return value
        if tag == wire.TAG_TIME:
            length = self.read_varint()
            text = self.read_exact(length).decode("ascii", "strict")
            value = _parse_iso_time(text)
            if value is None:
                raise AbaroSerializationError("malformed time {} in payload".format(text))
            return value
        if tag == wire.TAG_DECIMAL:
            length = self.read_varint()
            text = self.read_exact(length).decode("ascii", "strict")
            try:
                return decimal.Decimal(text)
            except decimal.InvalidOperation:
                raise AbaroSerializationError("malformed decimal {} in payload".format(text)) from None
        if tag == wire.TAG_LIST:
            count = self._checked_count(self.read_varint())
            return [self.decode(depth + 1) for _ in range(count)]
        if tag == wire.TAG_TUPLE:
            count = self._checked_count(self.read_varint())
            return tuple(self.decode(depth + 1) for _ in range(count))
        if tag == wire.TAG_SET:
            count = self._checked_count(self.read_varint())
            return {self.decode(depth + 1) for _ in range(count)}
        if tag == wire.TAG_FROZENSET:
            count = self._checked_count(self.read_varint())
            return frozenset(self.decode(depth + 1) for _ in range(count))
        if tag == wire.TAG_DICT:
            count = self._checked_count(self.read_varint())
            return {self.decode(depth + 1): self.decode(depth + 1) for _ in range(count)}
        raise AbaroSerializationError("unknown payload tag 0x{:02x}".format(tag))

    def _checked_count(self, count: int) -> int:
        if count > self.remaining():
            raise AbaroSerializationError(
                "declared container length {} exceeds remaining payload bytes {}".format(count, self.remaining())
            )
        return count


_WIRE = AbaroSerializer()


def _stable_hash_int(value) -> int:
    digest = hashlib.blake2b(_WIRE.dumps(value), digest_size=8).digest()
    return struct.unpack(">q", digest)[0]
import marshal


class _FunctionEncodeState(threading.local):
    def __init__(self):
        self.scope = None


_FUNCTION_ENCODE_STATE = _FunctionEncodeState()

_TRANSPORT_RESOLVERS: dict = {}


class AbaroFunctionEncodeScope:
    def __init__(self):
        self.broadcast_ids = set()

    def __enter__(self):
        self._previous = _FUNCTION_ENCODE_STATE.scope
        _FUNCTION_ENCODE_STATE.scope = self
        return self

    def __exit__(self, exc_type, exc, traceback_text):
        _FUNCTION_ENCODE_STATE.scope = self._previous
        return False

    @property
    def broadcastIds(self) -> set:
        return self.broadcast_ids


def _record_broadcast_reference(identifier) -> None:
    scope = _FUNCTION_ENCODE_STATE.scope
    if scope is not None:
        scope.broadcast_ids.add(identifier)


_WIRE_VALUE_TYPES = (
    type(None), bool, int, float, str, bytes, bytearray, list, tuple, set, frozenset, dict,
    datetime.datetime, datetime.date, datetime.time, decimal.Decimal,
)


class AbaroFunctionSerializer:
    FORMAT_NAME = "abaro-function"
    VERSION = 1
    MAX_SLOTS = 512

    def encode_function(self, func) -> bytes:
        if isinstance(func, (staticmethod, classmethod)):
            func = func.__func__
        if not isinstance(func, types.FunctionType):
            raise AbaroFunctionTransportError(
                "expected a plain Python function or lambda to transport; got {}. "
                "Bound methods, partials and C functions must be wrapped in a plain function.".format(
                    _type_name(func)
                )
            )
        slots: list = []
        index: dict = {}
        root = self._encode_function(func, slots, index)
        if root["kind"] == "ref":
            root_slot = root["slot"]
        else:
            root_slot = 0
        wrapper = {"format": self.FORMAT_NAME, "version": self.VERSION, "root": root_slot, "slots": slots}
        try:
            return _WIRE.dumps(wrapper)
        except AbaroSerializationError as exc:
            raise AbaroFunctionTransportError(
                "function {} cannot be transported because a captured value is not serializable: {}".format(
                    getattr(func, "__name__", "<lambda>"), exc
                )
            ) from None

    def decode_function(self, data) -> types.FunctionType:
        if not isinstance(data, (bytes, bytearray)):
            raise AbaroFunctionTransportError("function payload must be bytes")
        wrapper = _WIRE.loads(bytes(data))
        if not isinstance(wrapper, dict) or wrapper.get("format") != self.FORMAT_NAME:
            raise AbaroFunctionTransportError("payload is not an Abaro function bundle")
        if wrapper.get("version") != self.VERSION:
            raise AbaroFunctionTransportError(
                "unsupported function bundle version {}".format(wrapper.get("version"))
            )
        slots = wrapper.get("slots")
        if not isinstance(slots, list) or len(slots) > self.MAX_SLOTS:
            raise AbaroFunctionTransportError("malformed function bundle slot table")
        resolved: list = [None] * len(slots)
        return self._build_slot(wrapper.get("root", 0), slots, resolved)

    def _encode_function(self, func, slots: list, index: dict) -> dict:
        key = id(func)
        if key in index:
            return {"kind": "ref", "slot": index[key]}
        slot = len(slots)
        if slot >= self.MAX_SLOTS:
            raise AbaroFunctionTransportError("function transport exceeded {} nested functions".format(self.MAX_SLOTS))
        slots.append(None)
        index[key] = slot
        try:
            code_bytes = marshal.dumps(func.__code__)
        except (ValueError, TypeError, marshal.error):
            raise AbaroFunctionTransportError(
                "code object of function {} cannot be marshaled".format(getattr(func, "__name__", "<lambda>"))
            ) from None
        global_names: set = set()
        self._collect_global_names(func.__code__, global_names)
        globals_spec = {}
        for name in sorted(global_names):
            if name in func.__globals__:
                globals_spec[name] = self._encode_value(func.__globals__[name], slots, index)
            elif hasattr(builtins, name):
                continue
            else:
                globals_spec[name] = {"kind": "missing", "name": name}
        closure_specs = []
        if func.__closure__:
            for cell in func.__closure__:
                closure_specs.append(self._encode_value(cell.cell_contents, slots, index))
        defaults_specs = None
        if func.__defaults__:
            defaults_specs = [self._encode_value(value, slots, index) for value in func.__defaults__]
        kwdefaults_specs = None
        if func.__kwdefaults__:
            kwdefaults_specs = {
                key: self._encode_value(value, slots, index) for key, value in func.__kwdefaults__.items()
            }
        spec = {
            "kind": "function",
            "name": func.__name__,
            "qualname": getattr(func, "__qualname__", func.__name__),
            "module": func.__module__ or "abaro-transport",
            "code": code_bytes,
            "globals": globals_spec,
            "closure": closure_specs,
            "defaults": defaults_specs,
            "kwdefaults": kwdefaults_specs,
        }
        slots[slot] = spec
        return {"kind": "ref", "slot": slot}

    def _encode_value(self, value, slots: list, index: dict) -> dict:
        marker = getattr(value, "_abaro_transport_marker", None)
        if callable(marker):
            spec = value._abaro_transport_marker()
            if isinstance(spec, dict) and "kind" in spec:
                if spec.get("kind") == "broadcast":
                    _record_broadcast_reference(spec.get("id"))
                return spec
        if isinstance(value, (staticmethod, classmethod)):
            return self._encode_function(value.__func__, slots, index)
        if isinstance(value, types.FunctionType):
            return self._encode_function(value, slots, index)
        if isinstance(value, types.ModuleType):
            return {"kind": "module", "name": value.__name__}
        if isinstance(value, types.BuiltinFunctionType):
            return {"kind": "builtin", "name": value.__name__}
        if isinstance(value, type):
            module_name = value.__module__
            if module_name in (None, "__main__"):
                raise AbaroFunctionTransportError(
                    "class {} is defined in {} and cannot be transported by name; "
                    "move it into an importable module available on every worker".format(
                        value.__name__, module_name or "__main__"
                    )
                )
            return {"kind": "class", "module": module_name, "qualname": value.__qualname__}
        if isinstance(value, types.MethodType):
            raise AbaroFunctionTransportError(
                "bound method {} cannot be transported; wrap it in a plain function that calls it".format(
                    _type_name(value)
                )
            )
        if value is _WIRE or value is _FUNCS:
            return {"kind": "module_global", "module": "abaro",
                    "name": "_WIRE" if value is _WIRE else "_FUNCS"}
        if isinstance(value, re.Pattern):
            return {"kind": "pattern", "source": value.pattern, "flags": value.flags}
        if isinstance(value, AbaroStructType):
            return {"kind": "data_type", "payload": value._jsonValue()}
        if isinstance(value, AbaroType):
            return {"kind": "data_type", "payload": value._jsonValue()}
        if isinstance(value, AbaroField):
            return {"kind": "field", "payload": value._jsonValue()}
        if isinstance(value, AbaroStorageLevel):
            return {"kind": "storage_level", "name": value.name}
        if isinstance(value, (list, tuple)):
            try:
                _WIRE.dumps(value)
                return {"kind": "value", "data": value}
            except AbaroSerializationError:
                items = [self._encode_value(item, slots, index) for item in value]
                return {"kind": "container", "isTuple": isinstance(value, tuple), "items": items}
        if isinstance(value, _WIRE_VALUE_TYPES):
            return {"kind": "value", "data": value}
        raise AbaroFunctionTransportError(
            "captured value of type {} is not transportable; supported: plain functions, modules, "
            "classes from importable modules, and wire-serializable values".format(_type_name(value))
        )

    def _collect_global_names(self, code, names: set) -> None:
        for name in code.co_names:
            names.add(name)
        for const in code.co_consts:
            if isinstance(const, types.CodeType):
                self._collect_global_names(const, names)

    def _build_slot(self, slot_index, slots: list, resolved: list):
        if not isinstance(slot_index, int) or slot_index < 0 or slot_index >= len(slots):
            raise AbaroFunctionTransportError("function bundle references invalid slot {}".format(slot_index))
        current = resolved[slot_index]
        if isinstance(current, _SlotPlaceholder):
            raise AbaroFunctionTransportError("circular reference while rebuilding function")
        if current is not None:
            return current
        spec = slots[slot_index]
        if not isinstance(spec, dict) or spec.get("kind") != "function":
            raise AbaroFunctionTransportError("function bundle slot {} is malformed".format(slot_index))
        resolved[slot_index] = _SlotPlaceholder()
        try:
            code = marshal.loads(spec["code"])
        except (ValueError, TypeError, EOFError, marshal.error):
            raise AbaroFunctionTransportError("function bundle slot {} has corrupt code bytes".format(slot_index)) from None
        if not isinstance(code, types.CodeType):
            raise AbaroFunctionTransportError("function bundle slot {} did not decode to a code object".format(slot_index))
        name = spec.get("name") or "<transported>"
        globals_dict = {"__name__": spec.get("module") or "abaro-transport", "__builtins__": builtins}
        closure_cells = [types.CellType(None) for _ in spec.get("closure") or []]
        defaults = None
        defaults_spec = spec.get("defaults")
        if defaults_spec:
            defaults = tuple(self._build_value(item, slots, resolved) for item in defaults_spec)
        function = types.FunctionType(code, globals_dict, name, defaults, tuple(closure_cells))
        with contextlib.suppress(AttributeError, TypeError):
            function.__qualname__ = spec.get("qualname") or name
        resolved[slot_index] = function
        for global_name, global_spec in (spec.get("globals") or {}).items():
            if global_spec.get("kind") == "missing":
                continue
            globals_dict[global_name] = self._build_value(global_spec, slots, resolved)
        kwdefaults_spec = spec.get("kwdefaults")
        if kwdefaults_spec:
            function.__kwdefaults__ = {
                key: self._build_value(value_spec, slots, resolved) for key, value_spec in kwdefaults_spec.items()
            }
        closure_spec = spec.get("closure") or []
        for cell, cell_spec in zip(closure_cells, closure_spec):
            cell.cell_contents = self._build_value(cell_spec, slots, resolved)
        return function

    def _build_value(self, spec, slots: list, resolved):
        if not isinstance(spec, dict) or "kind" not in spec:
            raise AbaroFunctionTransportError("malformed value spec in function bundle")
        kind = spec["kind"]
        if kind == "value":
            return spec.get("data")
        if kind == "pattern":
            return re.compile(spec.get("source"), spec.get("flags") or 0)
        if kind == "data_type":
            return AbaroType._fromJsonValue(spec.get("payload") or {})
        if kind == "field":
            return AbaroField._fromJsonValue(spec.get("payload") or {})
        if kind == "storage_level":
            return AbaroStorageLevel.parse(spec.get("name") or "MEMORY_AND_DISK")
        if kind == "container":
            items = [self._build_value(item, slots, resolved) for item in spec.get("items", [])]
            if spec.get("isTuple"):
                return tuple(items)
            return items
        if kind == "ref":
            return self._build_slot(spec["slot"], slots, resolved)
        if kind == "module":
            module_name = spec.get("name")
            try:
                return importlib.import_module(module_name)
            except ImportError:
                raise AbaroFunctionTransportError(
                    "module {} referenced by transported function is not installed in this process".format(module_name)
                ) from None
        if kind == "class":
            module_name = spec.get("module")
            qualname = spec.get("qualname")
            target = None
            found = False
            if module_name and module_name != __name__:
                try:
                    carrier = importlib.import_module(module_name)
                    target = carrier
                    for part in qualname.split("."):
                        target = getattr(target, part)
                    found = True
                except (ImportError, AttributeError):
                    found = False
            if not found:
                try:
                    carrier = sys.modules[__name__]
                    target = carrier
                    for part in qualname.split("."):
                        target = getattr(target, part)
                    found = True
                except AttributeError:
                    found = False
            if not found:
                raise AbaroFunctionTransportError(
                    "class {}.{} referenced by transported function is not importable in this process".format(
                        module_name, qualname
                    )
                )
            return target
        if kind == "builtin":
            builtin_name = spec.get("name")
            target = getattr(builtins, builtin_name, None)
            if target is None:
                raise AbaroFunctionTransportError("builtin {} is not available".format(builtin_name))
            return target
        if kind in ("broadcast", "accumulator"):
            resolver = _TRANSPORT_RESOLVERS.get(kind)
            if resolver is None:
                raise AbaroFunctionTransportError(
                    "{} reference cannot be resolved in this process; it is only available inside "
                    "Abaro executors and workers".format(kind)
                )
            return resolver(spec)
        if kind == "module_global":
            try:
                carrier = importlib.import_module(spec.get("module") or "abaro")
            except ImportError:
                raise AbaroFunctionTransportError(
                    "module {} is not available in this process".format(spec.get("module"))
                ) from None
            target = getattr(carrier, spec.get("name"), _MISSING_SENTINEL)
            if target is _MISSING_SENTINEL:
                raise AbaroFunctionTransportError(
                    "global {}.{} referenced by transported function is not defined".format(
                        spec.get("module"), spec.get("name")
                    )
                )
            return target
        if kind == "missing":
            raise NameError(spec.get("name") or "<missing global>")
        raise AbaroFunctionTransportError("unknown value spec kind {}".format(kind))


class _SlotPlaceholder:
    def __repr__(self) -> str:
        return "slot-placeholder-under-construction"


_FUNCS = AbaroFunctionSerializer()


def _type_name(value) -> str:
    kind = type(value)
    module = kind.__module__
    if module in ("builtins", "__builtin__"):
        return kind.__name__
    return "{}.{}".format(module, kind.__name__)


def _transport_broadcast_resolver_factory(registry_lookup):
    def resolver(spec):
        identifier = spec.get("id")
        value = registry_lookup(identifier)
        if value is _MISSING_SENTINEL:
            raise AbaroFunctionTransportError(
                "broadcast {} has not been distributed to this executor".format(identifier)
            )
        return value
    return resolver


_MISSING_SENTINEL = object()
class AbaroPartitioner:
    def __init__(self, num_partitions: int):
        if not isinstance(num_partitions, int) or num_partitions < 1:
            raise AbaroError("partitioner requires a positive integer partition count, got {!r}".format(num_partitions))
        self.numPartitions = num_partitions

    def partition(self, key) -> int:
        raise AbaroUnsupportedError("AbaroPartitioner.partition must be implemented by subclasses")

    def __call__(self, key) -> int:
        return self.partition(key)

    def _transport_spec(self) -> dict:
        raise AbaroUnsupportedError(
            "partitioner {} does not support transport; wrap it with AbaroCustomPartitioner".format(
                type(self).__name__
            )
        )

    @classmethod
    def _from_transport_spec(cls, spec: dict):
        kind = spec.get("kind")
        if kind == "hash":
            return AbaroHashPartitioner(spec["numPartitions"])
        if kind == "range":
            return AbaroRangePartitioner(spec["numPartitions"], spec["boundaries"], spec.get("descending", False))
        if kind == "custom":
            return AbaroCustomPartitioner(_FUNCS.decode_function(spec["function"]), spec["numPartitions"])
        raise AbaroShuffleError("unknown partitioner transport spec kind {}".format(kind))


class AbaroHashPartitioner(AbaroPartitioner):
    def partition(self, key) -> int:
        return _stable_hash_int(key) % self.numPartitions

    def _transport_spec(self) -> dict:
        return {"kind": "hash", "numPartitions": self.numPartitions}


class AbaroRangePartitioner(AbaroPartitioner):
    def __init__(self, num_partitions: int, boundaries: list, descending: bool = False):
        super().__init__(num_partitions)
        self.boundaries = list(boundaries)
        self.descending = bool(descending)
        if self.boundaries:
            try:
                sorted(self.boundaries)
            except TypeError:
                raise AbaroError("range partitioner boundaries are not mutually comparable") from None

    def partition(self, key) -> int:
        if not self.boundaries:
            return 0
        position = bisect.bisect_right(self.boundaries, key)
        if self.descending:
            position = self.numPartitions - 1 - position
        return max(0, min(self.numPartitions - 1, position))

    def _transport_spec(self) -> dict:
        return {"kind": "range", "numPartitions": self.numPartitions, "boundaries": self.boundaries,
                "descending": self.descending}


class AbaroCustomPartitioner(AbaroPartitioner):
    def __init__(self, function, num_partitions: int):
        super().__init__(num_partitions)
        if not callable(function):
            raise AbaroError("custom partitioner requires a callable accepting a key")
        self._function = function

    def partition(self, key) -> int:
        result = self._function(key)
        if not isinstance(result, int) or isinstance(result, bool):
            raise AbaroTypeError(
                "custom partitioner function must return an int partition index, got {}".format(_type_name(result))
            )
        if not 0 <= result < self.numPartitions:
            raise AbaroError(
                "custom partitioner returned index {} outside range [0, {})".format(result, self.numPartitions)
            )
        return result

    def _transport_spec(self) -> dict:
        return {"kind": "custom", "numPartitions": self.numPartitions, "function": _FUNCS.encode_function(self._function)}


def _sample_range_boundaries(samples: list, num_partitions: int) -> list:
    if num_partitions <= 1:
        return []
    ordered = sorted(samples)
    if not ordered:
        return []
    boundaries = []
    for position in range(1, num_partitions):
        target = position * len(ordered) // num_partitions
        if target >= len(ordered):
            break
        candidate = ordered[target]
        if not boundaries or boundary_less(boundaries[-1], candidate):
            boundaries.append(candidate)
    return boundaries


def boundary_less(first, second) -> bool:
    try:
        return first < second
    except TypeError:
        return False
_BLOCK_MAGIC = b"ABLK"
_BLOCK_VERSION = 1
_BLOCK_CHUNK_BYTES = 262144


class AbaroBlockWriter:
    def __init__(self, path: str, compressed: bool = True, kv_mode: bool = False, level: int = 1):
        directory = os.path.dirname(path)
        if directory:
            os.makedirs(directory, exist_ok=True)
        self.path = path
        self.records = 0
        self.closed = False
        self.uncompressedBytes = 0
        self._file = open(path, "wb")
        flags = (1 if compressed else 0) | (2 if kv_mode else 0)
        self._header = _BLOCK_MAGIC + bytes((_BLOCK_VERSION, flags))
        self._file.write(self._header)
        self._crc = zlib.crc32(self._header)
        self._compressor = zlib.compressobj(level) if compressed else None

    def append(self, record) -> None:
        payload = _WIRE.dumps(record)
        chunk = struct.pack(">I", len(payload)) + payload
        self._write(chunk)
        self.records += 1
        self.uncompressedBytes += len(payload)

    def appendMany(self, records) -> None:
        for record in records:
            self.append(record)

    def _write(self, chunk: bytes) -> None:
        if self._compressor is not None:
            chunk = self._compressor.compress(chunk)
        self._crc = zlib.crc32(chunk, self._crc)
        self._file.write(chunk)

    def close(self) -> dict:
        if self.closed:
            return self.stats()
        self.closed = True
        if self._compressor is not None:
            tail = self._compressor.flush()
            self._crc = zlib.crc32(tail, self._crc)
            self._file.write(tail)
        self._file.write(struct.pack(">I", self._crc & 0xFFFFFFFF))
        self._file.flush()
        self._file.close()
        return self.stats()

    def stats(self) -> dict:
        try:
            size = os.path.getsize(self.path)
        except OSError:
            size = 0
        return {"path": self.path, "records": self.records, "bytes": size, "uncompressedBytes": self.uncompressedBytes}

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback_text):
        if exc_type is None:
            self.close()
        else:
            with contextlib.suppress(Exception):
                self._file.close()
            self.closed = True
        return False


def _parse_block_records(buffer: bytearray):
    position = 0
    total = len(buffer)
    while position + 4 <= total:
        length = struct.unpack_from(">I", buffer, position)[0]
        if length == 0 or length > (1 << 31):
            raise AbaroStorageError("block file contains invalid record length {}".format(length))
        end = position + 4 + length
        if end > total:
            break
        payload = bytes(buffer[position + 4:end])
        position = end
        yield _WIRE.loads(payload)
    if position:
        del buffer[:position]


def _validate_block_header(header: bytes, path: str):
    if len(header) != 6 or header[:4] != _BLOCK_MAGIC:
        raise AbaroStorageError("file {} is not an Abaro block".format(path))
    if header[4] != _BLOCK_VERSION:
        raise AbaroStorageError("block {} has unsupported version {}".format(path, header[4]))
    return header[5]


def iter_block_file(path: str):
    size = os.path.getsize(path)
    if size < 10:
        raise AbaroStorageError("block file {} is truncated".format(path))
    with open(path, "rb") as handle:
        header = handle.read(6)
        flags = _validate_block_header(header, path)
        compressed = bool(flags & 1)
        stream_budget = size - 6 - 4
        crc = zlib.crc32(header)
        decompressor = zlib.decompressobj() if compressed else None
        buffer = bytearray()
        consumed = 0
        while consumed < stream_budget:
            want = min(_BLOCK_CHUNK_BYTES, stream_budget - consumed)
            chunk = handle.read(want)
            if not chunk:
                break
            consumed += len(chunk)
            crc = zlib.crc32(chunk, crc)
            data = decompressor.decompress(chunk) if decompressor is not None else chunk
            if data:
                buffer.extend(data)
                yield from _parse_block_records(buffer)
        if consumed != stream_budget:
            raise AbaroStorageError("block file {} ended unexpectedly".format(path))
        if decompressor is not None:
            tail = decompressor.flush()
            if tail:
                buffer.extend(tail)
            if decompressor.unused_data:
                raise AbaroStorageError("block file {} has trailing garbage".format(path))
        if buffer:
            yield from _parse_block_records(buffer)
        trailer = handle.read(4)
        if len(trailer) != 4 or struct.unpack(">I", trailer)[0] != (crc & 0xFFFFFFFF):
            raise AbaroStorageError("block file {} failed integrity check".format(path))


def iter_block_bytes(data: bytes, source: str = "memory"):
    if len(data) < 10:
        raise AbaroStorageError("block payload from {} is truncated".format(source))
    header = bytes(data[:6])
    flags = _validate_block_header(header, source)
    compressed = bool(flags & 1)
    stream = bytes(data[6:-4])
    crc = zlib.crc32(header)
    decompressor = zlib.decompressobj() if compressed else None
    buffer = bytearray()
    offset = 0
    while offset < len(stream):
        chunk = stream[offset:offset + _BLOCK_CHUNK_BYTES]
        offset += len(chunk)
        crc = zlib.crc32(chunk, crc)
        decoded = decompressor.decompress(chunk) if decompressor is not None else chunk
        if decoded:
            buffer.extend(decoded)
            yield from _parse_block_records(buffer)
    if decompressor is not None:
        tail = decompressor.flush()
        if tail:
            buffer.extend(tail)
        yield from _parse_block_records(buffer)
    if struct.unpack(">I", bytes(data[-4:]))[0] != (crc & 0xFFFFFFFF):
        raise AbaroStorageError("block payload from {} failed integrity check".format(source))


class AbaroExternalSorter:
    def __init__(self, spill_dir: str, buffer_bytes: int, compressed: bool = True,
                 aux_fn=None, key_fn=None):
        self.spill_dir = spill_dir
        self.buffer_bytes = max(1024, buffer_bytes)
        self.compressed = compressed
        self.aux_fn = aux_fn
        self.key_fn = key_fn
        self._runs: list = []
        self._pairs: list = []
        self._pairs_bytes = 0
        self.spilled = 0

    def _aux_of(self, item):
        if self.aux_fn is None:
            return item
        return self.aux_fn(item)

    def _key_of(self, aux):
        if self.key_fn is None:
            return aux
        return self.key_fn(aux)

    def sorted(self, iterable, reverse: bool = False):
        def _iterate():
            try:
                for item in iterable:
                    aux = self._aux_of(item)
                    pair = (aux, item)
                    self._pairs.append(pair)
                    self._pairs_bytes += _deep_size(pair) + 64
                    if self._pairs_bytes >= self.buffer_bytes:
                        self._spill(reverse)
                if not self._runs:
                    ordered = sorted(self._pairs, key=lambda pair: self._key_of(pair[0]), reverse=reverse)
                    for pair in ordered:
                        yield pair[1]
                    return
                if self._pairs:
                    self._spill(reverse)
                merged = heapq.merge(
                    *[self._run_iter(run) for run in self._runs],
                    key=lambda pair: self._key_of(pair[0]),
                    reverse=reverse,
                )
                for pair in merged:
                    yield pair[1]
            finally:
                self.cleanup()
        return _iterate()

    def _run_iter(self, run_path: str):
        yield from iter_block_file(run_path)

    def _spill(self, reverse: bool) -> None:
        if not self._pairs:
            return
        ordered = sorted(self._pairs, key=lambda pair: self._key_of(pair[0]), reverse=reverse)
        os.makedirs(self.spill_dir, exist_ok=True)
        run_path = os.path.join(self.spill_dir, "sortrun-{}.ablk".format(_uuid_hex()))
        with AbaroBlockWriter(run_path, compressed=self.compressed) as writer:
            writer.appendMany(ordered)
        self.spilled += len(ordered)
        self._pairs = []
        self._pairs_bytes = 0
        self._runs.append(run_path)

    def cleanup(self) -> None:
        for run_path in self._runs:
            with contextlib.suppress(OSError):
                os.unlink(run_path)
        self._runs = []
        self._pairs = []
        self._pairs_bytes = 0


class AbaroExternalGrouper:
    def __init__(self, spill_dir: str, buffer_bytes: int, compressed: bool = True, merge_values=None):
        self.spill_dir = spill_dir
        self.buffer_bytes = max(1024, buffer_bytes)
        self.compressed = compressed
        self.merge_values = merge_values
        self._groups: dict = {}
        self._groups_bytes = 0
        self._runs: list = []
        self.spilled = 0

    def add(self, key, value) -> None:
        existing = self._groups.get(key, _MISSING_SENTINEL)
        if existing is _MISSING_SENTINEL:
            self._groups[key] = [value] if self.merge_values is None else value
            self._groups_bytes += _deep_size(key) + 64
        elif self.merge_values is None:
            existing.append(value)
        else:
            self._groups[key] = self.merge_values(existing, value)
        self._groups_bytes += _deep_size(value) + 32
        if self._groups_bytes >= self.buffer_bytes:
            self._spill()

    def _spill(self) -> None:
        if not self._groups:
            return
        try:
            ordered = sorted(self._groups.items(), key=lambda pair: pair[0])
        except TypeError:
            raise AbaroError(
                "grouping keys are not mutually comparable; external grouping requires sortable keys"
            ) from None
        os.makedirs(self.spill_dir, exist_ok=True)
        run_path = os.path.join(self.spill_dir, "grouprun-{}.ablk".format(_uuid_hex()))
        with AbaroBlockWriter(run_path, compressed=self.compressed) as writer:
            for key, state in ordered:
                writer.append((key, state))
        self.spilled += len(ordered)
        self._groups = {}
        self._groups_bytes = 0
        self._runs.append(run_path)

    def result(self):
        try:
            if not self._runs:
                yield from list(self._groups.items())
                return
            if self._groups:
                self._spill()
            merged = heapq.merge(*[iter_block_file(run) for run in self._runs], key=lambda pair: pair[0])
            for key, group in itertools.groupby(merged, key=lambda pair: pair[0]):
                states = [state for _, state in group]
                if self.merge_values is None:
                    yield key, list(itertools.chain.from_iterable(states))
                else:
                    final = states[0]
                    for state in states[1:]:
                        final = self.merge_values(final, state)
                    yield key, final
        finally:
            self.cleanup()

    def cleanup(self) -> None:
        for run_path in self._runs:
            with contextlib.suppress(OSError):
                os.unlink(run_path)
        self._runs = []
        self._groups = {}
        self._groups_bytes = 0
class AbaroTaskContext:
    def __init__(self, job_id, stage_id, stage_attempt, task_id, attempt, partition_index,
                 properties: dict, environment, stop_event=None):
        self._jobId = job_id
        self._stageId = stage_id
        self._stageAttempt = stage_attempt
        self._taskId = task_id
        self._attempt = attempt
        self._partitionIndex = partition_index
        self._properties = dict(properties or {})
        self._environment = environment
        self._stop_event = stop_event
        self._input_specs: list = []

    def set_input_specs(self, specs: list) -> None:
        self._input_specs = list(specs or [])

    def jobId(self) -> int:
        return self._jobId

    def stageId(self) -> int:
        return self._stageId

    def stageAttemptNumber(self) -> int:
        return self._stageAttempt

    def taskId(self) -> int:
        return self._taskId

    def attemptNumber(self) -> int:
        return self._attempt

    def partitionId(self) -> int:
        return self._partitionIndex

    def properties(self) -> dict:
        return dict(self._properties)

    def getLocalProperty(self, key: str):
        return self._properties.get(key)

    def isStopped(self) -> bool:
        return self._stop_event is not None and self._stop_event.is_set()

    def readInputBlocks(self):
        if not self._input_specs:
            return iter(())
        return itertools.chain.from_iterable(self._iter_spec(spec) for spec in self._input_specs)

    def _iter_spec(self, spec: dict):
        kind = spec.get("kind")
        if kind == "memory":
            values = spec.get("values")
            yield from values
            return
        if kind == "file":
            path = spec.get("path")
            counter = _RecordCounter()
            for record in iter_block_file(path):
                counter.count += 1
                yield record
            self._environment.records_read += counter.count
            self._environment.bytes_read += _safe_size(path)
            return
        if kind == "bytes":
            counter = _RecordCounter()
            for record in iter_block_bytes(spec.get("data"), source="attached-block"):
                counter.count += 1
                yield record
            self._environment.records_read += counter.count
            return
        if kind == "remote":
            fetcher = self._environment.fetcher_factory
            if fetcher is None:
                raise AbaroShuffleFetchError(
                    "task requires remote block {}:{} but this executor has no network fetcher".format(
                        spec.get("host"), spec.get("port")
                    )
                )
            data = fetcher(spec.get("host"), spec.get("port"), spec.get("path"))
            self._environment.bytes_read += len(data)
            counter = _RecordCounter()
            for record in iter_block_bytes(data, source="remote-block"):
                counter.count += 1
                yield record
            self._environment.records_read += counter.count
            return
        raise AbaroShuffleError("unknown input block spec kind {!r}".format(kind))

    @property
    def spillDir(self) -> str:
        return self._environment.spill_dir

    @property
    def shuffleDir(self) -> str:
        return self._environment.shuffle_dir

    @property
    def cacheDir(self) -> str:
        return self._environment.cache_dir

    @property
    def _env(self):
        return self._environment


class _RecordCounter:
    def __init__(self):
        self.count = 0


def _safe_size(path: str) -> int:
    try:
        return os.path.getsize(path)
    except OSError:
        return 0


class AbaroExecutionEnvironment:
    def __init__(self, shuffle_dir: str, cache_dir: str, spill_dir: str,
                 fetcher_factory=None, compress: bool = True, compress_level: int = 1,
                 combine_flush_bytes: int = 32 * 1024 * 1024,
                 block_chunk_bytes: int = 96 * 1024 * 1024,
                 stop_check_records: int = 512,
                 label: str = "local"):
        self.shuffle_dir = shuffle_dir
        self.cache_dir = cache_dir
        self.spill_dir = spill_dir
        self.fetcher_factory = fetcher_factory
        self.compress = compress
        self.compress_level = compress_level
        self.combine_flush_bytes = combine_flush_bytes
        self.block_chunk_bytes = block_chunk_bytes
        self.stop_check_records = stop_check_records
        self.label = label
        self.records_read = 0
        self.bytes_read = 0
        self.records_written = 0
        self.bytes_written = 0


class _TaskAccumulatorState(threading.local):
    def __init__(self):
        self.buffer = None


_TASK_ACCUMULATOR_STATE = _TaskAccumulatorState()


@contextlib.contextmanager
def _task_accumulator_scope():
    previous = _TASK_ACCUMULATOR_STATE.buffer
    buffer: dict = {}
    _TASK_ACCUMULATOR_STATE.buffer = buffer
    try:
        yield buffer
    finally:
        _TASK_ACCUMULATOR_STATE.buffer = previous


def _task_accumulator_add(identifier, value) -> bool:
    buffer = _TASK_ACCUMULATOR_STATE.buffer
    if buffer is None:
        return False
    buffer.setdefault(identifier, []).append(value)
    return True


class AbaroTaskExecutionResult:
    def __init__(self, task_id, attempt, partition_index):
        self.ok = False
        self.taskId = task_id
        self.attempt = attempt
        self.partitionIndex = partition_index
        self.value = None
        self.cacheData = None
        self.blockReports: list = []
        self.cacheReports: list = []
        self.accumulatorUpdates: list = []
        self.metrics: dict = {}
        self.error: dict | None = None

    def to_payload(self) -> dict:
        return {
            "ok": self.ok, "taskId": self.taskId, "attempt": self.attempt,
            "partitionIndex": self.partitionIndex, "value": self.value, "cacheData": self.cacheData,
            "blockReports": self.blockReports, "cacheReports": self.cacheReports,
            "accumulatorUpdates": self.accumulatorUpdates, "metrics": self.metrics, "error": self.error,
        }

    @classmethod
    def from_payload(cls, payload: dict) -> "AbaroTaskExecutionResult":
        result = cls(payload.get("taskId"), payload.get("attempt"), payload.get("partitionIndex"))
        result.ok = bool(payload.get("ok"))
        result.value = payload.get("value")
        result.cacheData = payload.get("cacheData")
        result.blockReports = payload.get("blockReports") or []
        result.cacheReports = payload.get("cacheReports") or []
        result.accumulatorUpdates = payload.get("accumulatorUpdates") or []
        result.metrics = payload.get("metrics") or {}
        result.error = payload.get("error")
        return result


def _error_kind(exc: BaseException) -> str:
    if isinstance(exc, AbaroShuffleFetchError):
        return "shuffle_fetch"
    if isinstance(exc, AbaroStorageError):
        return "block_corrupt"
    if isinstance(exc, AbaroTimeoutError):
        return "timeout"
    return type(exc).__name__


def _iter_guard(iterator, ctx: AbaroTaskContext, every: int = 512):
    count = 0
    for item in iterator:
        yield item
        count += 1
        if count >= every:
            count = 0
            if ctx.isStopped():
                raise AbaroTaskError("task {} was cancelled while running".format(ctx.taskId()))


def _cached_tee(records, path: str, env: AbaroExecutionEnvironment, report: dict, collector: list | None):
    writer = AbaroBlockWriter(path, compressed=env.compress, kv_mode=False, level=env.compress_level)
    try:
        for record in records:
            writer.append(record)
            env.records_written += 1
            if collector is not None:
                collector.append(record)
            yield record
    finally:
        stats = writer.close()
        report["path"] = stats["path"]
        report["records"] = stats["records"]
        report["bytes"] = stats["bytes"]
        env.bytes_written += stats["bytes"]


def _shuffle_block_path(shuffle_dir: str, shuffle_id: int, map_partition: int, reduce_partition: int, chunk: int, attempt: int) -> str:
    return os.path.join(shuffle_dir, "s{}_m{}_r{}_a{}_c{}.ablk".format(shuffle_id, map_partition, reduce_partition, attempt, chunk))


def _shuffle_manifest_path(shuffle_dir: str, shuffle_id: int, map_partition: int, attempt: int) -> str:
    return os.path.join(shuffle_dir, "s{}_m{}_a{}.manifest.json".format(shuffle_id, map_partition, attempt))


def _cache_block_path(cache_dir: str, rdd_id: int, partition: int, attempt: int) -> str:
    return os.path.join(cache_dir, "r{}_p{}_a{}.ablk".format(rdd_id, partition, attempt))


class _PairSplitter:
    def __init__(self, source_name: str):
        self._source_name = source_name

    def split(self, item):
        if isinstance(item, tuple) and len(item) == 2:
            return item[0], item[1]
        raise AbaroTypeError(
            "{} requires elements to be (key, value) pairs; got element of type {}".format(
                self._source_name, _type_name(item)
            )
        )


def _run_shuffle_write(body, spec, records, ctx: AbaroTaskContext, env: AbaroExecutionEnvironment) -> list:
    shuffle_info = spec["shuffleWrite"]
    shuffle_id = shuffle_info["shuffleId"]
    num_reduce = shuffle_info["numReducePartitions"]
    partitioner = body.partitioner
    if partitioner is None:
        raise AbaroShuffleError("shuffle write requested but stage body has no partitioner")
    splitter = _PairSplitter("shuffle write")
    combiner = body.combiner
    writers: dict = {}
    states: dict = {}
    states_bytes = 0
    reports: list = []

    def writer_for(rid: int, chunk_hint: int) -> AbaroBlockWriter:
        key = (rid, chunk_hint)
        if key not in writers:
            path = _shuffle_block_path(
                env.shuffle_dir, shuffle_id, spec["partitionIndex"], rid, chunk_hint, spec.get("attempt", 0)
            )
            writers[key] = AbaroBlockWriter(path, compressed=env.compress, kv_mode=True, level=env.compress_level)
        return writers[key]

    def append_record(rid: int, record) -> None:
        chunk_hint = 0
        while True:
            writer = writer_for(rid, chunk_hint)
            if not writer.closed and writer.uncompressedBytes < env.block_chunk_bytes:
                writer.append(record)
                env.records_written += 1
                return
            if not writer.closed:
                stats = writer.close()
                env.bytes_written += stats["bytes"]
                reports.append(_block_report(shuffle_id, spec["partitionIndex"], rid, chunk_hint, stats))
            chunk_hint += 1

    def flush_combined(rid: int) -> None:
        bucket = states.get(rid)
        if not bucket:
            return
        for key, combined in bucket.items():
            append_record(rid, (key, combined))
        states[rid] = {}
        nonlocal states_bytes
        states_bytes -= _bucket_bytes(bucket)

    def _bucket_bytes(bucket: dict) -> int:
        return sum(_deep_size(key) + _deep_size(value) + 64 for key, value in bucket.items())

    try:
        for item in records:
            key, value = splitter.split(item)
            rid = partitioner.partition(key)
            if rid < 0 or rid >= num_reduce:
                raise AbaroShuffleError(
                    "partitioner returned partition {} outside [0, {})".format(rid, num_reduce)
                )
            if combiner is not None:
                create_fn, merge_value_fn, _merge_combiner_fn = combiner
                bucket = states.get(rid)
                if bucket is None:
                    bucket = {}
                    states[rid] = bucket
                if key in bucket:
                    bucket[key] = merge_value_fn(bucket[key], value)
                else:
                    bucket[key] = create_fn(value)
                states_bytes += _deep_size(key) + _deep_size(value) + 64
                if states_bytes >= env.combine_flush_bytes:
                    for rid_to_flush in list(states.keys()):
                        flush_combined(rid_to_flush)
            else:
                append_record(rid, (key, value))
        if combiner is not None:
            for rid in list(states.keys()):
                flush_combined(rid)
        for (rid, chunk_hint), writer in writers.items():
            if not writer.closed:
                stats = writer.close()
                env.bytes_written += stats["bytes"]
                reports.append(_block_report(shuffle_id, spec["partitionIndex"], rid, chunk_hint, stats))
    finally:
        for writer in writers.values():
            if not writer.closed:
                with contextlib.suppress(Exception):
                    writer.close()
    manifest = {
        "shuffleId": shuffle_id,
        "mapPartition": spec["partitionIndex"],
        "attempt": spec.get("attempt", 0),
        "numReducePartitions": num_reduce,
        "blocks": [
            {"reducePartition": report["reducePartition"], "chunk": report["chunk"],
             "path": report["path"], "records": report["records"], "bytes": report["bytes"]}
            for report in reports
        ],
    }
    _atomic_write_json(
        _shuffle_manifest_path(env.shuffle_dir, shuffle_id, spec["partitionIndex"], spec.get("attempt", 0)), manifest
    )
    return reports


def _block_report(shuffle_id: int, map_partition: int, reduce_partition: int, chunk: int, stats: dict) -> dict:
    return {
        "shuffleId": shuffle_id, "mapPartition": map_partition, "reducePartition": reduce_partition,
        "chunk": chunk, "path": stats["path"], "records": stats["records"], "bytes": stats["bytes"],
    }


def _execute_native_task(body, spec, env: AbaroExecutionEnvironment, stop_event=None) -> AbaroTaskExecutionResult:
    start = _mono_ms()
    base_records_read = env.records_read
    base_bytes_read = env.bytes_read
    base_records_written = env.records_written
    base_bytes_written = env.bytes_written
    result = AbaroTaskExecutionResult(
        spec.get("taskId"), spec.get("attempt", 0), spec.get("partitionIndex")
    )
    ctx = AbaroTaskContext(
        spec.get("jobId"), spec.get("stageId"), spec.get("stageAttempt", 0), spec.get("taskId"),
        spec.get("attempt", 0), spec.get("partitionIndex"), spec.get("properties") or {}, env, stop_event,
    )
    ctx.set_input_specs(spec.get("inputBlocks") or [])
    max_result_bytes = spec.get("maxResultBytes") or (1 << 30)
    cache_spec = spec.get("cacheWrite")
    cache_report: dict = {}
    collector: list | None = None
    wrapper = None
    with _task_accumulator_scope() as accumulator_buffer:
        try:
            base_iter = body.compute(ctx, spec["partitionIndex"])
            if cache_spec is not None:
                cache_path = _cache_block_path(
                    env.cache_dir, cache_spec["rddId"], cache_spec["partition"], cache_spec["attempt"]
                )
                if cache_spec.get("returnData"):
                    collector = []
                wrapper = _cached_tee(base_iter, cache_path, env, cache_report, collector)
                base_iter = wrapper
            shuffle_info = spec.get("shuffleWrite")
            if shuffle_info is not None:
                reports = _run_shuffle_write(body, spec, base_iter, ctx, env)
                result.blockReports = reports
                if collector is not None:
                    result.cacheData = _WIRE.dumps(collector)
            else:
                action = body.action
                if action is None:
                    consumed = 0
                    for _ in _iter_guard(base_iter, ctx, every=max(1, env.stop_check_records)):
                        consumed += 1
                    result.value = _WIRE.dumps(consumed)
                else:
                    value = action(ctx, base_iter)
                    value_bytes = _WIRE.dumps(value)
                    if len(value_bytes) > max_result_bytes:
                        raise AbaroTaskError(
                            "task result is {} which exceeds the driver result limit {}; increase "
                            "abaro.driver.maxResultSizeMB or write results to storage".format(
                                _human_bytes(len(value_bytes)), _human_bytes(max_result_bytes)
                            )
                        )
                    result.value = value_bytes
                    if collector is not None:
                        result.cacheData = _WIRE.dumps(collector)
            if cache_spec is not None and cache_report:
                entry = dict(cache_report)
                entry["rddId"] = cache_spec["rddId"]
                entry["partition"] = cache_spec["partition"]
                entry["attempt"] = cache_spec["attempt"]
                if cache_spec.get("returnData") and result.cacheData is not None:
                    entry["cacheData"] = result.cacheData
                result.cacheReports = [entry]
            result.ok = True
        except BaseException as exc:
            result.ok = False
            result.error = {
                "type": type(exc).__name__, "message": str(exc),
                "kind": _error_kind(exc), "traceback": _format_exception(exc),
            }
        finally:
            if wrapper is not None:
                with contextlib.suppress(Exception):
                    wrapper.close()
        for identifier, values in accumulator_buffer.items():
            result.accumulatorUpdates.append((identifier, values))
    result.metrics = {
        "durationMs": _mono_ms() - start,
        "recordsRead": env.records_read - base_records_read,
        "bytesRead": env.bytes_read - base_bytes_read,
        "recordsWritten": env.records_written - base_records_written,
        "bytesWritten": env.bytes_written - base_bytes_written,
    }
    return result


class AbaroStageBody:
    def __init__(self, compute, action=None, combiner=None, partitioner=None):
        self.compute = compute
        self.action = action
        self.combiner = combiner
        self.partitioner = partitioner

    def transport_bundle(self):
        scope = AbaroFunctionEncodeScope()
        with scope:
            payload = {
                "compute": _FUNCS.encode_function(self.compute),
                "action": _FUNCS.encode_function(self.action) if self.action is not None else None,
                "combiner": None if self.combiner is None else {
                    "create": _FUNCS.encode_function(self.combiner[0]),
                    "mergeValue": _FUNCS.encode_function(self.combiner[1]),
                    "mergeCombiner": _FUNCS.encode_function(self.combiner[2]),
                },
                "partitioner": None if self.partitioner is None else self.partitioner._transport_spec(),
            }
        return _WIRE.dumps(payload), sorted(scope.broadcastIds)

    @classmethod
    def from_transport_payload(cls, data: bytes) -> "AbaroStageBody":
        payload = _WIRE.loads(data)
        combiner = None
        if payload.get("combiner") is not None:
            raw = payload["combiner"]
            combiner = (
                _FUNCS.decode_function(raw["create"]),
                _FUNCS.decode_function(raw["mergeValue"]),
                _FUNCS.decode_function(raw["mergeCombiner"]),
            )
        partitioner = None
        if payload.get("partitioner") is not None:
            partitioner = AbaroPartitioner._from_transport_spec(payload["partitioner"])
        return cls(
            compute=_FUNCS.decode_function(payload["compute"]),
            action=None if payload.get("action") is None else _FUNCS.decode_function(payload["action"]),
            combiner=combiner,
            partitioner=partitioner,
        )
class AbaroExecutionTicket:
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"

    def __init__(self, task_meta: dict):
        self.meta = dict(task_meta)
        self.state = AbaroExecutionTicket.PENDING
        self.execution_result: AbaroTaskExecutionResult | None = None
        self.failure: BaseException | None = None
        self.pid: int | None = None
        self.cancel_requested = False
        self._stop_event = threading.Event()
        self._done = threading.Event()
        self._lock = threading.Lock()
        self._callbacks: list = []

    def mark_running(self) -> None:
        with self._lock:
            if self.state == AbaroExecutionTicket.PENDING:
                self.state = AbaroExecutionTicket.RUNNING

    def stop_event(self) -> threading.Event:
        return self._stop_event

    def request_cancel(self) -> None:
        callbacks: list = []
        with self._lock:
            if self.state in (AbaroExecutionTicket.SUCCEEDED, AbaroExecutionTicket.FAILED, AbaroExecutionTicket.CANCELLED):
                return
            self.cancel_requested = True
            self._stop_event.set()
            if self.state == AbaroExecutionTicket.PENDING:
                self.state = AbaroExecutionTicket.CANCELLED
                self._done.set()
                callbacks = list(self._callbacks)
        for callback in callbacks:
            _safe_callback(callback, self)

    def complete(self, result: AbaroTaskExecutionResult) -> None:
        with self._lock:
            if self.state in (AbaroExecutionTicket.SUCCEEDED, AbaroExecutionTicket.FAILED, AbaroExecutionTicket.CANCELLED):
                return
            self.execution_result = result
            self.state = AbaroExecutionTicket.SUCCEEDED
            self._done.set()
            callbacks = list(self._callbacks)
        for callback in callbacks:
            _safe_callback(callback, self)

    def fail(self, exc: BaseException) -> None:
        with self._lock:
            if self.state in (AbaroExecutionTicket.SUCCEEDED, AbaroExecutionTicket.FAILED, AbaroExecutionTicket.CANCELLED):
                return
            self.failure = exc
            self.state = AbaroExecutionTicket.FAILED
            self._done.set()
            callbacks = list(self._callbacks)
        for callback in callbacks:
            _safe_callback(callback, self)

    def finalize_cancelled(self) -> None:
        with self._lock:
            if self.state in (AbaroExecutionTicket.SUCCEEDED, AbaroExecutionTicket.FAILED, AbaroExecutionTicket.CANCELLED):
                return
            self.state = AbaroExecutionTicket.CANCELLED
            self._done.set()
            callbacks = list(self._callbacks)
        for callback in callbacks:
            _safe_callback(callback, self)

    def add_done_callback(self, callback) -> None:
        run_now = False
        with self._lock:
            if self.state in (AbaroExecutionTicket.SUCCEEDED, AbaroExecutionTicket.FAILED, AbaroExecutionTicket.CANCELLED):
                run_now = True
            else:
                self._callbacks.append(callback)
        if run_now:
            _safe_callback(callback, self)

    def wait(self, timeout: float | None = None) -> bool:
        return self._done.wait(timeout)

    @property
    def done(self) -> bool:
        return self._done.is_set()

    def raise_if_failed(self) -> None:
        if self.failure is not None:
            raise self.failure


def _safe_callback(callback, ticket: AbaroExecutionTicket) -> None:
    try:
        callback(ticket)
    except BaseException as exc:
        _ABARO_LOG.debug("task completion callback failed: %s", exc)


_FORK_TASK_SLOTS: dict = {}
_FORK_POOL_COUNTER = itertools.count(1)


class AbaroForkExecutor:
    def __init__(self, slots: int, label: str = "local"):
        self.slots = max(1, slots)
        self.label = label
        self._pool_id = next(_FORK_POOL_COUNTER)
        self._seq = itertools.count(1)
        self._queue: queue.Queue = queue.Queue()
        self._tickets: dict = {}
        self._tickets_lock = threading.Lock()
        self._threads: list = []
        self._closed = False
        for slot_index in range(self.slots):
            thread = threading.Thread(
                target=self._slot_loop, args=(slot_index,),
                name="{}-fork-slot-{}".format(label, slot_index), daemon=True
            )
            thread.start()
            self._threads.append(thread)

    def submit(self, task_callable, task_meta: dict) -> AbaroExecutionTicket:
        if self._closed:
            raise AbaroError("fork executor {} is shut down".format(self.label))
        slot_key = (self._pool_id, next(self._seq))
        ticket = AbaroExecutionTicket(task_meta)
        _FORK_TASK_SLOTS[slot_key] = (task_callable, ticket.stop_event())
        with self._tickets_lock:
            self._tickets[task_meta.get("taskId")] = ticket
        self._queue.put((slot_key, ticket))
        return ticket

    def cancel_task(self, task_id) -> None:
        with self._tickets_lock:
            ticket = self._tickets.get(task_id)
        if ticket is not None:
            ticket.request_cancel()

    def cancel_all(self) -> None:
        with self._tickets_lock:
            tickets = list(self._tickets.values())
        for ticket in tickets:
            ticket.request_cancel()

    def active_tickets(self) -> int:
        with self._tickets_lock:
            return sum(1 for t in self._tickets.values() if t.state in (AbaroExecutionTicket.PENDING, AbaroExecutionTicket.RUNNING))

    def shutdown(self, timeout: float = 20.0) -> None:
        if self._closed:
            return
        self._closed = True
        self.cancel_all()
        for _ in self._threads:
            self._queue.put(None)
        deadline = _mono_ms() + int(timeout * 1000)
        for thread in self._threads:
            join_ms = max(0, deadline - _mono_ms())
            thread.join(join_ms / 1000.0)
        with self._tickets_lock:
            self._tickets.clear()

    def _slot_loop(self, slot_index: int) -> None:
        while True:
            item = self._queue.get()
            if item is None:
                return
            slot_key, ticket = item
            if ticket.state == AbaroExecutionTicket.CANCELLED:
                _FORK_TASK_SLOTS.pop(slot_key, None)
                continue
            read_fd, write_fd = os.pipe()
            ticket.mark_running()
            try:
                pid = os.fork()
            except OSError as exc:
                os.close(read_fd)
                os.close(write_fd)
                _FORK_TASK_SLOTS.pop(slot_key, None)
                ticket.fail(AbaroTaskError("fork failed in executor {}: {}".format(self.label, exc)))
                continue
            if pid == 0:
                os.close(read_fd)
                _fork_child_entry(slot_key, write_fd)
            os.close(write_fd)
            ticket.pid = pid
            try:
                self._supervise(pid, read_fd, ticket, slot_key)
            finally:
                with contextlib.suppress(OSError):
                    os.close(read_fd)
                _FORK_TASK_SLOTS.pop(slot_key, None)
                with self._tickets_lock:
                    self._tickets.pop(ticket.meta.get("taskId"), None)

    def _supervise(self, pid: int, read_fd: int, ticket: AbaroExecutionTicket, slot_key) -> None:
        os.set_blocking(read_fd, False)
        collected = bytearray()
        deadline_ms = None
        timeout_seconds = ticket.meta.get("timeoutSeconds") or 0
        if timeout_seconds and timeout_seconds > 0:
            deadline_ms = _mono_ms() + int(float(timeout_seconds) * 1000)
        eof = False
        reaped = False
        exit_code = None
        killed_reason = None
        while not reaped:
            try:
                waited_pid, status = os.waitpid(pid, os.WNOHANG)
            except InterruptedError:
                continue
            except ChildProcessError:
                reaped = True
                break
            if waited_pid == pid:
                reaped = True
                if os.WIFEXITED(status):
                    exit_code = os.WEXITSTATUS(status)
                elif os.WIFSIGNALED(status):
                    exit_code = -os.WTERMSIG(status)
                break
            if ticket.cancel_requested:
                killed_reason = "cancelled"
                with contextlib.suppress(ProcessLookupError, PermissionError):
                    os.kill(pid, signal.SIGKILL)
            elif deadline_ms is not None and _mono_ms() > deadline_ms:
                killed_reason = "timeout"
                with contextlib.suppress(ProcessLookupError, PermissionError):
                    os.kill(pid, signal.SIGKILL)
                deadline_ms = None
            if not eof:
                readable, _, _ = select.select([read_fd], [], [], 0.05)
                if readable:
                    try:
                        chunk = os.read(read_fd, 262144)
                    except BlockingIOError:
                        chunk = None
                    except OSError:
                        chunk = b""
                    if chunk == b"":
                        eof = True
                    elif chunk:
                        collected.extend(chunk)
                else:
                    time.sleep(0.01)
        while not eof and len(collected) < 8 + (1 << 34):
            try:
                chunk = os.read(read_fd, 262144)
            except BlockingIOError:
                continue
            except OSError:
                break
            if chunk == b"":
                eof = True
                break
            collected.extend(chunk)
        if killed_reason == "timeout":
            ticket.fail(AbaroTaskError(
                "task {} exceeded timeout of {}s and its process was killed".format(
                    ticket.meta.get("taskId"), timeout_seconds
                ), task_id=ticket.meta.get("taskId")
            ))
            return
        if ticket.cancel_requested:
            ticket.finalize_cancelled()
            return
        if len(collected) < 8:
            ticket.fail(AbaroTaskError(
                "task process exited with code {} before returning a result{}".format(
                    exit_code, " (killed: {})".format(killed_reason) if killed_reason else ""
                ), task_id=ticket.meta.get("taskId")
            ))
            return
        payload_length = struct.unpack(">Q", bytes(collected[:8]))[0]
        if payload_length == 0:
            ticket.fail(AbaroTaskError(
                "task process crashed with exit code {}".format(exit_code), task_id=ticket.meta.get("taskId")
            ))
            return
        if len(collected) < 8 + payload_length:
            ticket.fail(AbaroTaskError(
                "task result pipe was truncated (exit code {})".format(exit_code),
                task_id=ticket.meta.get("taskId"),
            ))
            return
        payload = bytes(collected[8:8 + payload_length])
        try:
            result = AbaroTaskExecutionResult.from_payload(_WIRE.loads(payload))
        except AbaroSerializationError as exc:
            ticket.fail(AbaroTaskError("task result could not be decoded: {}".format(exc)))
            return
        if ticket.cancel_requested:
            ticket.finalize_cancelled()
            return
        ticket.complete(result)


def _fork_child_entry(slot_key, write_fd: int) -> None:
    exit_code = 1
    try:
        staged = _FORK_TASK_SLOTS.get(slot_key)
        payload = b""
        if staged is None:
            payload = b""
        else:
            task_callable, stop_event = staged
            result = task_callable(stop_event)
            payload = _WIRE.dumps(result.to_payload())
        if payload:
            frame = struct.pack(">Q", len(payload)) + payload
        else:
            frame = struct.pack(">Q", 0)
        while frame:
            written = os.write(write_fd, frame)
            frame = frame[written:]
        os.close(write_fd)
        exit_code = 0
    except BaseException:
        with contextlib.suppress(OSError):
            os.write(write_fd, struct.pack(">Q", 0))
        with contextlib.suppress(OSError):
            os.close(write_fd)
        exit_code = 1
    finally:
        os._exit(exit_code)


class AbaroThreadExecutor:
    def __init__(self, slots: int, label: str = "local-threads"):
        self.slots = max(1, slots)
        self.label = label
        self._queue: queue.Queue = queue.Queue()
        self._tickets: dict = {}
        self._tickets_lock = threading.Lock()
        self._threads: list = []
        self._closed = False
        for slot_index in range(self.slots):
            thread = threading.Thread(
                target=self._slot_loop, name="{}-slot-{}".format(label, slot_index), daemon=True
            )
            thread.start()
            self._threads.append(thread)

    def submit(self, task_callable, task_meta: dict) -> AbaroExecutionTicket:
        if self._closed:
            raise AbaroError("thread executor {} is shut down".format(self.label))
        ticket = AbaroExecutionTicket(task_meta)
        with self._tickets_lock:
            self._tickets[task_meta.get("taskId")] = ticket
        self._queue.put((task_callable, ticket))
        return ticket

    def cancel_task(self, task_id) -> None:
        with self._tickets_lock:
            ticket = self._tickets.get(task_id)
        if ticket is not None:
            ticket.request_cancel()

    def cancel_all(self) -> None:
        with self._tickets_lock:
            tickets = list(self._tickets.values())
        for ticket in tickets:
            ticket.request_cancel()

    def active_tickets(self) -> int:
        with self._tickets_lock:
            return sum(1 for t in self._tickets.values() if t.state in (AbaroExecutionTicket.PENDING, AbaroExecutionTicket.RUNNING))

    def shutdown(self, timeout: float = 20.0) -> None:
        if self._closed:
            return
        self._closed = True
        self.cancel_all()
        for _ in self._threads:
            self._queue.put(None)
        deadline = _mono_ms() + int(timeout * 1000)
        for thread in self._threads:
            join_ms = max(0, deadline - _mono_ms())
            thread.join(join_ms / 1000.0)
        with self._tickets_lock:
            self._tickets.clear()

    def _slot_loop(self) -> None:
        while True:
            item = self._queue.get()
            if item is None:
                return
            task_callable, ticket = item
            if ticket.state == AbaroExecutionTicket.CANCELLED:
                continue
            ticket.mark_running()
            try:
                try:
                    result = task_callable(ticket.stop_event())
                except AbaroTaskError as exc:
                    if ticket.cancel_requested:
                        ticket.finalize_cancelled()
                    else:
                        ticket.fail(exc)
                    continue
                except BaseException as exc:
                    ticket.fail(exc)
                    continue
                if ticket.cancel_requested:
                    ticket.finalize_cancelled()
                else:
                    ticket.complete(result)
            finally:
                with self._tickets_lock:
                    self._tickets.pop(ticket.meta.get("taskId"), None)


class AbaroStorageLevel:
    def __init__(self, use_memory: bool, use_disk: bool, deserialized: bool, name: str):
        self.useMemory = use_memory
        self.useDisk = use_disk
        self.deserialized = deserialized
        self.name = name

    def __repr__(self) -> str:
        return self.name

    def __eq__(self, other) -> bool:
        return isinstance(other, AbaroStorageLevel) and self.name == other.name

    def __hash__(self) -> int:
        return hash(self.name)

    @classmethod
    def parse(cls, text: str) -> "AbaroStorageLevel":
        mapping = {
            "MEMORY_ONLY": cls(True, False, True, "MEMORY_ONLY"),
            "MEMORY_AND_DISK": cls(True, True, True, "MEMORY_AND_DISK"),
            "DISK_ONLY": cls(False, True, False, "DISK_ONLY"),
            "MEMORY_ONLY_SER": cls(True, False, False, "MEMORY_ONLY_SER"),
            "MEMORY_AND_DISK_SER": cls(True, True, False, "MEMORY_AND_DISK_SER"),
        }
        key = str(text).strip().upper()
        if key not in mapping:
            raise AbaroConfigurationError(
                "unknown storage level {}; available: {}".format(text, ", ".join(sorted(mapping)))
            )
        return mapping[key]


AbaroStorageLevel.MEMORY_ONLY = AbaroStorageLevel(True, False, True, "MEMORY_ONLY")
AbaroStorageLevel.MEMORY_AND_DISK = AbaroStorageLevel(True, True, True, "MEMORY_AND_DISK")
AbaroStorageLevel.DISK_ONLY = AbaroStorageLevel(False, True, False, "DISK_ONLY")
AbaroStorageLevel.MEMORY_ONLY_SER = AbaroStorageLevel(True, False, False, "MEMORY_ONLY_SER")
AbaroStorageLevel.MEMORY_AND_DISK_SER = AbaroStorageLevel(True, True, False, "MEMORY_AND_DISK_SER")


class AbaroBlockStore:
    def __init__(self, root: str):
        self.root = os.path.abspath(root)
        self.shuffle_dir = os.path.join(self.root, "shuffle")
        self.cache_dir = os.path.join(self.root, "cache")
        self.spill_dir = os.path.join(self.root, "spill")
        for directory in (self.root, self.shuffle_dir, self.cache_dir, self.spill_dir):
            os.makedirs(directory, exist_ok=True)

    def cleanup(self) -> None:
        shutil.rmtree(self.root, ignore_errors=True)

    def disk_usage_bytes(self) -> int:
        total = 0
        for _, _, files in os.walk(self.root):
            for name in files:
                try:
                    total += os.path.getsize(os.path.join(_, name))
                except OSError:
                    continue
        return total

    def __repr__(self) -> str:
        return "AbaroBlockStore({})".format(self.root)


class AbaroBlockManager:
    def __init__(self, store: AbaroBlockStore, conf: AbaroConf):
        self._store = store
        self._conf = conf
        configured = conf.getInt("abaro.storage.memoryLimitMB")
        if configured > 0:
            memory_limit = configured * 1024 * 1024
        else:
            available = _read_mem_available_bytes()
            if available:
                memory_limit = min(int(available * 0.5), 4 * 1024 * 1024 * 1024)
            else:
                memory_limit = 512 * 1024 * 1024
        self.memory_limit = max(64 * 1024 * 1024, memory_limit)
        self.disk_limit = conf.getInt("abaro.storage.diskLimitMB") * 1024 * 1024
        self._entries: dict = {}
        self._lock = threading.RLock()
        self._memory_bytes = 0
        self._rdd_names: dict = {}

    @property
    def store(self) -> AbaroBlockStore:
        return self._store

    def set_rdd_name(self, rdd_id: int, name: str) -> None:
        with self._lock:
            self._rdd_names[rdd_id] = name

    def register_cache_report(self, report: dict, level: AbaroStorageLevel) -> None:
        key = (report["rddId"], report["partition"])
        with self._lock:
            existing = self._entries.get(key)
            if existing is not None and existing.get("attempt", 0) > report.get("attempt", 0):
                return
            if existing is not None:
                self._drop_entry_locked(existing, key, remove_file=existing.get("path") != report.get("path"))
            memory = None
            memory_bytes = 0
            if report.get("cacheData") is not None and level.useMemory:
                memory = _WIRE.loads(report["cacheData"])
                memory_bytes = _deep_size(memory)
            entry = {
                "rddId": report["rddId"], "partition": report["partition"],
                "attempt": report.get("attempt", 0), "level": level,
                "path": report.get("path"), "records": report.get("records", 0),
                "diskBytes": report.get("bytes", 0), "host": report.get("host"),
                "dataPort": report.get("dataPort"), "memory": memory,
                "memoryBytes": memory_bytes, "lastAccess": _now_ms(),
            }
            self._entries[key] = entry
            self._memory_bytes += memory_bytes
            self._evict_locked()
            self._evict_disk_locked()

    def get_entry(self, rdd_id: int, partition: int):
        with self._lock:
            entry = self._entries.get((rdd_id, partition))
            if entry is not None:
                entry["lastAccess"] = _now_ms()
            return entry

    def block_spec_for_entry(self, entry: dict, remote_mode: bool) -> dict | None:
        if entry.get("memory") is not None and not remote_mode:
            return {"kind": "memory", "values": entry["memory"]}
        if entry.get("memory") is not None and remote_mode:
            writer = _MemoryBlockWriter(io.BytesIO())
            for record in entry["memory"]:
                writer.append(record)
            return {"kind": "bytes", "data": writer.finish()}
        if remote_mode and entry.get("host") and entry.get("dataPort"):
            return {"kind": "remote", "host": entry["host"], "port": entry["dataPort"], "path": entry["path"]}
        return {"kind": "file", "path": entry.get("path")}

    def remove_rdd(self, rdd_id: int) -> int:
        removed = 0
        with self._lock:
            for key in [key for key in self._entries if key[0] == rdd_id]:
                self._drop_entry_locked(self._entries[key], key, remove_file=True)
                removed += 1
            self._rdd_names.pop(rdd_id, None)
        return removed

    def invalidate_entry(self, rdd_id: int, partition: int) -> None:
        with self._lock:
            key = (rdd_id, partition)
            entry = self._entries.get(key)
            if entry is not None:
                self._drop_entry_locked(entry, key, remove_file=True)

    def _drop_entry_locked(self, entry: dict, key, remove_file: bool) -> None:
        if entry.get("memory") is not None:
            self._memory_bytes -= entry.get("memoryBytes", 0)
        self._entries.pop(key, None)
        if remove_file and entry.get("path"):
            with contextlib.suppress(OSError):
                os.unlink(entry["path"])

    def _evict_locked(self) -> None:
        if self._memory_bytes <= self.memory_limit:
            return
        candidates = sorted(
            [entry for entry in self._entries.values() if entry.get("memory") is not None],
            key=lambda entry: entry["lastAccess"],
        )
        for entry in candidates:
            if self._memory_bytes <= self.memory_limit:
                break
            self._memory_bytes -= entry.get("memoryBytes", 0)
            entry["memory"] = None
            entry["memoryBytes"] = 0

    def _evict_disk_locked(self) -> None:
        if self.disk_limit <= 0:
            return
        usage = self._store.disk_usage_bytes()
        if usage <= self.disk_limit:
            return
        candidates = sorted(
            [entry for entry in self._entries.values() if entry.get("path")],
            key=lambda entry: entry["lastAccess"],
        )
        for entry in candidates:
            if usage <= self.disk_limit:
                break
            if entry.get("memory") is not None:
                continue
            with contextlib.suppress(OSError):
                os.unlink(entry["path"])
            entry["path"] = None
            entry["diskBytes"] = 0
            self._entries.pop((entry["rddId"], entry["partition"]), None)
            usage = self._store.disk_usage_bytes()

    def stats(self) -> dict:
        with self._lock:
            entries = list(self._entries.values())
        memory_entries = [entry for entry in entries if entry.get("memory") is not None]
        disk_entries = [entry for entry in entries if entry.get("path")]
        return {
            "cachedPartitions": len(entries),
            "memoryPartitions": len(memory_entries),
            "memoryBytes": sum(entry.get("memoryBytes", 0) for entry in memory_entries),
            "diskPartitions": len(disk_entries),
            "diskBytes": sum(entry.get("diskBytes", 0) for entry in disk_entries),
            "memoryLimitMB": round(self.memory_limit / (1024.0 * 1024.0), 1),
            "rdds": sorted({entry["rddId"] for entry in entries}),
        }

    def cache_report(self) -> list:
        with self._lock:
            entries = list(self._entries.values())
        return [
            {
                "rddId": entry["rddId"], "name": self._rdd_names.get(entry["rddId"], "rdd-{}".format(entry["rddId"])),
                "partitions": 1, "level": entry["level"].name,
                "memoryBytes": entry.get("memoryBytes", 0), "diskBytes": entry.get("diskBytes", 0),
            }
            for entry in entries
        ]

    def cleanup(self) -> None:
        self._store.cleanup()


class _MemoryBlockWriter:
    def __init__(self, buffer: io.BytesIO):
        self._buffer = buffer
        self._count = 0
        header = _BLOCK_MAGIC + bytes((_BLOCK_VERSION, 1))
        self._buffer.write(header)
        self._crc = zlib.crc32(header)
        self._compressor = zlib.compressobj(1)

    def append(self, record) -> None:
        payload = _WIRE.dumps(record)
        chunk = struct.pack(">I", len(payload)) + payload
        compressed = self._compressor.compress(chunk)
        self._crc = zlib.crc32(compressed, self._crc)
        self._buffer.write(compressed)
        self._count += 1

    def finish(self) -> bytes:
        tail = self._compressor.flush()
        self._crc = zlib.crc32(tail, self._crc)
        self._buffer.write(tail)
        self._buffer.write(struct.pack(">I", self._crc & 0xFFFFFFFF))
        return self._buffer.getvalue()
class AbaroMonitor:
    def __init__(self, conf: AbaroConf):
        self._conf = conf
        self._lock = threading.RLock()
        self._jobs: dict = {}
        self._stages: dict = {}
        self._recent_tasks = collections.deque(maxlen=4096)
        self._workers: dict = {}
        self._shuffles: dict = {}
        self._errors = collections.deque(maxlen=256)
        self._counters = {
            "jobsSubmitted": 0, "jobsSucceeded": 0, "jobsFailed": 0,
            "stagesSubmitted": 0, "stagesCompleted": 0, "stagesSkipped": 0,
            "tasksSubmitted": 0, "tasksSucceeded": 0, "tasksFailed": 0, "tasksCancelled": 0,
            "recordsRead": 0, "recordsWritten": 0, "shuffleBytesWritten": 0,
        }
        self._session_info: dict = {}
        self._started_at = _now_ms()

    def set_session_info(self, info: dict) -> None:
        with self._lock:
            self._session_info = dict(info)

    def job_start(self, job) -> None:
        with self._lock:
            self._jobs[job.jobId] = {
                "jobId": job.jobId, "name": job.description, "state": "RUNNING",
                "submittedAt": job.createdAt, "finishedAt": None, "stageIds": list(job.stageIds),
                "jobGroup": (job.props or {}).get("jobGroup"),
            }
            self._counters["jobsSubmitted"] += 1

    def job_end(self, job, state: str, error_message: str | None) -> None:
        with self._lock:
            record = self._jobs.get(job.jobId)
            if record:
                record["state"] = state
                record["finishedAt"] = _now_ms()
                record["durationMs"] = record["finishedAt"] - record["submittedAt"]
                if error_message:
                    record["error"] = error_message
                    self._errors.append(
                        {"jobId": job.jobId, "at": _now_ms(), "error": error_message}
                    )
            self._counters["jobsSucceeded" if state == "SUCCEEDED" else "jobsFailed"] += 1

    def stage_submitted(self, stage) -> None:
        with self._lock:
            self._stages[stage.stageId] = {
                "stageId": stage.stageId, "jobId": stage.jobId, "kind": stage.kind,
                "attempt": stage.attempt, "state": "RUNNING", "numPartitions": stage.numPartitions,
                "submittedAt": _now_ms(), "finishedAt": None, "tasksCompleted": 0, "tasksFailed": 0,
            }
            self._counters["stagesSubmitted"] += 1

    def stage_completed(self, stage, state: str) -> None:
        with self._lock:
            record = self._stages.get(stage.stageId)
            if record:
                record["state"] = state
                record["finishedAt"] = _now_ms()
                record["durationMs"] = record["finishedAt"] - record["submittedAt"]
            self._counters["stagesCompleted" if state == "COMPLETED" else "stagesSkipped"] += 1

    def task_end(self, task, state: str, metrics: dict | None) -> None:
        with self._lock:
            record = {
                "taskId": task.taskId, "jobId": task.jobId, "stageId": task.stageId,
                "partitionIndex": task.partitionIndex, "attempt": task.attempt, "state": state,
                "finishedAt": _now_ms(), "metrics": dict(metrics or {}),
            }
            self._recent_tasks.append(record)
            self._counters["tasksSubmitted"] += 0
            if state == "SUCCEEDED":
                self._counters["tasksSucceeded"] += 1
                self._counters["recordsRead"] += (metrics or {}).get("recordsRead", 0)
                self._counters["recordsWritten"] += (metrics or {}).get("recordsWritten", 0)
            elif state == "FAILED":
                self._counters["tasksFailed"] += 1
            elif state == "CANCELLED":
                self._counters["tasksCancelled"] += 1
            stage_record = self._stages.get(task.stageId)
            if stage_record:
                if state == "SUCCEEDED":
                    stage_record["tasksCompleted"] += 1
                elif state == "FAILED":
                    stage_record["tasksFailed"] += 1

    def task_submitted(self, task) -> None:
        with self._lock:
            self._counters["tasksSubmitted"] += 1

    def shuffle_completed(self, shuffle_id: int, num_reduce: int, bytes_written: int) -> None:
        with self._lock:
            self._shuffles[shuffle_id] = {
                "shuffleId": shuffle_id, "numReducePartitions": num_reduce,
                "bytesWritten": bytes_written, "completedAt": _now_ms(),
            }
            self._counters["shuffleBytesWritten"] += bytes_written

    def update_workers(self, workers: list) -> None:
        with self._lock:
            self._workers = {worker["id"]: worker for worker in workers}

    def worker_event(self, worker_id: str, event: str, details: str = "") -> None:
        with self._lock:
            self._errors.append({"worker": worker_id, "event": event, "at": _now_ms(), "details": details})

    def summary(self) -> dict:
        with self._lock:
            jobs = list(self._jobs.values())
            stages = list(self._stages.values())
            return {
                "startedAt": self._started_at,
                "uptimeSeconds": round((_now_ms() - self._started_at) / 1000.0, 1),
                "session": dict(self._session_info),
                "counters": dict(self._counters),
                "jobs": jobs,
                "stages": stages,
                "recentTasks": list(self._recent_tasks),
                "workers": list(self._workers.values()),
                "shuffles": list(self._shuffles.values()),
                "recentErrors": list(self._errors),
            }

    def report(self) -> str:
        with self._lock:
            counters = dict(self._counters)
            jobs = list(self._jobs.values())
            stages = list(self._stages.values())
            workers = list(self._workers.values())
            session = dict(self._session_info)
        lines = ["Abaro Monitor report", "=" * 60]
        for key, value in sorted(session.items()):
            lines.append("  {}: {}".format(key, value))
        lines.append("Counters:")
        for key in sorted(counters):
            lines.append("  {:<24} {}".format(key, counters[key]))
        lines.append("Jobs ({} total):".format(len(jobs)))
        for record in jobs[-20:]:
            duration = record.get("durationMs")
            duration_text = "{}ms".format(duration) if duration is not None else "running"
            lines.append(
                "  job {} {} {} [{}] stages={} {}".format(
                    record["jobId"], record.get("name") or "-", record["state"],
                    duration_text, ",".join(str(s) for s in record.get("stageIds") or []),
                    record.get("error") or "",
                )
            )
        lines.append("Stages ({} total):".format(len(stages)))
        for record in stages[-20:]:
            lines.append(
                "  stage {} job {} {} attempt {} {}/{} partitions {}".format(
                    record["stageId"], record["jobId"], record["kind"], record["attempt"],
                    record["tasksCompleted"], record["numPartitions"], record["state"],
                )
            )
        if workers:
            lines.append("Workers ({}):".format(len(workers)))
            for worker in workers:
                lines.append("  {}".format(worker))
        return "\n".join(lines)


class _AbaroEventLog:
    def __init__(self, path: str, enabled: bool):
        self.enabled = enabled
        self.path = path
        self._lock = threading.Lock()
        if enabled:
            directory = os.path.dirname(path)
            if directory:
                os.makedirs(directory, exist_ok=True)
            self._handle = open(path, "a", encoding="utf-8")

    def write(self, event: str, payload: dict | None = None) -> None:
        if not self.enabled:
            return
        record = {"event": event, "at": _now_ms()}
        if payload:
            record.update(payload)
        try:
            line = json.dumps(record, separators=(",", ":"), default=str)
            with self._lock:
                self._handle.write(line + "\n")
                self._handle.flush()
        except (OSError, ValueError, TypeError):
            self.enabled = False

    def close(self) -> None:
        handle = getattr(self, "_handle", None)
        if handle is not None:
            with self._lock:
                with contextlib.suppress(OSError):
                    handle.close()
            self._handle = None
        self.enabled = False


class _TaskAttemptRecord:
    def __init__(self, task_id, job_id, stage_id, partition_index, attempt, task_kind):
        self.taskId = task_id
        self.jobId = job_id
        self.stageId = stage_id
        self.partitionIndex = partition_index
        self.attempt = attempt
        self.kind = task_kind
        self.state = "PENDING"
        self.submittedAt = _now_ms()
        self.finishedAt: int | None = None
        self.result: AbaroTaskExecutionResult | None = None
        self.error: BaseException | None = None
        self.errorKind: str | None = None
        self.metrics: dict = {}

    def mark(self, state: str) -> None:
        self.state = state
        self.finishedAt = _now_ms()


class _StageRecord:
    def __init__(self, stage_id, job_id, attempt, kind, rdd, shuffle_dep=None, action=None):
        self.stageId = stage_id
        self.jobId = job_id
        self.attempt = attempt
        self.kind = kind
        self.rdd = rdd
        self.shuffleDep = shuffle_dep
        self.action = action
        self.numPartitions = rdd.getNumPartitions()
        self.tasks: dict = {}
        self.parentStageIds: set = set()
        self.shuffleDepIds: set = set()
        self.state = "PENDING"
        self.submittedAt: int | None = None
        self.completedAt: int | None = None

    def all_tasks_done(self) -> bool:
        return all(task.state == "DONE" for task in self.tasks.values()) and len(self.tasks) == self.numPartitions


class _JobRecord:
    def __init__(self, job_id, description, props, rdd, partitions):
        self.jobId = job_id
        self.description = description
        self.props = dict(props or {})
        self.rdd = rdd
        self.partitions = list(partitions)
        self.stages: dict = {}
        self.stageIds: list = []
        self.results: dict = {}
        self.state = "RUNNING"
        self.error: BaseException | None = None
        self.cancelled = threading.Event()
        self.createdAt = _now_ms()
        self.finishedAt: int | None = None
        self.doneEvent = threading.Event()


class AbaroDAGScheduler:
    def __init__(self, context, backend, block_manager: AbaroBlockManager, monitor: AbaroMonitor, event_log: _AbaroEventLog):
        self._context = context
        self._backend = backend
        self._block_manager = block_manager
        self._monitor = monitor
        self._event_log = event_log
        self._lock = threading.RLock()
        self._condition = threading.Condition(self._lock)
        self._jobs: dict = {}
        self._stages: dict = {}
        self._map_stages: dict = {}
        self._shuffle_registry: dict = {}
        self._job_id_counter = itertools.count(1)
        self._stage_id_counter = itertools.count(1)
        self._task_id_counter = itertools.count(1)
        self._running = True

    @property
    def backend(self):
        return self._backend

    @property
    def blockManager(self) -> AbaroBlockManager:
        return self._block_manager

    def stop(self) -> None:
        with self._condition:
            self._running = False
            for job in list(self._jobs.values()):
                if job.state == "RUNNING":
                    job.error = AbaroSessionError("session stopped while job {} was running".format(job.jobId))
                    job.state = "FAILED"
                    job.doneEvent.set()
            self._condition.notify_all()
        self._backend.stop()

    def runJob(self, rdd, action_fn, partitions=None, description=None, props=None):
        if not self._running:
            raise AbaroSessionError("scheduler is stopped")
        if partitions is None:
            partitions = list(range(rdd.getNumPartitions()))
        else:
            partitions = [p for p in partitions]
            total = rdd.getNumPartitions()
            for partition in partitions:
                if not 0 <= partition < total:
                    raise AbaroError(
                        "partition {} is out of range for rdd with {} partitions".format(partition, total)
                    )
        wrapped_action = action_fn
        with self._condition:
            job = _JobRecord(next(self._job_id_counter), description or "job", props, rdd, partitions)
            self._jobs[job.jobId] = job
            self._create_stage(job, rdd, "result", action=wrapped_action)
            job.stageIds = [self._stages[sid].stageId for sid in self._stages if self._stages[sid].jobId == job.jobId]
            self._monitor.job_start(job)
            self._event_log.write("job_start", {"jobId": job.jobId, "name": job.description,
                                                 "rddId": rdd._id, "partitions": partitions})
            self._submit_ready_stages_locked()
        job.doneEvent.wait()
        with self._condition:
            self._jobs.pop(job.jobId, None)
            for stage_id in [sid for sid, stage in self._stages.items() if stage.jobId == job.jobId
                             and stage.kind != "shuffle_map"]:
                self._stages.pop(stage_id, None)
            if job.state == "SUCCEEDED":
                return [_WIRE.loads(job.results[partition]) if partition in job.results else None
                        for partition in partitions]
            if isinstance(job.error, AbaroJobCancelledError):
                raise job.error
            raise AbaroJobError(
                "job {} failed: {}".format(job.jobId, job.error if job.error else "unknown failure"),
                job_id=job.jobId,
            ) from (job.error if isinstance(job.error, BaseException) else None)

    def cancelJobGroup(self, group: str) -> None:
        with self._condition:
            targets = [job for job in self._jobs.values()
                       if job.state == "RUNNING" and job.props.get("jobGroup") == group]
        for job in targets:
            self._cancel_job(job)

    def cancelAllJobs(self) -> None:
        with self._condition:
            targets = [job for job in self._jobs.values() if job.state == "RUNNING"]
        for job in targets:
            self._cancel_job(job)

    def _cancel_job(self, job) -> None:
        job.cancelled.set()
        self._backend.cancel_job(job.jobId)
        with self._condition:
            for stage in job.stages.values():
                for task in stage.tasks.values():
                    if task.state in ("PENDING", "RUNNING"):
                        task.mark("CANCELLED")
            job.error = AbaroJobCancelledError("job {} was cancelled".format(job.jobId), job_id=job.jobId)
            job.state = "FAILED"
            job.doneEvent.set()
            self._condition.notify_all()
        self._monitor.job_end(job, "CANCELLED", "cancelled by request")
        self._event_log.write("job_cancel", {"jobId": job.jobId})

    def _create_stage(self, job, rdd, kind, shuffle_dep=None, action=None):
        stage = _StageRecord(next(self._stage_id_counter), job.jobId, 0, kind, rdd, shuffle_dep, action)
        self._stages[stage.stageId] = stage
        job.stages[stage.stageId] = stage
        if shuffle_dep is not None:
            self._map_stages[shuffle_dep.shuffleId] = stage
        self._visit_dependencies(stage, rdd, job)
        return stage

    def _visit_dependencies(self, stage, rdd, job, root=None) -> None:
        if root is None:
            root = rdd
        for dep in rdd._dependencies:
            parent = dep.parent
            if isinstance(dep, AbaroShuffleDependency):
                if self._rdd_fully_cached_locked(root):
                    continue
                stage.shuffleDepIds.add(dep.shuffleId)
                registry = self._shuffle_registry.get(dep.shuffleId)
                if registry is not None and registry.get("ready"):
                    continue
                existing = self._map_stages.get(dep.shuffleId)
                if existing is not None:
                    map_stage = existing
                else:
                    map_stage = self._create_stage(job, parent, "shuffle_map", shuffle_dep=dep)
                stage.parentStageIds.add(map_stage.stageId)
            else:
                self._visit_dependencies(stage, parent, job, root)

    def _rdd_fully_cached_locked(self, rdd) -> bool:
        if rdd._storageLevel is None:
            return False
        for partition in range(rdd.getNumPartitions()):
            if self._block_manager.get_entry(rdd._id, partition) is None:
                return False
        return True

    def _submit_ready_stages_locked(self) -> None:
        progress = True
        while progress:
            progress = False
            for stage in list(self._stages.values()):
                if stage.state != "PENDING" or stage.jobId not in self._jobs:
                    continue
                if not self._job_active_locked(stage.jobId):
                    continue
                if self._shuffle_deps_ready_locked(stage):
                    self._submit_stage_locked(stage)
                    progress = True

    def _job_active_locked(self, job_id: int) -> bool:
        job = self._jobs.get(job_id)
        return job is not None and job.state == "RUNNING" and not job.cancelled.is_set()

    def _shuffle_deps_ready_locked(self, stage) -> bool:
        for shuffle_id in stage.shuffleDepIds:
            registry = self._shuffle_registry.get(shuffle_id)
            if registry is None or not registry.get("ready"):
                return False
        return True

    def _submit_stage_locked(self, stage) -> None:
        job = self._jobs.get(stage.jobId)
        if job is None or job.state != "RUNNING":
            stage.state = "CANCELLED"
            return
        stage.state = "RUNNING"
        stage.submittedAt = _now_ms()
        self._monitor.stage_submitted(stage)
        self._event_log.write("stage_submitted", {
            "stageId": stage.stageId, "jobId": stage.jobId, "kind": stage.kind,
            "numPartitions": stage.numPartitions, "attempt": stage.attempt,
        })
        submissions = []
        remote_mode = self._backend.is_remote
        rdd = stage.rdd
        shuffle_write = None
        if stage.kind == "shuffle_map":
            dep = stage.shuffleDep
            shuffle_write = {
                "shuffleId": dep.shuffleId,
                "numReducePartitions": dep.partitioner.numPartitions,
            }
        for partition in range(stage.numPartitions):
            task_id = next(self._task_id_counter)
            task = _TaskAttemptRecord(task_id, stage.jobId, stage.stageId, partition, 0, stage.kind)
            stage.tasks[partition] = task
            compute = rdd._compute
            input_blocks: list = []
            cache_write = None
            if rdd._storageLevel is not None:
                entry = self._block_manager.get_entry(rdd._id, partition)
                if entry is not None:
                    spec = self._block_manager.block_spec_for_entry(entry, remote_mode)
                    if spec is not None:
                        input_blocks = [spec]
                        compute = _cached_partition_compute
                else:
                    cache_write = {
                        "rddId": rdd._id, "partition": partition, "attempt": 0,
                        "returnData": (not remote_mode) and rdd._storageLevel.useMemory,
                    }
            if stage.shuffleDepIds and compute is not _cached_partition_compute:
                input_blocks = self._reduce_input_specs_locked(stage, partition) + input_blocks
            if stage.kind == "shuffle_map":
                body = AbaroStageBody(
                    compute=compute, combiner=stage.shuffleDep.combiner, partitioner=stage.shuffleDep.partitioner,
                )
            else:
                body = AbaroStageBody(compute=compute, action=stage.action)
            spec = {
                "taskId": task_id, "jobId": stage.jobId, "stageId": stage.stageId,
                "stageAttempt": stage.attempt, "attempt": 0, "partitionIndex": partition,
                "kind": stage.kind, "inputBlocks": input_blocks, "shuffleWrite": shuffle_write,
                "cacheWrite": cache_write, "properties": job.props,
                "timeoutSeconds": self._context.conf.getFloat("abaro.task.timeoutSeconds"),
                "maxResultBytes": self._context.conf.getInt("abaro.driver.maxResultSizeMB") * 1024 * 1024,
                "preferredHosts": _preferred_hosts(input_blocks),
            }
            submissions.append((spec, body, task))
            self._monitor.task_submitted(task)
        self._backend.submit_stage(stage, submissions)

    def _reduce_input_specs_locked(self, stage, partition: int) -> list:
        specs: list = []
        for shuffle_id in sorted(stage.shuffleDepIds):
            registry = self._shuffle_registry.get(shuffle_id)
            if registry is None:
                continue
            num_maps = registry.get("numMapPartitions", 0)
            blocks = registry.get("blocks", {})
            for map_partition in range(num_maps):
                for key in sorted(k for k in blocks if k[0] == map_partition and k[1] == partition):
                    report = blocks[key]
                    if report.get("host") and report.get("dataPort") and self._backend.is_remote:
                        specs.append({
                            "kind": "remote", "host": report["host"], "port": report["dataPort"],
                            "path": report["path"],
                        })
                    else:
                        specs.append({"kind": "file", "path": report["path"]})
        return specs

    def on_task_completion(self, stage_id: int, task_id: int, result: AbaroTaskExecutionResult | None,
                           failure: BaseException | None, cancelled: bool) -> None:
        try:
            self._on_task_completion_inner(stage_id, task_id, result, failure, cancelled)
        except BaseException as exc:
            with self._condition:
                stage = self._stages.get(stage_id)
                job = self._jobs.get(stage.jobId) if stage is not None else None
                if job is not None and job.state == "RUNNING":
                    self._fail_job_locked(job, AbaroJobError(
                        "internal scheduler error while processing task {}: {}".format(task_id, exc),
                        job_id=job.jobId,
                    ))
            _ABARO_LOG.exception("internal scheduler error while processing task %s", task_id)

    def _on_task_completion_inner(self, stage_id: int, task_id: int, result: AbaroTaskExecutionResult | None,
                                  failure: BaseException | None, cancelled: bool) -> None:
        with self._condition:
            stage = self._stages.get(stage_id)
            if stage is None:
                return
            task = None
            for candidate in stage.tasks.values():
                if candidate.taskId == task_id:
                    task = candidate
                    break
            if task is None or task.state in ("DONE", "CANCELLED"):
                return
            job = self._jobs.get(stage.jobId)
            if job is None or job.state != "RUNNING":
                task.mark("CANCELLED")
                self._monitor.task_end(task, "CANCELLED", None)
                return
            if cancelled or job.cancelled.is_set():
                task.mark("CANCELLED")
                self._monitor.task_end(task, "CANCELLED", None)
                self._fail_job_locked(job, AbaroJobCancelledError(
                    "job {} was cancelled while task {} was running".format(job.jobId, task_id),
                    job_id=job.jobId,
                ))
                return
            if failure is not None or result is None or not result.ok:
                self._handle_task_failure_locked(stage, task, result, failure)
                return
            task.result = result
            task.metrics = result.metrics
            task.mark("DONE")
            self._monitor.task_end(task, "SUCCEEDED", result.metrics)
            self._merge_accumulators_locked(result)
            for report in result.cacheReports or []:
                rdd = stage.rdd if stage.kind == "result" else stage.shuffleDep.parent
                level = rdd._storageLevel or AbaroStorageLevel.MEMORY_AND_DISK
                enriched = dict(report)
                if self._backend.is_remote:
                    enriched.update(self._backend.block_owner_info(result.taskId) or {})
                self._block_manager.register_cache_report(enriched, level)
            if result.blockReports:
                self._register_block_reports_locked(stage, result)
            self._event_log.write("task_end", {
                "taskId": task_id, "stageId": stage_id, "partition": task.partitionIndex,
                "durationMs": result.metrics.get("durationMs"), "ok": True,
            })
            if stage.all_tasks_done():
                self._complete_stage_locked(stage)
            self._submit_ready_stages_locked()
            self._condition.notify_all()

    def _handle_task_failure_locked(self, stage, task, result, failure) -> None:
        job = self._jobs.get(stage.jobId)
        error_info = result.error if result is not None and result.error else None
        if failure is not None:
            error_kind = _error_kind(failure)
            message = str(failure)
        else:
            error_kind = (error_info or {}).get("kind") or "unknown"
            message = (error_info or {}).get("message") or "task failed without error details"
        task.error = failure
        task.errorKind = error_kind
        task.attempt += 1
        self._monitor.task_end(task, "FAILED", result.metrics if result else None)
        self._event_log.write("task_failed", {
            "taskId": task.taskId, "stageId": stage.stageId, "partition": task.partitionIndex,
            "kind": error_kind, "message": message,
        })
        if error_kind in ("shuffle_fetch", "block_corrupt"):
            lost_shuffles = set()
            for shuffle_id in stage.shuffleDepIds:
                registry = self._shuffle_registry.get(shuffle_id)
                if registry is not None and registry.get("ready"):
                    lost_shuffles.add(shuffle_id)
            if error_kind == "block_corrupt":
                rdd = stage.rdd
                self._block_manager.invalidate_entry(rdd._id, task.partitionIndex)
            if lost_shuffles:
                self._reset_shuffles_locked(lost_shuffles, job)
                return
        max_failures = self._context.conf.getInt("abaro.task.maxFailures")
        if task.attempt > max_failures:
            detail = ""
            if result is not None and result.error:
                detail = result.error.get("traceback") or result.error.get("message") or ""
            self._fail_job_locked(job, AbaroTaskError(
                "task {} (partition {}) failed {} times; last error: {}{}".format(
                    task.taskId, task.partitionIndex, task.attempt, message,
                    "\n{}".format(detail[-1200:]) if detail else ""
                ), task_id=task.taskId,
            ))
            return
        resubmit_task = self._resubmit_task_locked(stage, task)
        if resubmit_task:
            self._submit_ready_stages_locked()

    def _resubmit_task_locked(self, stage, task) -> bool:
        if not self._job_active_locked(stage.jobId):
            return False
        new_task_id = next(self._task_id_counter)
        task.taskId = new_task_id
        task.state = "PENDING"
        task.result = None
        task.error = None
        rdd = stage.rdd
        remote_mode = self._backend.is_remote
        compute = rdd._compute
        input_blocks: list = []
        cache_write = None
        if rdd._storageLevel is not None:
            entry = self._block_manager.get_entry(rdd._id, task.partitionIndex)
            if entry is not None:
                spec = self._block_manager.block_spec_for_entry(entry, remote_mode)
                if spec is not None:
                    input_blocks = [spec]
                    compute = _cached_partition_compute
            else:
                cache_write = {
                    "rddId": rdd._id, "partition": task.partitionIndex, "attempt": task.attempt,
                    "returnData": (not remote_mode) and rdd._storageLevel.useMemory,
                }
        if stage.shuffleDepIds and compute is not _cached_partition_compute:
            input_blocks = self._reduce_input_specs_locked(stage, task.partitionIndex) + input_blocks
        job = self._jobs.get(stage.jobId)
        if stage.kind == "shuffle_map":
            body = AbaroStageBody(
                compute=compute, combiner=stage.shuffleDep.combiner, partitioner=stage.shuffleDep.partitioner,
            )
            shuffle_write = {
                "shuffleId": stage.shuffleDep.shuffleId,
                "numReducePartitions": stage.shuffleDep.partitioner.numPartitions,
            }
        else:
            body = AbaroStageBody(compute=compute, action=stage.action)
            shuffle_write = None
        spec = {
            "taskId": new_task_id, "jobId": stage.jobId, "stageId": stage.stageId,
            "stageAttempt": stage.attempt, "attempt": task.attempt, "partitionIndex": task.partitionIndex,
            "kind": stage.kind, "inputBlocks": input_blocks, "shuffleWrite": shuffle_write,
            "cacheWrite": cache_write, "properties": job.props if job else {},
            "timeoutSeconds": self._context.conf.getFloat("abaro.task.timeoutSeconds"),
            "maxResultBytes": self._context.conf.getInt("abaro.driver.maxResultSizeMB") * 1024 * 1024,
            "preferredHosts": _preferred_hosts(input_blocks),
        }
        self._monitor.task_submitted(task)
        self._backend.submit_stage(stage, [(spec, body, task)])
        return True

    def _reset_shuffles_locked(self, shuffle_ids, job) -> None:
        for shuffle_id in shuffle_ids:
            registry = self._shuffle_registry.pop(shuffle_id, None)
            if registry is not None:
                for report in registry.get("blocks", {}).values():
                    path = report.get("path")
                    if path and report.get("local"):
                        with contextlib.suppress(OSError):
                            os.unlink(path)
            map_stage = self._map_stages.get(shuffle_id)
            if map_stage is not None and map_stage.state in ("RUNNING", "COMPLETED"):
                map_stage.attempt += 1
                map_stage.state = "PENDING"
                map_stage.tasks = {}
                if not self._job_active_locked(map_stage.jobId) and job is not None:
                    map_stage.jobId = job.jobId
                    job.stages[map_stage.stageId] = map_stage
                    self._stages[map_stage.stageId] = map_stage
        for stage in self._stages.values():
            if stage.shuffleDepIds & shuffle_ids and stage.state == "RUNNING":
                for task in stage.tasks.values():
                    if task.state in ("PENDING", "RUNNING"):
                        task.mark("CANCELLED")
                stage.state = "PENDING"
                stage.tasks = {}
        self._submit_ready_stages_locked()

    def _register_block_reports_locked(self, stage, result) -> None:
        owner = {}
        if self._backend.is_remote:
            owner = self._backend.block_owner_info(result.taskId) or {}
        total_bytes = 0
        for report in result.blockReports:
            shuffle_id = report["shuffleId"]
            registry = self._shuffle_registry.setdefault(shuffle_id, {
                "ready": False, "blocks": {}, "numReducePartitions": 0, "numMapPartitions": 0, "bytes": 0,
            })
            enriched = dict(report)
            if owner:
                enriched["host"] = owner.get("host")
                enriched["dataPort"] = owner.get("dataPort")
            else:
                enriched["host"] = None
                enriched["dataPort"] = None
            enriched["local"] = not self._backend.is_remote
            registry["blocks"][(report["mapPartition"], report["reducePartition"], report["chunk"])] = enriched
            registry["numReducePartitions"] = max(registry["numReducePartitions"], report["reducePartition"] + 1)
            total_bytes += report.get("bytes", 0)
        if stage.kind == "shuffle_map" and stage.all_tasks_done():
            self._complete_stage_locked(stage)

    def _complete_stage_locked(self, stage) -> None:
        if stage.state == "COMPLETED":
            return
        stage.state = "COMPLETED"
        stage.completedAt = _now_ms()
        self._monitor.stage_completed(stage, "COMPLETED")
        if stage.kind == "shuffle_map":
            dep = stage.shuffleDep
            registry = self._shuffle_registry.setdefault(dep.shuffleId, {
                "ready": False, "blocks": {}, "numReducePartitions": 0, "numMapPartitions": 0, "bytes": 0,
            })
            registry["ready"] = True
            registry["numMapPartitions"] = stage.numPartitions
            registry["numReducePartitions"] = dep.partitioner.numPartitions
            registry["bytes"] = sum(
                report.get("bytes", 0) for report in registry["blocks"].values()
            )
            self._monitor.shuffle_completed(dep.shuffleId, registry["numReducePartitions"], registry["bytes"])
            self._event_log.write("shuffle_complete", {
                "shuffleId": dep.shuffleId, "bytes": registry["bytes"],
                "maps": stage.numPartitions, "reduces": registry["numReducePartitions"],
            })
        else:
            job = self._jobs.get(stage.jobId)
            if job is not None and job.state == "RUNNING":
                for partition, task in stage.tasks.items():
                    if task.result is not None and task.result.value is not None:
                        job.results[partition] = task.result.value
                job.state = "SUCCEEDED"
                job.finishedAt = _now_ms()
                job.doneEvent.set()
                self._monitor.job_end(job, "SUCCEEDED", None)
                self._event_log.write("job_end", {"jobId": job.jobId, "state": "SUCCEEDED"})
                self._condition.notify_all()

    def _fail_job_locked(self, job, error: BaseException) -> None:
        if job.state != "RUNNING":
            return
        job.state = "FAILED"
        job.error = error
        job.finishedAt = _now_ms()
        job.doneEvent.set()
        self._backend.cancel_job(job.jobId)
        for stage in job.stages.values():
            for task in stage.tasks.values():
                if task.state in ("PENDING", "RUNNING"):
                    task.mark("CANCELLED")
        self._monitor.job_end(job, "FAILED", str(error))
        self._event_log.write("job_end", {"jobId": job.jobId, "state": "FAILED", "error": str(error)})
        self._condition.notify_all()

    def _merge_accumulators_locked(self, result: AbaroTaskExecutionResult) -> None:
        registry = self._context._accumulator_registry
        for identifier, values in result.accumulatorUpdates or []:
            accumulator = registry.get(identifier)
            if accumulator is not None:
                accumulator._merge_task_values(values)

    def shuffle_status(self) -> dict:
        with self._condition:
            return {
                shuffle_id: {
                    "ready": registry.get("ready"), "blocks": len(registry.get("blocks", {})),
                    "bytes": registry.get("bytes", 0),
                }
                for shuffle_id, registry in self._shuffle_registry.items()
            }


def _cached_partition_compute(ctx, partition_index):
    return ctx.readInputBlocks()


def _preferred_hosts(input_blocks: list) -> list:
    hosts = []
    for spec in input_blocks or []:
        host = spec.get("host")
        if host and host not in hosts:
            hosts.append(host)
    return hosts
class AbaroSchedulerBackend:
    is_remote = False
    completion_handler = None

    def submit_stage(self, stage, submissions) -> None:
        raise AbaroUnsupportedError("backend submit_stage must be implemented by subclasses")

    def cancel_job(self, job_id: int) -> None:
        raise AbaroUnsupportedError("backend cancel_job must be implemented by subclasses")

    def block_owner_info(self, task_id: int) -> dict:
        return {}

    def num_slots(self) -> int:
        return 1

    def stop(self) -> None:
        raise AbaroUnsupportedError("backend stop must be implemented by subclasses")


def _make_native_task(body: AbaroStageBody, spec: dict, env: AbaroExecutionEnvironment):
    def native_task(stop_event):
        return _execute_native_task(body, spec, env, stop_event)
    return native_task


class AbaroLocalSchedulerBackend(AbaroSchedulerBackend):
    is_remote = False

    def __init__(self, context, store: AbaroBlockStore):
        self._context = context
        self._store = store
        conf = context.conf
        engine = conf.get("abaro.local.execution")
        if engine not in ("processes", "threads"):
            raise AbaroConfigurationError(
                "abaro.local.execution must be 'processes' or 'threads', got {!r}".format(engine)
            )
        slots = context.defaultParallelism
        message_limit = conf.getInt("abaro.rpc.maxMessageSizeMB") * 1024 * 1024
        self._env = AbaroExecutionEnvironment(
            shuffle_dir=store.shuffle_dir, cache_dir=store.cache_dir, spill_dir=store.spill_dir,
            fetcher_factory=None, compress=conf.getBool("abaro.shuffle.compress"),
            compress_level=conf.getInt("abaro.shuffle.compressLevel"),
            combine_flush_bytes=int(conf.getFloat("abaro.shuffle.combineFlushMB") * 1024 * 1024),
            block_chunk_bytes=max(1024 * 1024, min(message_limit - 32 * 1024 * 1024, 128 * 1024 * 1024)),
            stop_check_records=conf.getInt("abaro.task.stopCheckRecords"),
            label="driver-local",
        )
        self._engine = engine
        if engine == "processes":
            self._executor = AbaroForkExecutor(slots, label="driver-local")
        else:
            self._executor = AbaroThreadExecutor(slots, label="driver-local")
        self._tickets: dict = {}
        self._tickets_lock = threading.Lock()
        self._stopped = False

    @property
    def execution_engine(self) -> str:
        return self._engine

    def num_slots(self) -> int:
        return self._executor.slots

    def submit_stage(self, stage, submissions) -> None:
        for spec, body, task_record in submissions:
            native = _make_native_task(body, spec, self._env)
            ticket = self._executor.submit(native, {
                "taskId": spec["taskId"], "jobId": spec["jobId"],
                "timeoutSeconds": spec.get("timeoutSeconds") or 0,
            })
            key = (spec["jobId"], spec["taskId"])
            with self._tickets_lock:
                self._tickets[key] = ticket
            stage_id = spec["stageId"]
            task_id = spec["taskId"]
            handler = self.completion_handler

            def on_done(t, key=key, stage_id=stage_id, task_id=task_id, handler=handler):
                self._route_completion(t, key, stage_id, task_id, handler)

            ticket.add_done_callback(on_done)

    def _route_completion(self, ticket, key, stage_id, task_id, handler) -> None:
        with self._tickets_lock:
            if self._tickets.get(key) is ticket:
                self._tickets.pop(key, None)
        if ticket.state == AbaroExecutionTicket.SUCCEEDED:
            handler(stage_id, task_id, ticket.execution_result, None, False)
        elif ticket.state == AbaroExecutionTicket.CANCELLED:
            handler(stage_id, task_id, None, None, True)
        else:
            handler(stage_id, task_id, None, ticket.failure, False)

    def cancel_job(self, job_id: int) -> None:
        with self._tickets_lock:
            tickets = [ticket for (jid, _), ticket in self._tickets.items() if jid == job_id]
        for ticket in tickets:
            ticket.request_cancel()

    def stop(self) -> None:
        if self._stopped:
            return
        self._stopped = True
        self._executor.shutdown(timeout=15.0)
_WORKER_BROADCAST_CACHE: dict = {}
_WORKER_SPILL_ROOT: str = ""


class AbaroBroadcast:
    def __init__(self, context, identifier: int, value):
        self._context = context
        self.id = identifier
        self._value = value

    @property
    def value(self):
        if self._value is _MISSING_SENTINEL:
            raise AbaroError("broadcast {} has no value on this node".format(self.id))
        return self._value

    def unpersist(self, blocking: bool = False) -> None:
        if self._context is not None:
            self._context._unregister_broadcast(self.id)

    def destroy(self, blocking: bool = False) -> None:
        self.unpersist(blocking)

    def _abaro_transport_marker(self):
        return {"kind": "broadcast", "id": self.id}

    def __repr__(self) -> str:
        size = _deep_size(self._value) if self._value is not _MISSING_SENTINEL else 0
        return "AbaroBroadcast(id={}, size={})".format(self.id, _human_bytes(size))


class _AbaroBroadcastProxy:
    def __init__(self, identifier: int):
        self.id = identifier

    @property
    def value(self):
        cached = _WORKER_BROADCAST_CACHE.get(self.id, _MISSING_SENTINEL)
        if cached is _MISSING_SENTINEL:
            raise AbaroError(
                "broadcast {} has not been distributed to this executor; "
                "the coordinator distributes broadcasts before stage submission".format(self.id)
            )
        return cached

    def _abaro_transport_marker(self):
        return {"kind": "broadcast", "id": self.id}

    def __repr__(self) -> str:
        return "AbaroBroadcastProxy(id={})".format(self.id)


def _resolve_transport_broadcast(spec: dict):
    return _AbaroBroadcastProxy(spec.get("id"))


def _resolve_transport_accumulator(spec: dict):
    return _AbaroTaskAccumulatorProxy(spec)


_TRANSPORT_RESOLVERS["broadcast"] = _resolve_transport_broadcast
_TRANSPORT_RESOLVERS["accumulator"] = _resolve_transport_accumulator


class _AbaroTaskAccumulatorProxy:
    def __init__(self, spec: dict):
        self.id = spec.get("id")
        self._spec = dict(spec)
        self._local = spec.get("zero")
        self._add_fn = _FUNCS.decode_function(spec["add"]) if spec.get("add") else None
        self._merge_fn = _FUNCS.decode_function(spec["merge"]) if spec.get("merge") else None

    def add(self, value) -> None:
        if self._add_fn is not None:
            self._local = self._add_fn(self._local, value)
        _task_accumulator_add(self.id, value)

    @property
    def value(self):
        return self._local

    def reset(self) -> None:
        self._local = self._spec.get("zero")

    def _abaro_transport_marker(self):
        return dict(self._spec)

    def __repr__(self) -> str:
        return "AbaroAccumulatorTaskProxy(id={}, value={!r})".format(self.id, self._local)


def _accumulator_add_sum(a, b):
    return a + b


def _accumulator_list_extend(a, b):
    result = list(a)
    result.append(b)
    return result


def _accumulator_list_concat(a, b):
    return list(a) + list(b)


class AbaroAccumulator:
    def __init__(self, context, initial, add_fn=None, merge_fn=None, name=None):
        self._context = context
        self.id = context._next_accumulator_id()
        self._value = initial
        self._zero = initial
        self._add_fn = add_fn or _accumulator_add_sum
        self._merge_fn = merge_fn or self._add_fn
        self.name = name

    @property
    def value(self):
        return self._value

    @value.setter
    def value(self, new_value):
        self._value = new_value

    def add(self, value) -> None:
        if _task_accumulator_add(self.id, value):
            return
        self._value = self._add_fn(self._value, value)

    def __iadd__(self, value):
        self.add(value)
        return self

    def reset(self, value=None) -> None:
        self._value = self._zero if value is None else value

    def is_zero(self) -> bool:
        return self._value == self._zero

    def _merge_task_values(self, values) -> None:
        for value in values:
            self._value = self._add_fn(self._value, value)

    def _abaro_transport_marker(self):
        return {
            "kind": "accumulator", "id": self.id, "zero": self._zero,
            "add": _FUNCS.encode_function(self._add_fn),
            "merge": _FUNCS.encode_function(self._merge_fn),
        }

    def __repr__(self) -> str:
        return "AbaroAccumulator(id={}, name={!r}, value={!r})".format(self.id, self.name, self._value)


class AbaroLongAccumulator(AbaroAccumulator):
    def __init__(self, context, name=None):
        super().__init__(context, 0, _accumulator_add_sum, _accumulator_add_sum, name)


class AbaroDoubleAccumulator(AbaroAccumulator):
    def __init__(self, context, name=None):
        super().__init__(context, 0.0, _accumulator_add_sum, _accumulator_add_sum, name)


class AbaroCollectionAccumulator(AbaroAccumulator):
    def __init__(self, context, name=None):
        super().__init__(context, [], _accumulator_list_extend, _accumulator_list_concat, name)

    @property
    def value(self):
        return list(self._value)
_RDD_ID_COUNTER = itertools.count(1)
_SHUFFLE_ID_COUNTER = itertools.count(1)


def _next_rdd_id() -> int:
    return next(_RDD_ID_COUNTER)


def _next_shuffle_id() -> int:
    return next(_SHUFFLE_ID_COUNTER)


class AbaroDependency:
    def __init__(self, parent):
        self.parent = parent

    def parent_partitions(self, child_index: int) -> list:
        return [child_index]


class AbaroOneToOneDependency(AbaroDependency):
    def __init__(self, parent):
        super().__init__(parent)
        if self.parent.getNumPartitions() < 1:
            raise AbaroError("one-to-one dependency requires a parent with at least one partition")


class AbaroCoalesceDependency(AbaroDependency):
    def __init__(self, parent, mapping: list):
        super().__init__(parent)
        self.mapping = mapping

    def parent_partitions(self, child_index: int) -> list:
        return self.mapping[child_index]


class AbaroRangeDependency(AbaroDependency):
    def __init__(self, parent, offset: int, count: int):
        super().__init__(parent)
        self.offset = offset
        self.count = count

    def parent_partitions(self, child_index: int) -> list:
        return [child_index - self.offset]


class AbaroShuffleDependency(AbaroDependency):
    def __init__(self, parent, partitioner, combiner=None):
        super().__init__(parent)
        self.partitioner = partitioner
        self.combiner = combiner
        self.shuffleId = next(_SHUFFLE_ID_COUNTER)

    def parent_partitions(self, child_index: int) -> list:
        return [child_index]


def _copy_value(value):
    return _WIRE.loads(_WIRE.dumps(value))


def _engine_guard(iterator, ctx, every: int = 512):
    count = 0
    for item in iterator:
        yield item
        count += 1
        if count >= every:
            count = 0
            if ctx.isStopped():
                raise AbaroTaskError("task cancelled while iterating a partition")


def _pair_split(item, source: str):
    if isinstance(item, tuple) and len(item) == 2:
        return item[0], item[1]
    raise AbaroTypeError(
        "{} requires (key, value) pair elements; got type {}".format(source, _type_name(item))
    )


class AbaroStatCounter:
    def __init__(self, state=None):
        count, mean, m2, low, high = state if state is not None else (0, 0.0, 0.0, None, None)
        self._count = count
        self._mean = mean
        self._m2 = m2
        self._min = low
        self._max = high

    @property
    def count(self) -> int:
        return self._count

    @property
    def mean(self) -> float:
        if self._count == 0:
            raise AbaroNoSuchElementError("mean() called on an empty RDD")
        return self._mean

    @property
    def sum(self) -> float:
        return self._mean * self._count

    @property
    def min(self):
        if self._count == 0:
            raise AbaroNoSuchElementError("min() called on an empty RDD")
        return self._min

    @property
    def max(self):
        if self._count == 0:
            raise AbaroNoSuchElementError("max() called on an empty RDD")
        return self._max

    @property
    def variance(self) -> float:
        if self._count < 2:
            raise AbaroNoSuchElementError("variance() requires at least two values")
        return self._m2 / (self._count - 1)

    @property
    def stdev(self) -> float:
        return math.sqrt(self.variance)

    @property
    def sampleStdev(self) -> float:
        return self.stdev

    @property
    def populationVariance(self) -> float:
        if self._count == 0:
            raise AbaroNoSuchElementError("variance() called on an empty RDD")
        return self._m2 / self._count

    def __repr__(self) -> str:
        return "AbaroStatCounter(count={}, mean={}, stdev={}, min={}, max={})".format(
            self._count, self._mean, self.stdev if self._count > 1 else 0.0, self._min, self._max)


class AbaroRDD:
    def __init__(self, context, dependencies, compute, num_partitions, partitioner=None, op_name="RDD"):
        self._context = context
        self._dependencies = list(dependencies)
        self._compute = compute
        self._num_partitions = num_partitions
        self._partitioner = partitioner
        self._id = _next_rdd_id()
        self._name = None
        self._opName = op_name
        self._storageLevel = None
        if context is not None:
            context._register_rdd(self)

    @property
    def context(self):
        return self._context

    @property
    def id(self) -> int:
        return self._id

    @property
    def name(self):
        return self._name

    def setName(self, name: str) -> "AbaroRDD":
        self._name = name
        if self._context is not None:
            self._context._block_manager.set_rdd_name(self._id, name or "rdd-{}".format(self._id))
        return self

    def getNumPartitions(self) -> int:
        return self._num_partitions

    @property
    def storageLevel(self):
        return self._storageLevel

    @property
    def isCached(self) -> bool:
        return self._storageLevel is not None

    def _default_shuffle_partitions(self) -> int:
        if self._context is None:
            return 2
        return self._context._default_shuffle_partitions()

    def _new_rdd(self, compute, dependencies, num_partitions, partitioner=None, op_name="RDD"):
        return AbaroRDD(self._context, dependencies, compute, num_partitions, partitioner, op_name)

    def map(self, f) -> "AbaroRDD":
        parent_compute = self._compute
        count = self._num_partitions

        def compute(ctx, idx):
            return (f(x) for x in _engine_guard(parent_compute(ctx, idx), ctx))

        return self._new_rdd(compute, [AbaroOneToOneDependency(self)], count, None, "Map")

    def flatMap(self, f) -> "AbaroRDD":
        parent_compute = self._compute
        count = self._num_partitions

        def compute(ctx, idx):
            for item in _engine_guard(parent_compute(ctx, idx), ctx):
                for produced in f(item):
                    yield produced

        return self._new_rdd(compute, [AbaroOneToOneDependency(self)], count, None, "FlatMap")

    def filter(self, f) -> "AbaroRDD":
        parent_compute = self._compute
        count = self._num_partitions

        def compute(ctx, idx):
            return (x for x in _engine_guard(parent_compute(ctx, idx), ctx) if f(x))

        return self._new_rdd(compute, [AbaroOneToOneDependency(self)], count, None, "Filter")

    def mapPartitions(self, f, preservesPartitioning: bool = False) -> "AbaroRDD":
        parent_compute = self._compute
        count = self._num_partitions

        def compute(ctx, idx):
            return f(_engine_guard(parent_compute(ctx, idx), ctx))

        partitioner = self._partitioner if preservesPartitioning else None
        return self._new_rdd(compute, [AbaroOneToOneDependency(self)], count, partitioner, "MapPartitions")

    def mapPartitionsWithIndex(self, f, preservesPartitioning: bool = False) -> "AbaroRDD":
        parent_compute = self._compute
        count = self._num_partitions

        def compute(ctx, idx):
            return f(idx, _engine_guard(parent_compute(ctx, idx), ctx))

        partitioner = self._partitioner if preservesPartitioning else None
        return self._new_rdd(compute, [AbaroOneToOneDependency(self)], count, partitioner, "MapPartitionsWithIndex")

    def foldByKey(self, zeroValue, op):
        return self.aggregateByKey(zeroValue, op, op)

    def keys(self) -> "AbaroRDD":
        return self.map(lambda item: _pair_split(item, "keys")[0])

    def values(self) -> "AbaroRDD":
        return self.map(lambda item: _pair_split(item, "values")[1])

    def mapValues(self, f) -> "AbaroRDD":
        parent_compute = self._compute
        count = self._num_partitions

        def compute(ctx, idx):
            for item in _engine_guard(parent_compute(ctx, idx), ctx):
                key, value = _pair_split(item, "mapValues")
                yield key, f(value)

        return self._new_rdd(compute, [AbaroOneToOneDependency(self)], count, self._partitioner, "MapValues")

    def flatMapValues(self, f) -> "AbaroRDD":
        parent_compute = self._compute
        count = self._num_partitions

        def compute(ctx, idx):
            for item in _engine_guard(parent_compute(ctx, idx), ctx):
                key, value = _pair_split(item, "flatMapValues")
                for produced in f(value):
                    yield key, produced

        return self._new_rdd(compute, [AbaroOneToOneDependency(self)], count, self._partitioner, "FlatMapValues")

    def keyBy(self, f) -> "AbaroRDD":
        return self.map(lambda x: (f(x), x))._rename("KeyBy")

    def _rename(self, op_name: str) -> "AbaroRDD":
        self._opName = op_name
        return self

    def distinct(self, numPartitions=None) -> "AbaroRDD":
        partitions = numPartitions or self._default_shuffle_partitions()
        partitioner = AbaroHashPartitioner(partitions)
        tagged = self.map(lambda x: (x, None))._rename("DistinctTag")
        buffer_bytes = self._context._shuffle_buffer_bytes() if self._context else 64 * 1024 * 1024

        def compute(ctx, idx):
            grouper = AbaroExternalGrouper(ctx.spillDir, buffer_bytes, merge_values=_distinct_merge)
            for key, _ in ctx.readInputBlocks():
                grouper.add(key, None)
            return (key for key, _ in grouper.result())

        dep = AbaroShuffleDependency(tagged, partitioner, (_distinct_create, _distinct_merge, _distinct_merge))
        return AbaroShuffledRDD(self._context, dep, compute, partitioner, "Distinct")

    def union(self, other) -> "AbaroRDD":
        return self._context.union([self, other])

    def intersection(self, other, numPartitions=None) -> "AbaroRDD":
        partitions = numPartitions or self._default_shuffle_partitions()
        partitioner = AbaroHashPartitioner(partitions)
        left = self.map(lambda x: (x, None))._rename("IntersectionLeft")
        right = other.map(lambda x: (x, None))._rename("IntersectionRight")
        buffer_bytes = self._context._shuffle_buffer_bytes() if self._context else 64 * 1024 * 1024
        return AbaroCoGroupedRDD(
            self._context, left, right, partitioner,
            lambda ctx, idx: _intersection_compute(ctx, idx, buffer_bytes), "Intersection"
        )

    def subtract(self, other, numPartitions=None) -> "AbaroRDD":
        partitions = numPartitions or self._default_shuffle_partitions()
        partitioner = AbaroHashPartitioner(partitions)
        left = self.map(lambda x: (x, None))._rename("SubtractLeft")
        right = other.map(lambda x: (x, None))._rename("SubtractRight")
        buffer_bytes = self._context._shuffle_buffer_bytes() if self._context else 64 * 1024 * 1024

        def compute(ctx, idx):
            for key, (lefts, rights) in _cogroup_compute(ctx, idx, buffer_bytes):
                if not rights:
                    for _ in lefts:
                        yield key

        return AbaroCoGroupedRDD(self._context, left, right, partitioner, compute, "Subtract")

    def cartesian(self, other) -> "AbaroRDD":
        left_compute = self._compute
        right_compute = other._compute
        left_count = self._num_partitions
        right_count = other._num_partitions

        def compute(ctx, idx):
            left_idx = idx // right_count
            right_idx = idx % right_count
            for left_item in left_compute(ctx, left_idx):
                for right_item in right_compute(ctx, right_idx):
                    yield left_item, right_item

        return self._new_rdd(compute, [AbaroOneToOneDependency(self), AbaroOneToOneDependency(other)],
                             left_count * right_count, None, "Cartesian")

    def zip(self, other) -> "AbaroRDD":
        if self._num_partitions != other.getNumPartitions():
            raise AbaroError(
                "zip requires equal partition counts, got {} and {}".format(
                    self._num_partitions, other.getNumPartitions()
                )
            )
        left_compute = self._compute
        right_compute = other._compute
        count = self._num_partitions

        def compute(ctx, idx):
            for left_item, right_item in _engine_guard(
                zip(left_compute(ctx, idx), right_compute(ctx, idx), strict=True), ctx
            ):
                yield left_item, right_item

        return self._new_rdd(compute, [AbaroOneToOneDependency(self), AbaroOneToOneDependency(other)],
                             count, None, "Zip")

    def zipWithIndex(self) -> "AbaroRDD":
        counts = self._context.runJob(self, _partition_count)
        offsets = []
        total = 0
        for count in counts:
            offsets.append(total)
            total += count
        parent_compute = self._compute
        partition_offsets = offsets

        def compute(ctx, idx):
            base = partition_offsets[idx]
            for position, item in enumerate(_engine_guard(parent_compute(ctx, idx), ctx)):
                yield item, base + position

        result = self._new_rdd(compute, [AbaroOneToOneDependency(self)], self._num_partitions, None,
                               "ZipWithIndex")
        result._zip_offsets = offsets
        return result

    def glom(self) -> "AbaroRDD":
        return self.mapPartitions(lambda it: [list(it)])._rename("Glom")

    def sample(self, withReplacement: bool, fraction: float, seed=None) -> "AbaroRDD":
        if not withReplacement and not 0.0 <= fraction <= 1.0:
            raise AbaroError("sample fraction must be within [0, 1] when sampling without replacement")
        if withReplacement and fraction < 0.0:
            raise AbaroError("sample fraction must be non-negative")
        actual_seed = seed if seed is not None else random.getrandbits(63)
        parent_compute = self._compute
        count = self._num_partitions

        def compute(ctx, idx):
            rng = random.Random((actual_seed & 0xFFFFFFFFFFFF) * 1000003 + idx)
            if withReplacement:
                for item in _engine_guard(parent_compute(ctx, idx), ctx):
                    draws = _poisson_draws(rng, fraction)
                    for _ in range(draws):
                        yield item
            else:
                for item in _engine_guard(parent_compute(ctx, idx), ctx):
                    if rng.random() < fraction:
                        yield item

        return self._new_rdd(compute, [AbaroOneToOneDependency(self)], count, None, "Sample")

    def randomSplit(self, weights, seed=None) -> list:
        total = float(sum(weights))
        if total <= 0:
            raise AbaroError("randomSplit weights must sum to a positive value")
        cumulative = []
        running = 0.0
        for weight in weights:
            running += float(weight) / total
            cumulative.append(running)
        cumulative[-1] = 1.0
        actual_seed = seed if seed is not None else random.getrandbits(63)
        indexed = self.zipWithIndex()
        results = []
        for index in range(len(weights)):
            results.append(indexed.filter(
                lambda kv, index=index: _random_split_bucket(kv[1], cumulative, actual_seed) == index
            ).map(lambda kv: kv[0])._rename("RandomSplit[{}]".format(index)))
        return results

    def groupBy(self, f, numPartitions=None) -> "AbaroRDD":
        return self.keyBy(f).groupByKey(numPartitions)

    def sortBy(self, f, ascending: bool = True, numPartitions=None) -> "AbaroRDD":
        return self.map(lambda x: (f(x), x)).sortByKey(ascending, numPartitions).map(lambda kv: kv[1])._rename("SortBy")

    def groupByKey(self, numPartitions=None) -> "AbaroRDD":
        partitions = numPartitions or self._current_partitioner_count()
        partitioner = AbaroHashPartitioner(partitions)
        buffer_bytes = self._context._shuffle_buffer_bytes() if self._context else 64 * 1024 * 1024

        def compute(ctx, idx):
            return _shuffled_group_compute(ctx, idx, buffer_bytes)

        dep = AbaroShuffleDependency(self, partitioner, None)
        return AbaroShuffledRDD(self._context, dep, compute, partitioner, "GroupByKey")

    def reduceByKey(self, op, numPartitions=None) -> "AbaroRDD":
        partitions = numPartitions or self._current_partitioner_count()
        partitioner = AbaroHashPartitioner(partitions)
        buffer_bytes = self._context._shuffle_buffer_bytes() if self._context else 64 * 1024 * 1024
        map_side = self._context.conf.getBool("abaro.shuffle.mapSideCombine") if self._context else True

        def compute(ctx, idx):
            return _shuffled_reduce_compute(ctx, idx, buffer_bytes, op)

        if map_side:
            combiner = (lambda v: v, lambda a, b: op(a, b), lambda a, b: op(a, b))
        else:
            combiner = None
        dep = AbaroShuffleDependency(self, partitioner, combiner)
        return AbaroShuffledRDD(self._context, dep, compute, partitioner, "ReduceByKey")

    def aggregateByKey(self, zeroValue, seqFunc, combFunc, numPartitions=None) -> "AbaroRDD":
        partitions = numPartitions or self._current_partitioner_count()
        partitioner = AbaroHashPartitioner(partitions)
        buffer_bytes = self._context._shuffle_buffer_bytes() if self._context else 64 * 1024 * 1024

        def compute(ctx, idx):
            return _shuffled_reduce_compute(ctx, idx, buffer_bytes, combFunc)

        def create_combiner(value):
            return seqFunc(_copy_value(zeroValue), value)

        combiner = (create_combiner, seqFunc, combFunc)
        dep = AbaroShuffleDependency(self, partitioner, combiner)
        return AbaroShuffledRDD(self._context, dep, compute, partitioner, "AggregateByKey")

    def combineByKey(self, createCombiner, mergeValue, mergeCombiner, numPartitions=None) -> "AbaroRDD":
        partitions = numPartitions or self._current_partitioner_count()
        partitioner = AbaroHashPartitioner(partitions)
        buffer_bytes = self._context._shuffle_buffer_bytes() if self._context else 64 * 1024 * 1024

        def compute(ctx, idx):
            return _shuffled_reduce_compute(ctx, idx, buffer_bytes, mergeCombiner)

        combiner = (createCombiner, mergeValue, mergeCombiner)
        dep = AbaroShuffleDependency(self, partitioner, combiner)
        return AbaroShuffledRDD(self._context, dep, compute, partitioner, "CombineByKey")

    def cogroup(self, other, numPartitions=None) -> "AbaroRDD":
        partitions = numPartitions or self._current_partitioner_count()
        partitioner = AbaroHashPartitioner(partitions)
        buffer_bytes = self._context._shuffle_buffer_bytes() if self._context else 64 * 1024 * 1024
        return AbaroCoGroupedRDD(
            self._context, self, other, partitioner,
            lambda ctx, idx: _cogroup_compute(ctx, idx, buffer_bytes), "CoGroup"
        )

    def join(self, other, numPartitions=None) -> "AbaroRDD":
        return self._pair_join(other, "inner", numPartitions)

    def leftOuterJoin(self, other, numPartitions=None) -> "AbaroRDD":
        return self._pair_join(other, "left", numPartitions)

    def rightOuterJoin(self, other, numPartitions=None) -> "AbaroRDD":
        return self._pair_join(other, "right", numPartitions)

    def fullOuterJoin(self, other, numPartitions=None) -> "AbaroRDD":
        return self._pair_join(other, "full", numPartitions)

    def _pair_join(self, other, join_type: str, numPartitions) -> "AbaroRDD":
        partitions = numPartitions or self._current_partitioner_count()
        partitioner = AbaroHashPartitioner(partitions)
        buffer_bytes = self._context._shuffle_buffer_bytes() if self._context else 64 * 1024 * 1024
        return AbaroCoGroupedRDD(
            self._context, self, other, partitioner,
            lambda ctx, idx: _join_emit_compute(ctx, idx, buffer_bytes, join_type),
            "Join[{}]".format(join_type),
        )

    def partitionBy(self, partitioner, numPartitions=None) -> "AbaroRDD":
        if isinstance(partitioner, AbaroPartitioner):
            chosen = partitioner
        elif callable(partitioner):
            chosen = AbaroCustomPartitioner(partitioner, numPartitions or self._default_shuffle_partitions())
        elif isinstance(partitioner, int):
            chosen = AbaroHashPartitioner(partitioner)
        else:
            raise AbaroError(
                "partitionBy expects an AbaroPartitioner, an int or a callable, got {}".format(_type_name(partitioner))
            )
        dep = AbaroShuffleDependency(self, chosen, None)
        return AbaroShuffledRDD(self._context, dep, _shuffled_passthrough_compute, chosen, "PartitionBy")

    def repartition(self, numPartitions: int) -> "AbaroRDD":
        if numPartitions == self._num_partitions and self._partitioner is not None:
            return self
        tagged = self.map(lambda x: (x, None))._rename("RepartitionTag")
        partitioner = AbaroHashPartitioner(numPartitions)
        dep = AbaroShuffleDependency(tagged, partitioner, None)
        shuffled = AbaroShuffledRDD(self._context, dep, _shuffled_passthrough_compute, partitioner, "Repartition")
        return shuffled.map(lambda kv: kv[0])._rename("Repartition")

    def coalesce(self, numPartitions: int, shuffle: bool = False) -> "AbaroRDD":
        if shuffle:
            return self.repartition(numPartitions)
        current = self._num_partitions
        if numPartitions >= current:
            return self
        if numPartitions < 1:
            raise AbaroError("coalesce requires at least one partition")
        base = current // numPartitions
        remainder = current % numPartitions
        mapping = []
        cursor = 0
        for index in range(numPartitions):
            size = base + (1 if index < remainder else 0)
            mapping.append(list(range(cursor, cursor + size)))
            cursor += size
        parent_compute = self._compute

        def compute(ctx, idx):
            for parent_index in mapping[idx]:
                for item in parent_compute(ctx, parent_index):
                    yield item

        dep = AbaroCoalesceDependency(self, mapping)
        return AbaroRDD(self._context, [dep], compute, numPartitions, None, "Coalesce")

    def sortByKey(self, ascending: bool = True, numPartitions=None, keyfunc=None) -> "AbaroRDD":
        partitions = numPartitions or self._current_partitioner_count()
        partitions = max(1, partitions)
        capacity = 100
        samples = self._context.runJob(self, _sample_keys_action(keyfunc, capacity))
        flat_samples = [sample for chunk in samples for sample in chunk]
        boundaries = _sample_range_boundaries(flat_samples, partitions)
        partitioner = AbaroRangePartitioner(partitions, boundaries, descending=not ascending)
        buffer_bytes = self._context._shuffle_buffer_bytes() if self._context else 64 * 1024 * 1024

        def compute(ctx, idx):
            return _sorted_records_compute(ctx, idx, buffer_bytes, keyfunc, not ascending)

        dep = AbaroShuffleDependency(self, partitioner, None)
        return AbaroShuffledRDD(self._context, dep, compute, partitioner, "SortByKey")

    def repartitionAndSortWithinPartitions(self, partitioner, ascending: bool = True, keyfunc=None) -> "AbaroRDD":
        if isinstance(partitioner, int):
            partitioner = AbaroHashPartitioner(partitioner)
        if not isinstance(partitioner, AbaroPartitioner):
            raise AbaroError("repartitionAndSortWithinPartitions requires an AbaroPartitioner or int")
        buffer_bytes = self._context._shuffle_buffer_bytes() if self._context else 64 * 1024 * 1024

        def compute(ctx, idx):
            return _sorted_records_compute(ctx, idx, buffer_bytes, keyfunc, not ascending)

        dep = AbaroShuffleDependency(self, partitioner, None)
        return AbaroShuffledRDD(self._context, dep, compute, partitioner, "RepartitionAndSortWithinPartitions")

    def _current_partitioner_count(self) -> int:
        if self._partitioner is not None:
            return self._partitioner.numPartitions
        return self._default_shuffle_partitions()


    def cache(self) -> "AbaroRDD":
        return self.persist(AbaroStorageLevel.MEMORY_ONLY)

    def persist(self, level=None) -> "AbaroRDD":
        target = level if level is not None else AbaroStorageLevel.MEMORY_ONLY
        if not isinstance(target, AbaroStorageLevel):
            target = AbaroStorageLevel.parse(str(level))
        self._storageLevel = target
        return self

    def unpersist(self, blocking: bool = False) -> "AbaroRDD":
        if self._storageLevel is not None:
            if self._context is not None:
                self._context._block_manager.remove_rdd(self._id)
            self._storageLevel = None
        return self

    def toLocalIterator(self):
        for partition in range(self._num_partitions):
            chunk = self._context.runJob(self, lambda it: list(it), partitions=[partition])
            for item in chunk[0]:
                yield item

    def collect(self) -> list:
        results = self._context.runJob(self, lambda it: list(it))
        return list(itertools.chain.from_iterable(results))

    def collectAsMap(self) -> dict:
        results = self._context.runJob(self, lambda it: list(it))
        mapping = {}
        for chunk in results:
            for key, value in chunk:
                mapping[key] = value
        return mapping

    def count(self) -> int:
        return sum(self._context.runJob(self, _partition_count))

    def isEmpty(self) -> bool:
        return len(self.take(1)) == 0

    def take(self, num: int) -> list:
        if num <= 0:
            return []
        items = []
        total_partitions = self._num_partitions
        partition = 0
        window = max(1, min(4, total_partitions))
        remaining = num
        while partition < total_partitions and len(items) < num:
            targets = [p for p in range(partition, min(partition + window, total_partitions))]
            results = self._context.runJob(self, lambda it, r=remaining: list(itertools.islice(it, r)),
                                           partitions=targets)
            for chunk in results:
                for item in chunk:
                    if len(items) >= num:
                        break
                    items.append(item)
                remaining = num - len(items)
            partition += window
            window = min(window * 4, max(1, total_partitions))
        return items[:num]

    def first(self):
        items = self.take(1)
        if not items:
            raise AbaroNoSuchElementError("first() called on an empty RDD")
        return items[0]

    def takeOrdered(self, num: int, key=None) -> list:
        if num <= 0:
            return []
        results = self._context.runJob(self, lambda it: heapq.nsmallest(num, it, key=key))
        return heapq.nsmallest(num, itertools.chain.from_iterable(results), key=key)

    def top(self, num: int, key=None) -> list:
        if num <= 0:
            return []
        results = self._context.runJob(self, lambda it: heapq.nlargest(num, it, key=key))
        return heapq.nlargest(num, itertools.chain.from_iterable(results), key=key)

    def reduce(self, f):
        results = self._context.runJob(self, lambda it: _reduce_partition(it, f))
        values = [value for found, value in results if found]
        if not values:
            raise AbaroNoSuchElementError("reduce() called on an empty RDD")
        return functools.reduce(f, values)

    def fold(self, zeroValue, op):
        results = self._context.runJob(self, lambda it: functools.reduce(op, it, _copy_value(zeroValue)))
        return functools.reduce(op, results, _copy_value(zeroValue))

    def aggregate(self, zeroValue, seqOp, combOp):
        results = self._context.runJob(self, lambda it: functools.reduce(seqOp, it, _copy_value(zeroValue)))
        return functools.reduce(combOp, results, _copy_value(zeroValue))

    def foreach(self, f) -> None:
        def consume(it):
            for item in it:
                f(item)
            return None
        self._context.runJob(self, consume)

    def foreachPartition(self, f) -> None:
        def consume(it):
            f(it)
            return None
        self._context.runJob(self, consume)

    def sum(self):
        return self.reduce(lambda a, b: a + b)

    def mean(self) -> float:
        return self.stats_mean()

    def stats(self) -> "AbaroStatCounter":
        def seq(acc, x):
            count, mean, m2, lo, hi = acc
            count, mean, m2 = _welford_update((count, mean, m2), x)
            return (count, mean, m2,
                    x if lo is None or x < lo else lo,
                    x if hi is None or x > hi else hi)

        def comb(a, b):
            count, mean, m2 = _welford_merge((a[0], a[1], a[2]), (b[0], b[1], b[2]))
            lows = [value for value in (a[3], b[3]) if value is not None]
            highs = [value for value in (a[4], b[4]) if value is not None]
            return (count, mean, m2, min(lows) if lows else None, max(highs) if highs else None)

        state = self.aggregate((0, 0.0, 0.0, None, None), seq, comb)
        return AbaroStatCounter(state)

    def stats_mean(self) -> float:
        total, count = self.aggregate((0, 0), lambda acc, x: (acc[0] + x, acc[1] + 1),
                                      lambda a, b: (a[0] + b[0], a[1] + b[1]))
        if count == 0:
            raise AbaroNoSuchElementError("mean() called on an empty RDD")
        return total / count

    def max(self):
        return self.reduce(lambda a, b: a if a >= b else b)

    def min(self):
        return self.reduce(lambda a, b: a if a <= b else b)

    def countByKey(self) -> collections.Counter:
        results = self._context.runJob(self, lambda it: collections.Counter(k for k, _ in it))
        total = collections.Counter()
        for chunk in results:
            total.update(chunk)
        return total

    def getStorageLevel(self):
        return self._storageLevel

    def histogram(self, buckets):
        if isinstance(buckets, int):
            if buckets < 1:
                raise AbaroError("bucket count must be at least 1")
            low = self.min()
            high = self.max()
            if low == high:
                return ([low, high], [self.count()])
            width = (high - low) / buckets
            boundaries = [low + index * width for index in range(buckets + 1)]
        else:
            boundaries = list(buckets)
            if len(boundaries) < 2:
                raise AbaroError("buckets must contain at least two boundaries")
            for index in range(len(boundaries) - 1):
                if boundaries[index] >= boundaries[index + 1]:
                    raise AbaroError("bucket boundaries must be strictly increasing")
        nbins = len(boundaries) - 1

        def count_bins(it):
            counts = [0] * nbins
            for value in it:
                if value is None:
                    continue
                position = bisect.bisect_right(boundaries, value) - 1
                if position < 0:
                    position = 0
                if position >= nbins:
                    position = nbins - 1
                counts[position] += 1
            return counts

        merged = [0] * nbins
        for chunk in self._context.runJob(self, count_bins):
            for index in range(nbins):
                merged[index] += chunk[index]
        return (boundaries, merged)

    def countByValue(self) -> collections.Counter:
        results = self._context.runJob(self, lambda it: collections.Counter(it))
        total = collections.Counter()
        for chunk in results:
            total.update(chunk)
        return total

    def lookup(self, key) -> list:
        partitioner = self._partitioner
        if partitioner is not None:
            partition = partitioner.partition(key)
            if 0 <= partition < self._num_partitions:
                targets = [partition]
            else:
                targets = []
        else:
            targets = list(range(self._num_partitions))
        if not targets:
            return []
        results = self._context.runJob(self, lambda it: [v for k, v in it if k == key], partitions=targets)
        return [value for chunk in results for value in chunk]

    def toDF(self, schema=None):
        session = self._context._session if self._context else None
        if session is None:
            raise AbaroSessionError("toDF requires an active AbaroSession")
        return session.createDataFrame(self, schema)

    def _describe(self, depth: int = 0, seen=None) -> list:
        if seen is None:
            seen = set()
        marker = id(self)
        if marker in seen or depth > 12:
            return ["{}<recursive>".format(self._opName)]
        seen = seen | {marker}
        cached = " [cached:{}]".format(self._storageLevel.name) if self._storageLevel else ""
        lines = ["{} partitions={}{}".format(self._describe_name(), self._num_partitions, cached)]
        for dep in self._dependencies:
            for line in dep.parent._describe(depth + 1, seen):
                lines.append("  " + line)
        return lines

    def _describe_name(self) -> str:
        base = self._name or "{}[{}]".format(self._opName, self._id)
        if self._partitioner is not None:
            base += " partitioner={}".format(type(self._partitioner).__name__)
        return base

    def __repr__(self) -> str:
        return "AbaroRDD[{}] {} partitions={}".format(self._id, self._opName, self._num_partitions)

    def __iter__(self):
        raise AbaroUnsupportedError("AbaroRDD is lazy; call collect() or toLocalIterator() to iterate values")


class AbaroShuffledRDD(AbaroRDD):
    def __init__(self, context, shuffle_dep, compute, partitioner, op_name="ShuffledRDD"):
        super().__init__(context, [shuffle_dep], compute, partitioner.numPartitions, partitioner, op_name)


class AbaroCoGroupedRDD(AbaroRDD):
    def __init__(self, context, left, right, partitioner, compute, op_name="CoGrouped"):
        left_tagged = left.map(lambda kv: (kv[0], (0, kv[1])))._rename("CoGroupLeft")
        right_tagged = right.map(lambda kv: (kv[0], (1, kv[1])))._rename("CoGroupRight")
        left_dep = AbaroShuffleDependency(left_tagged, partitioner, None)
        right_dep = AbaroShuffleDependency(right_tagged, partitioner, None)
        super().__init__(context, [left_dep, right_dep], compute, partitioner.numPartitions, partitioner, op_name)


def _partition_count(it) -> int:
    total = 0
    for _ in it:
        total += 1
    return total


def _sample_keys_action(keyfunc, capacity: int):
    def action(it):
        keys = []
        seen = 0
        for item in it:
            key, _ = _pair_split(item, "sortByKey")
            if keyfunc is not None:
                key = keyfunc(key)
            seen += 1
            if len(keys) < capacity:
                keys.append(key)
            else:
                position = random.randrange(seen)
                if position < capacity:
                    keys[position] = key
        return keys
    return action


def _reduce_partition(it, f):
    first = None
    seen = False
    for item in it:
        if not seen:
            first = item
            seen = True
        else:
            first = f(first, item)
    if not seen:
        return (False, None)
    return (True, first)


def _poisson_draws(rng: random.Random, mean: float) -> int:
    if mean <= 0.0:
        return 0
    if mean < 30.0:
        threshold = math.exp(-mean)
        probability = 1.0
        count = -1
        while probability > threshold:
            count += 1
            probability *= rng.random()
        return count
    return max(0, int(rng.gauss(mean, math.sqrt(mean)) + 0.5))


def _random_split_bucket(index: int, cumulative: list, seed: int) -> int:
    draw = (_stable_hash_int((seed, index)) & 0xFFFFFFFFFFFF) / float(1 << 48)
    for position, bound in enumerate(cumulative):
        if draw < bound:
            return position
    return len(cumulative) - 1


def _distinct_create(value):
    return None


def _distinct_merge(a, b):
    return None


def _cogroup_compute(ctx, idx, buffer_bytes):
    grouper = AbaroExternalGrouper(ctx.spillDir, buffer_bytes, merge_values=None)
    for key, tagged in ctx.readInputBlocks():
        grouper.add(key, tagged)
    for key, tagged_values in grouper.result():
        left_values = [value for side, value in tagged_values if side == 0]
        right_values = [value for side, value in tagged_values if side == 1]
        yield key, (left_values, right_values)


def _intersection_compute(ctx, idx, buffer_bytes):
    for key, (lefts, rights) in _cogroup_compute(ctx, idx, buffer_bytes):
        if lefts and rights:
            yield key


def _shuffled_passthrough_compute(ctx, idx):
    return ctx.readInputBlocks()


def _shuffled_group_compute(ctx, idx, buffer_bytes):
    grouper = AbaroExternalGrouper(ctx.spillDir, buffer_bytes, merge_values=None)
    for key, value in ctx.readInputBlocks():
        grouper.add(key, value)
    return ((key, values) for key, values in grouper.result())


def _shuffled_reduce_compute(ctx, idx, buffer_bytes, merge_fn):
    grouper = AbaroExternalGrouper(ctx.spillDir, buffer_bytes, merge_values=merge_fn)
    for key, value in ctx.readInputBlocks():
        grouper.add(key, value)
    return ((key, state) for key, state in grouper.result())


def _sorted_records_compute(ctx, idx, buffer_bytes, key_fn, reverse):
    sorter = AbaroExternalSorter(
        ctx.spillDir, buffer_bytes,
        aux_fn=(lambda record: key_fn(record[0])) if key_fn is not None else (lambda record: record[0]),
    )
    return sorter.sorted(ctx.readInputBlocks(), reverse=reverse)


def _join_emit_compute(ctx, idx, buffer_bytes, join_type):
    for key, (lefts, rights) in _cogroup_compute(ctx, idx, buffer_bytes):
        if join_type == "inner":
            for left_value in lefts:
                for right_value in rights:
                    yield key, (left_value, right_value)
        elif join_type == "left":
            for left_value in lefts:
                if rights:
                    for right_value in rights:
                        yield key, (left_value, right_value)
                else:
                    yield key, (left_value, None)
        elif join_type == "right":
            for right_value in rights:
                if lefts:
                    for left_value in lefts:
                        yield key, (left_value, right_value)
                else:
                    yield key, (None, right_value)
        elif join_type == "full":
            if lefts and rights:
                for left_value in lefts:
                    for right_value in rights:
                        yield key, (left_value, right_value)
            elif lefts:
                for left_value in lefts:
                    yield key, (left_value, None)
            elif rights:
                for right_value in rights:
                    yield key, (None, right_value)


def _semi_join_compute(ctx, idx, buffer_bytes):
    for key, (lefts, rights) in _cogroup_compute(ctx, idx, buffer_bytes):
        if rights:
            for left_value in lefts:
                yield key, left_value


def _anti_join_compute(ctx, idx, buffer_bytes):
    for key, (lefts, rights) in _cogroup_compute(ctx, idx, buffer_bytes):
        if not rights:
            for left_value in lefts:
                yield key, left_value
def _parse_master(master: str):
    if not isinstance(master, str) or not master:
        raise AbaroConfigurationError("master URL must be a non-empty string")
    if master == "local":
        return ("local", 1)
    if master.startswith("local[") and master.endswith("]"):
        inner = master[6:-1].strip()
        if inner == "*":
            return ("local", _cpu_slots())
        if inner.isdigit() and int(inner) > 0:
            return ("local", int(inner))
        raise AbaroConfigurationError(
            "unsupported local master {}; use local, local[N] or local[*]".format(master)
        )
    if master.startswith("cluster://"):
        address = master[len("cluster://"):].strip()
        host, port = _parse_host_port(address)
        return ("cluster", (host, port))
    if master == "cluster":
        raise AbaroConfigurationError(
            "master 'cluster' requires abaro.cluster.address (host:port) to be configured"
        )
    raise AbaroConfigurationError(
        "unsupported master URL {}; supported: local, local[N], local[*], cluster://host:port".format(master)
    )


def _parse_host_port(address: str):
    if not address:
        raise AbaroConfigurationError("cluster address must be host:port")
    if ":" not in address:
        raise AbaroConfigurationError("cluster address must be host:port, got {!r}".format(address))
    host, port_text = address.rsplit(":", 1)
    try:
        port = int(port_text)
    except ValueError:
        raise AbaroConfigurationError("cluster port must be integer, got {!r}".format(port_text)) from None
    if not host or not 1 <= port <= 65535:
        raise AbaroConfigurationError("invalid cluster address {!r}".format(address))
    return host, port


def _resolve_input_files(paths, recursive: bool = False) -> list:
    files = []
    items = [paths] if isinstance(paths, str) else list(paths or [])
    for item in items:
        if not isinstance(item, str):
            raise AbaroError("textFile paths must be strings, got {}".format(_type_name(item)))
        matches = sorted(glob.glob(item)) if any(ch in item for ch in "*?[") else [item]
        for match in matches:
            if os.path.isdir(match):
                for entry in sorted(os.listdir(match)):
                    if entry.startswith(".") or entry.startswith("_"):
                        continue
                    full = os.path.join(match, entry)
                    if os.path.isfile(full):
                        files.append(full)
                    elif recursive and os.path.isdir(full):
                        files.extend(_resolve_input_files(full, True))
            elif os.path.isfile(match):
                files.append(match)
            else:
                raise AbaroError("input path {} does not exist".format(match))
    return files


_TEXT_SPLIT_TARGET_BYTES = 64 * 1024 * 1024


def _plan_text_partitions(file_specs: list, min_partitions) -> list:
    total = sum(size for _, size, _ in file_specs)
    if min_partitions and min_partitions > 0:
        target = max(1, total // min_partitions)
    else:
        target = _TEXT_SPLIT_TARGET_BYTES
    partitions: list = []
    current: list = []
    current_bytes = 0
    for path, size, is_gz in file_specs:
        if is_gz:
            if current:
                partitions.append(current)
                current = []
                current_bytes = 0
            partitions.append([(path, 0, max(size, 1), True)])
            continue
        if size == 0:
            if current:
                partitions.append(current)
                current = []
                current_bytes = 0
            partitions.append([(path, 0, 0, False)])
            continue
        piece = max(1, target)
        start = 0
        while start < size:
            end = min(size, start + piece)
            split_length = end - start
            if current and current_bytes + split_length > target:
                partitions.append(current)
                current = []
                current_bytes = 0
            current.append((path, start, end, False))
            current_bytes += split_length
            start = end
    if current:
        partitions.append(current)
    return partitions if partitions else [[]]


def _decode_line_bytes(line: bytes, encoding: str) -> str:
    if line.endswith(b"\r"):
        line = line[:-1]
    try:
        return line.decode(encoding)
    except UnicodeDecodeError as exc:
        raise AbaroError("failed to decode text line with {}: {}".format(encoding, exc)) from None


def _read_text_range(path: str, start: int, end: int, encoding: str):
    carry = b""
    with open(path, "rb") as handle:
        if start > 0:
            handle.seek(start - 1)
            if handle.read(1) != b"\n":
                handle.readline()
        else:
            handle.seek(0)
        next_line_start = handle.tell()
        while next_line_start < end:
            chunk = handle.read(min(262144, end - next_line_start + 65536))
            if not chunk:
                break
            data = carry + chunk
            lines = data.split(b"\n")
            carry = lines.pop()
            for line in lines:
                line_start = next_line_start
                next_line_start = line_start + len(line) + 1
                if line_start >= end:
                    return
                yield _decode_line_bytes(line, encoding)
                if next_line_start >= end:
                    return
        if carry and next_line_start < end:
            yield _decode_line_bytes(carry, encoding)


def _read_text_gzip(path: str, encoding: str):
    with gzip.open(path, "rt", encoding=encoding, newline="") as handle:
        for line in handle:
            if line.endswith("\n"):
                line = line[:-1]
            if line.endswith("\r"):
                line = line[:-1]
            yield line


def _file_text_compute(ctx, idx, partitions_spec, encoding):
    for path, start, end, is_gz in partitions_spec[idx]:
        if is_gz:
            for line in _read_text_gzip(path, encoding):
                yield line
        else:
            for line in _read_text_range(path, start, end, encoding):
                yield line


def _file_pairs_compute(ctx, idx, partitions_spec, encoding):
    for path, start, end, is_gz in partitions_spec[idx]:
        if is_gz:
            with gzip.open(path, "rt", encoding=encoding, newline="") as handle:
                content = handle.read()
        else:
            with open(path, "rb") as handle:
                handle.seek(start)
                content = handle.read(max(0, end - start)).decode(encoding)
        yield path, content


def _range_compute(ctx, idx, specs, step):
    start, stop = specs[idx]
    for value in range(start, stop, step):
        yield value


def _union_compute(ctx, idx, segments):
    for compute_fn, offset, count in segments:
        if offset <= idx < offset + count:
            for item in compute_fn(ctx, idx - offset):
                yield item
            return


class AbaroContext:
    def __init__(self, session):
        self._session = session
        self.conf = session.conf
        self.appId = session.appId
        self._stopped = False
        self._rdds: "weakref.WeakValueDictionary[int, AbaroRDD]" = weakref.WeakValueDictionary()
        self._broadcast_registry: dict = {}
        self._accumulator_registry: dict = {}
        self._broadcast_counter = itertools.count(1)
        self._accumulator_counter = itertools.count(1)
        self._persistent_rdds: dict = {}
        self._thread_properties = threading.local()
        master_kind, master_value = _parse_master(self.conf.get("abaro.master"))
        self._master_kind = master_kind
        self._cluster_address = master_value if master_kind == "cluster" else None
        configured_parallelism = self.conf.getInt("abaro.default.parallelism")
        if master_kind == "local":
            self._default_parallelism = configured_parallelism or master_value
        else:
            self._default_parallelism = configured_parallelism or 2
        if master_kind == "local":
            self._backend = AbaroLocalSchedulerBackend(self, session._store)
        else:
            self._backend = AbaroClusterSchedulerBackend(self)
            if configured_parallelism <= 0:
                self._default_parallelism = max(2, self._backend.num_slots())
        self._block_manager = session._block_manager
        self._scheduler = AbaroDAGScheduler(
            self, self._backend, session._block_manager, session._monitor, session._event_log
        )
        self._backend.completion_handler = self._scheduler.on_task_completion

    @property
    def scheduler(self):
        return self._scheduler

    @property
    def blockManager(self):
        return self._block_manager

    @property
    def sparkContext(self):
        return self

    @property
    def defaultParallelism(self) -> int:
        return self._default_parallelism

    @property
    def master(self) -> str:
        return self.conf.get("abaro.master")

    @property
    def masterKind(self) -> str:
        return self._master_kind

    @property
    def version(self) -> str:
        return __version__

    @property
    def applicationId(self) -> str:
        return self.appId

    @property
    def executionEngine(self) -> str:
        if isinstance(self._backend, AbaroLocalSchedulerBackend):
            return self._backend.execution_engine
        return "cluster"

    def _register_rdd(self, rdd) -> None:
        self._rdds[rdd._id] = rdd

    def _next_accumulator_id(self) -> int:
        return next(self._accumulator_counter)

    def _shuffle_buffer_bytes(self) -> int:
        return int(self.conf.getFloat("abaro.shuffle.sortBufferMB") * 1024 * 1024)

    def _default_shuffle_partitions(self) -> int:
        configured = self.conf.getInt("abaro.sql.shufflePartitions")
        if configured > 0:
            return configured
        return max(2, min(2 * self._default_parallelism, 256))

    def parallelize(self, data, numPartitions=None) -> AbaroRDD:
        self._ensure_live()
        items = list(data)
        partitions = numPartitions or self._default_parallelism
        if not isinstance(partitions, int) or partitions < 1:
            raise AbaroError("numPartitions must be a positive integer, got {!r}".format(numPartitions))
        total = len(items)
        slices = []
        for index in range(partitions):
            start = total * index // partitions
            stop = total * (index + 1) // partitions
            slices.append(items[start:stop])

        def compute(ctx, idx):
            return iter(slices[idx])

        rdd = AbaroRDD(self, [], compute, partitions, None, "ParallelCollection")
        rdd.setName("ParallelCollection[{}]".format(rdd.id))
        return rdd

    def range(self, start, end=None, step=1, numPartitions=None) -> AbaroRDD:
        self._ensure_live()
        if end is None:
            start, end = 0, start
        if step == 0:
            raise AbaroError("range step must not be zero")
        if step > 0:
            count = max(0, (end - start + step - 1) // step)
        else:
            count = max(0, (start - end - step - 1) // (-step))
        partitions = numPartitions or self._default_parallelism
        specs = []
        for index in range(partitions):
            low = count * index // partitions
            high = count * (index + 1) // partitions
            specs.append((start + low * step, start + high * step))

        def compute(ctx, idx):
            return _range_compute(ctx, idx, specs, step)

        return AbaroRDD(self, [], compute, partitions, None, "Range")

    def textFile(self, paths, minPartitions=None, encoding="utf-8") -> AbaroRDD:
        self._ensure_live()
        files = _resolve_input_files(paths)
        if not files:
            raise AbaroError("no input files found for {!r}".format(paths))
        file_specs = []
        for path in files:
            is_gz = path.endswith(".gz")
            size = os.path.getsize(path)
            file_specs.append((path, size, is_gz))
        partitions_spec = _plan_text_partitions(file_specs, minPartitions)

        def compute(ctx, idx):
            return _file_text_compute(ctx, idx, partitions_spec, encoding)

        rdd = AbaroRDD(self, [], compute, len(partitions_spec), None, "TextFile")
        rdd.setName("TextFile[{}]".format(rdd.id))
        return rdd

    def wholeTextFiles(self, paths, minPartitions=None, encoding="utf-8") -> AbaroRDD:
        self._ensure_live()
        files = _resolve_input_files(paths)
        if not files:
            raise AbaroError("no input files found for {!r}".format(paths))
        file_specs = [(path, os.path.getsize(path), path.endswith(".gz")) for path in files]
        partitions_spec = _plan_text_partitions(file_specs, minPartitions)

        def compute(ctx, idx):
            return _file_pairs_compute(ctx, idx, partitions_spec, encoding)

        return AbaroRDD(self, [], compute, len(partitions_spec), None, "WholeTextFiles")

    def union(self, rdds) -> AbaroRDD:
        self._ensure_live()
        if isinstance(rdds, AbaroRDD):
            rdds = [rdds]
        rdd_list = list(rdds)
        if not rdd_list:
            raise AbaroError("union requires at least one RDD")
        segments = []
        dependencies = []
        total = 0
        for rdd in rdd_list:
            if rdd._context is not self:
                raise AbaroError("union requires RDDs from the same AbaroContext")
            segments.append((rdd._compute, total, rdd._num_partitions))
            dependencies.append(AbaroRangeDependency(rdd, total, rdd._num_partitions))
            total += rdd._num_partitions

        def compute(ctx, idx):
            return _union_compute(ctx, idx, segments)

        return AbaroRDD(self, dependencies, compute, total, None, "Union")

    def broadcast(self, value) -> AbaroBroadcast:
        self._ensure_live()
        _WIRE.dumps(value)
        identifier = next(self._broadcast_counter)
        broadcast = AbaroBroadcast(self, identifier, value)
        self._broadcast_registry[identifier] = broadcast
        return broadcast

    def accumulator(self, initial, add_fn=None, merge_fn=None, name=None) -> AbaroAccumulator:
        self._ensure_live()
        accumulator = AbaroAccumulator(self, initial, add_fn, merge_fn, name)
        self._accumulator_registry[accumulator.id] = accumulator
        return accumulator

    def longAccumulator(self, name=None) -> AbaroLongAccumulator:
        accumulator = AbaroLongAccumulator(self, name)
        self._accumulator_registry[accumulator.id] = accumulator
        return accumulator

    def doubleAccumulator(self, name=None) -> AbaroDoubleAccumulator:
        accumulator = AbaroDoubleAccumulator(self, name)
        self._accumulator_registry[accumulator.id] = accumulator
        return accumulator

    def collectionAccumulator(self, name=None) -> AbaroCollectionAccumulator:
        accumulator = AbaroCollectionAccumulator(self, name)
        self._accumulator_registry[accumulator.id] = accumulator
        return accumulator

    def _unregister_broadcast(self, identifier: int) -> None:
        self._broadcast_registry.pop(identifier, None)
        if isinstance(self._backend, AbaroClusterSchedulerBackend):
            self._backend.remove_broadcast(identifier)

    def runJob(self, rdd, func, partitions=None, description=None) -> list:
        self._ensure_live()
        if rdd._context is not self:
            raise AbaroError("runJob requires an RDD built from the same AbaroContext")
        if not callable(func):
            raise AbaroError("runJob func must be callable")

        def action(ctx, iterator):
            return func(iterator)

        props = self._collect_thread_properties()
        return self._scheduler.runJob(
            rdd, action, partitions, description or props.get("description"), props
        )

    def setJobGroup(self, groupId: str, description: str = "", interruptOnCancel: bool = False) -> None:
        properties = self._thread_properties_state()
        properties["jobGroup"] = groupId
        properties["description"] = description

    def setJobDescription(self, description: str) -> None:
        self._thread_properties_state()["description"] = description

    def setLocalProperty(self, key: str, value) -> None:
        self._thread_properties_state()[key] = value

    def getLocalProperty(self, key: str):
        return self._thread_properties_state().get(key)

    def clearJobGroup(self) -> None:
        properties = getattr(self._thread_properties, "properties", None)
        if properties:
            properties.pop("jobGroup", None)
            properties.pop("description", None)

    def cancelJobGroup(self, groupId: str) -> None:
        self._scheduler.cancelJobGroup(groupId)

    def cancelAllJobs(self) -> None:
        self._scheduler.cancelAllJobs()

    def _thread_properties_state(self) -> dict:
        properties = getattr(self._thread_properties, "properties", None)
        if properties is None:
            properties = {}
            self._thread_properties.properties = properties
        return properties

    def _collect_thread_properties(self) -> dict:
        properties = getattr(self._thread_properties, "properties", None)
        return dict(properties) if properties else {}

    def getPersistentRDDs(self) -> dict:
        return {
            rdd_id: rdd for rdd_id, rdd in self._rdds.items() if rdd._storageLevel is not None
        }

    def statusTracker(self):
        return self._session.statusTracker

    def _ensure_live(self) -> None:
        if self._stopped:
            raise AbaroContextError("AbaroContext has been stopped; create a new session")

    def stop(self) -> None:
        if self._stopped:
            return
        self._stopped = True
        self._scheduler.stop()
        self._block_manager.cleanup()
        self._broadcast_registry.clear()
        self._accumulator_registry.clear()
        self._rdds.clear()
class AbaroProtocol:
    MAGIC = b"ABRP"
    VERSION = 1
    HEADER = struct.Struct(">4sBBHQI")
    HEADER_SIZE = HEADER.size

    HELLO = 1
    AUTH_CHALLENGE = 2
    AUTH_RESPONSE = 3
    AUTH_OK = 4
    AUTH_FAIL = 5
    REGISTER_WORKER = 10
    REGISTER_WORKER_ACK = 11
    REGISTER_DRIVER = 12
    REGISTER_DRIVER_ACK = 13
    HEARTBEAT = 20
    HEARTBEAT_ACK = 21
    SUBMIT_STAGE = 30
    STAGE_ACCEPTED = 31
    TASK_BODY = 32
    TASK_BODY_ACK = 33
    TASK_RUN = 34
    TASK_RESULT = 35
    TASK_CANCEL = 36
    JOB_CANCEL = 40
    CANCEL_ACK = 41
    STORE_BROADCAST = 50
    BROADCAST_ACK = 51
    REMOVE_BROADCAST = 52
    WORKER_STATUS_EVENT = 60
    SHUTDOWN = 70
    SHUTDOWN_ACK = 71
    STATUS_REQ = 80
    STATUS_RESP = 81
    PING = 90
    PONG = 91
    FETCH_BLOCK = 100
    FETCH_BLOCK_RESP = 101

    NAMES = {
        1: "HELLO", 2: "AUTH_CHALLENGE", 3: "AUTH_RESPONSE", 4: "AUTH_OK", 5: "AUTH_FAIL",
        10: "REGISTER_WORKER", 11: "REGISTER_WORKER_ACK", 12: "REGISTER_DRIVER", 13: "REGISTER_DRIVER_ACK",
        20: "HEARTBEAT", 21: "HEARTBEAT_ACK", 30: "SUBMIT_STAGE", 31: "STAGE_ACCEPTED",
        32: "TASK_BODY", 33: "TASK_BODY_ACK", 34: "TASK_RUN", 35: "TASK_RESULT", 36: "TASK_CANCEL",
        40: "JOB_CANCEL", 41: "CANCEL_ACK", 50: "STORE_BROADCAST", 51: "BROADCAST_ACK",
        52: "REMOVE_BROADCAST", 60: "WORKER_STATUS_EVENT", 70: "SHUTDOWN", 71: "SHUTDOWN_ACK",
        80: "STATUS_REQ", 81: "STATUS_RESP", 90: "PING", 91: "PONG",
        100: "FETCH_BLOCK", 101: "FETCH_BLOCK_RESP",
    }

    @classmethod
    def name(cls, code: int) -> str:
        return cls.NAMES.get(code, "MSG_{}".format(code))


class AbaroConnection:
    def __init__(self, sock: socket.socket, name: str = "connection",
                 max_message_bytes: int = 256 * 1024 * 1024):
        self._sock = sock
        self.name = name
        self.max_message_bytes = max(1024 * 1024, max_message_bytes)
        self._send_lock = threading.Lock()
        self._closed = False
        self._recv_buffer = bytearray()

    def set_timeout(self, seconds: float) -> None:
        self._sock.settimeout(max(0.001, seconds) if seconds and seconds > 0 else None)

    def send(self, msg_type: int, payload) -> None:
        data = _WIRE.dumps(payload if payload is not None else {})
        if len(data) > self.max_message_bytes:
            raise AbaroProtocolError(
                "outgoing message {} is {} which exceeds the limit {}".format(
                    AbaroProtocol.name(msg_type), _human_bytes(len(data)),
                    _human_bytes(self.max_message_bytes)
                )
            )
        crc = zlib.crc32(data) & 0xFFFFFFFF
        header = AbaroProtocol.HEADER.pack(AbaroProtocol.MAGIC, AbaroProtocol.VERSION,
                                           msg_type, 0, len(data), crc)
        try:
            with self._send_lock:
                self._sock.sendall(header + data)
        except OSError as exc:
            self._closed = True
            raise AbaroNetworkError("failed to send {} on {}: {}".format(
                AbaroProtocol.name(msg_type), self.name, exc)) from None

    def recv(self):
        header = self._read_exact(AbaroProtocol.HEADER_SIZE)
        magic, version, msg_type, flags, length, crc = AbaroProtocol.HEADER.unpack(header)
        if magic != AbaroProtocol.MAGIC:
            self._closed = True
            raise AbaroProtocolError(
                "invalid frame magic on {}; peer is not speaking the Abaro protocol".format(self.name)
            )
        if version != AbaroProtocol.VERSION:
            self._closed = True
            raise AbaroProtocolError(
                "unsupported protocol version {} on {} (expected {})".format(version, self.name, AbaroProtocol.VERSION)
            )
        if length > self.max_message_bytes:
            self._closed = True
            raise AbaroProtocolError(
                "incoming message {} of {} exceeds the limit {}".format(
                    AbaroProtocol.name(msg_type), _human_bytes(length), _human_bytes(self.max_message_bytes)
                )
            )
        payload = self._read_exact(length)
        if (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
            self._closed = True
            raise AbaroProtocolError("frame from {} failed the CRC check".format(self.name))
        return msg_type, _WIRE.loads(payload)

    def recv_expect(self, expected_type: int):
        msg_type, payload = self.recv()
        if msg_type != expected_type:
            self._closed = True
            raise AbaroProtocolError(
                "unexpected message {} on {} (expected {})".format(
                    AbaroProtocol.name(msg_type), self.name, AbaroProtocol.name(expected_type)
                )
            )
        return payload

    def _read_exact(self, count: int) -> bytes:
        while len(self._recv_buffer) < count:
            try:
                chunk = self._sock.recv(max(65536, count - len(self._recv_buffer)))
            except socket.timeout:
                raise AbaroTimeoutError(
                    "timed out reading {} bytes from {}".format(count, self.name)
                ) from None
            except OSError as exc:
                self._closed = True
                raise AbaroNetworkError("connection {} lost: {}".format(self.name, exc)) from None
            if not chunk:
                self._closed = True
                raise AbaroNetworkError(
                    "connection {} closed by peer while {} bytes were expected".format(
                        self.name, count - len(self._recv_buffer)
                    )
                )
            self._recv_buffer.extend(chunk)
        result = bytes(self._recv_buffer[:count])
        del self._recv_buffer[:count]
        return result

    @property
    def closed(self) -> bool:
        return self._closed

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        with contextlib.suppress(OSError):
            self._sock.shutdown(socket.SHUT_RDWR)
        with contextlib.suppress(OSError):
            self._sock.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback_text):
        self.close()
        return False


def _hmac_hex(token: str, nonce: str) -> str:
    return hmac.new(token.encode("utf-8"), nonce.encode("utf-8"), hashlib.sha256).hexdigest()


def _perform_server_handshake(conn: AbaroConnection, token: str, require_auth: bool,
                              allowed_roles=("worker", "driver", "client")) -> dict:
    hello = conn.recv_expect(AbaroProtocol.HELLO)
    role = hello.get("role")
    if role not in allowed_roles:
        conn.send(AbaroProtocol.AUTH_FAIL, {"message": "role {!r} is not accepted here".format(role)})
        raise AbaroProtocolError("peer announced unsupported role {!r}".format(role))
    if hello.get("version") != __version__:
        conn.send(AbaroProtocol.AUTH_FAIL, {
            "message": "version mismatch: peer {} vs coordinator {}".format(hello.get("version"), __version__)
        })
        raise AbaroProtocolError(
            "peer {} runs version {} while this node runs {}".format(role, hello.get("version"), __version__)
        )
    if not require_auth:
        conn.send(AbaroProtocol.AUTH_OK, {"insecure": True})
        return hello
    if not token:
        conn.send(AbaroProtocol.AUTH_FAIL, {"message": "server has no token configured"})
        raise AbaroAuthenticationError("authentication is required but no token is configured")
    server_nonce = _uuid_hex()
    conn.send(AbaroProtocol.AUTH_CHALLENGE, {"nonce": server_nonce})
    response = conn.recv_expect(AbaroProtocol.AUTH_RESPONSE)
    expected = _hmac_hex(token, server_nonce)
    provided = response.get("hmac") or ""
    if not hmac.compare_digest(expected, provided):
        conn.send(AbaroProtocol.AUTH_FAIL, {"message": "invalid authentication response"})
        raise AbaroAuthenticationError("peer {} failed the authentication challenge".format(role))
    client_nonce = response.get("nonce") or ""
    conn.send(AbaroProtocol.AUTH_OK, {"hmac": _hmac_hex(token, client_nonce)})
    return hello


def _perform_client_handshake(conn: AbaroConnection, role: str, token: str,
                              info: dict | None = None) -> None:
    conn.send(AbaroProtocol.HELLO, {"role": role, "version": __version__, "info": info or {}})
    msg_type, payload = conn.recv()
    if msg_type == AbaroProtocol.AUTH_FAIL:
        raise AbaroAuthenticationError("peer rejected the connection: {}".format(payload.get("message")))
    if msg_type == AbaroProtocol.AUTH_OK:
        return
    if msg_type != AbaroProtocol.AUTH_CHALLENGE:
        raise AbaroProtocolError(
            "unexpected handshake message {} from peer".format(AbaroProtocol.name(msg_type))
        )
    if not token:
        raise AbaroAuthenticationError("peer requires authentication but no token was provided")
    client_nonce = _uuid_hex()
    conn.send(AbaroProtocol.AUTH_RESPONSE, {
        "hmac": _hmac_hex(token, payload.get("nonce") or ""), "nonce": client_nonce,
    })
    msg_type, ack = conn.recv()
    if msg_type == AbaroProtocol.AUTH_FAIL:
        raise AbaroAuthenticationError("authentication rejected: {}".format(ack.get("message")))
    if msg_type != AbaroProtocol.AUTH_OK:
        raise AbaroProtocolError(
            "unexpected handshake result {} from peer".format(AbaroProtocol.name(msg_type))
        )
    expected = _hmac_hex(token, client_nonce)
    provided = ack.get("hmac") or ""
    if not hmac.compare_digest(expected, provided):
        raise AbaroAuthenticationError("peer could not prove knowledge of the shared token")


def _make_ssl_server_context(cert_path: str, key_path: str) -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_cert_chain(cert_path, key_path)
    return context


def _make_ssl_client_context(ca_path: str) -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.check_hostname = False
    if ca_path:
        context.load_verify_locations(ca_path)
        context.verify_mode = ssl.CERT_REQUIRED
    else:
        context.verify_mode = ssl.CERT_NONE
    return context


def _open_client_connection(address, token: str, role: str, info: dict | None = None,
                            connect_timeout: float = 10.0, ssl_ca: str = "",
                            max_message_bytes: int = 256 * 1024 * 1024,
                            request_timeout: float | None = None) -> AbaroConnection:
    host, port = address
    try:
        sock = socket.create_connection((host, port), timeout=connect_timeout)
    except OSError as exc:
        raise AbaroNetworkError(
            "cannot connect to {} at {}:{}: {}".format(role, host, port, exc)
        ) from None
    try:
        if ssl_ca:
            sock = _make_ssl_client_context(ssl_ca).wrap_socket(sock)
        sock.settimeout(request_timeout if request_timeout else connect_timeout)
        conn = AbaroConnection(sock, name="{}->{}:{}".format(role, host, port),
                               max_message_bytes=max_message_bytes)
        _perform_client_handshake(conn, role, token, info)
        return conn
    except BaseException:
        with contextlib.suppress(OSError):
            sock.close()
        raise
class AbaroCoordinator:
    _MAX_BODIES = 2048

    def __init__(self, host: str, port: int, token: str = "", require_auth: bool = True,
                 conf: AbaroConf | None = None, ssl_cert: str = "", ssl_key: str = ""):
        self._conf = conf or AbaroConf(load_env=False)
        self._host = host
        self._port = port
        self._token = token or self._conf.get("abaro.cluster.token")
        self._require_auth = require_auth and self._conf.getBool("abaro.cluster.requireAuth")
        self._ssl_cert = ssl_cert or self._conf.get("abaro.cluster.sslCert")
        self._ssl_key = ssl_key or self._conf.get("abaro.cluster.sslKey")
        self._ssl_context = _make_ssl_server_context(self._ssl_cert, self._ssl_key) if self._ssl_cert and self._ssl_key else None
        self._worker_timeout_ms = int(self._conf.getFloat("abaro.coordinator.workerTimeoutSeconds") * 1000)
        self._heartbeat_grace_ms = 2000
        self._max_message_bytes = self._conf.getInt("abaro.rpc.maxMessageSizeMB") * 1024 * 1024
        self._request_timeout = self._conf.getFloat("abaro.rpc.requestTimeoutSeconds")
        self._backlog = self._conf.getInt("abaro.rpc.socketBacklog")
        self._lock = threading.RLock()
        self._condition = threading.Condition(self._lock)
        self._workers: dict = {}
        self._stages: dict = {}
        self._task_queue: collections.deque = collections.deque()
        self._bodies: collections.OrderedDict = collections.OrderedDict()
        self._broadcasts: dict = {}
        self._broadcast_acks: dict = {}
        self._driver_conns: dict = {}
        self._started_at = 0
        self._running = False
        self._server_socket: socket.socket | None = None
        self._threads: list = []
        self._connection_threads: list = []
        self._tasks_dispatched = 0
        self._tasks_completed = 0
        self._tasks_failed = 0

    @property
    def address(self) -> tuple:
        return (self._host, self._port)

    @property
    def running(self) -> bool:
        return self._running

    def start(self) -> None:
        if self._running:
            return
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((self._host, self._port))
        server.listen(self._backlog)
        actual_port = server.getsockname()[1]
        self._port = actual_port
        self._server_socket = server
        self._running = True
        self._started_at = _now_ms()
        accept_thread = threading.Thread(target=self._accept_loop, name="abaro-coordinator-accept", daemon=True)
        accept_thread.start()
        self._threads.append(accept_thread)
        scheduler_thread = threading.Thread(target=self._schedule_loop, name="abaro-coordinator-scheduler", daemon=True)
        scheduler_thread.start()
        self._threads.append(scheduler_thread)
        monitor_thread = threading.Thread(target=self._failure_loop, name="abaro-coordinator-monitor", daemon=True)
        monitor_thread.start()
        self._threads.append(monitor_thread)
        _ABARO_LOG.info("coordinator listening on %s:%s", self._host, self._port)

    def wait_until_stopped(self) -> None:
        while self._running:
            time.sleep(0.2)

    def stop(self, notify_workers: bool = True) -> None:
        if not self._running:
            return
        self._running = False
        with self._condition:
            self._condition.notify_all()
        with self._lock:
            worker_conns = [record["conn"] for record in self._workers.values()]
            driver_conns = list(self._driver_conns.values())
            self._workers.clear()
            self._driver_conns.clear()
        if notify_workers:
            for conn in worker_conns:
                with contextlib.suppress(AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError,
                                         AbaroSerializationError, AbaroAuthenticationError):
                    conn.send(AbaroProtocol.SHUTDOWN, {"reason": "coordinator stopping"})
        for conn in worker_conns + driver_conns:
            conn.close()
        if self._server_socket is not None:
            with contextlib.suppress(OSError):
                self._server_socket.close()
        for thread in self._threads:
            thread.join(2.0)

    def _accept_loop(self) -> None:
        while self._running:
            try:
                client_sock, address = self._server_socket.accept()
            except OSError:
                if self._running:
                    time.sleep(0.1)
                continue
            client_sock.settimeout(self._request_timeout)
            raw_conn = AbaroConnection(client_sock, name="coordinator<-{}".format(address),
                                        max_message_bytes=self._max_message_bytes)
            if self._ssl_context is not None:
                try:
                    client_sock = self._ssl_context.wrap_socket(client_sock, server_side=True)
                    raw_conn = AbaroConnection(client_sock, name="coordinator<-{}".format(address),
                                                max_message_bytes=self._max_message_bytes)
                except (ssl.SSLError, OSError):
                    raw_conn.close()
                    continue
            thread = threading.Thread(
                target=self._handle_connection, args=(raw_conn, address),
                name="abaro-coordinator-conn-{}".format(address), daemon=True,
            )
            thread.start()
            self._connection_threads.append(thread)

    def _handle_connection(self, conn: AbaroConnection, address) -> None:
        try:
            hello = _perform_server_handshake(conn, self._token, self._require_auth)
        except (AbaroNetworkError, AbaroProtocolError, AbaroAuthenticationError, AbaroTimeoutError,
                AbaroSerializationError) as exc:
            _ABARO_LOG.warning("rejected connection from %s: %s", address, exc)
            conn.close()
            return
        role = hello.get("role")
        try:
            if role == "worker":
                self._serve_worker(conn, hello)
            elif role == "driver":
                self._serve_driver(conn, hello)
            else:
                self._serve_operator(conn)
        except AbaroTimeoutError:
            return
        except (AbaroNetworkError, AbaroProtocolError, AbaroSerializationError) as exc:
            _ABARO_LOG.info("connection ended: %s", exc)
        finally:
            conn.close()
            self._cleanup_connection(conn)

    def _cleanup_connection(self, conn: AbaroConnection) -> None:
        with self._lock:
            dead_workers = []
            for worker_id, record in self._workers.items():
                if record["conn"] is conn:
                    dead_workers.append(worker_id)
            for worker_id in dead_workers:
                self._mark_worker_lost_locked(worker_id, "connection closed")
            dead_drivers = [app_id for app_id, driver_conn in self._driver_conns.items() if driver_conn is conn]
            for app_id in dead_drivers:
                self._driver_conns.pop(app_id, None)
                self._cancel_driver_stages_locked(conn)

    def _serve_worker(self, conn: AbaroConnection, hello: dict) -> None:
        info = hello.get("info") or {}
        worker_id = info.get("id") or "worker-{}".format(_uuid_hex()[:8])
        with self._lock:
            existing = self._workers.get(worker_id)
            if existing is not None and existing["conn"] is not conn:
                self._mark_worker_lost_locked(worker_id, "worker re-registered")
            record = {
                "id": worker_id, "conn": conn, "host": info.get("host") or "unknown",
                "dataPort": int(info.get("dataPort") or 0), "cores": int(info.get("cores") or 1),
                "memoryMB": int(info.get("memoryMB") or 0), "freeSlots": int(info.get("cores") or 1),
                "state": "ALIVE", "lastHeartbeat": _now_ms(), "stats": {},
                "bodies": set(), "runningTasks": {},
            }
            self._workers[worker_id] = record
        conn.send(AbaroProtocol.REGISTER_WORKER_ACK, {
            "workerId": worker_id, "version": __version__, "coordinatorStartedAt": self._started_at,
        })
        with self._lock:
            for body_id, body_bytes in self._bodies.items():
                self._send_task_body(conn, body_id, body_bytes)
            for broadcast_id, entry in self._broadcasts.items():
                self._send_broadcast(conn, broadcast_id, entry["data"], entry["compressed"])
        self._notify_worker_table()
        while self._running:
            msg_type, payload = conn.recv()
            if msg_type == AbaroProtocol.HEARTBEAT:
                with self._lock:
                    record["lastHeartbeat"] = _now_ms()
                    record["stats"] = payload.get("stats") or {}
                conn.send(AbaroProtocol.HEARTBEAT_ACK, {"at": _now_ms()})
            elif msg_type == AbaroProtocol.TASK_RESULT:
                self._handle_worker_task_result(conn, payload)
            elif msg_type == AbaroProtocol.TASK_BODY_ACK:
                with self._lock:
                    record["bodies"].add(payload.get("bodyId"))
                with self._condition:
                    self._condition.notify_all()
            elif msg_type == AbaroProtocol.BROADCAST_ACK:
                with self._condition:
                    acked = self._broadcast_acks.get(payload.get("id"))
                    if acked is not None and worker_id is not None:
                        acked.add(worker_id)
                    self._condition.notify_all()
            elif msg_type == AbaroProtocol.PING:
                conn.send(AbaroProtocol.PONG, {"at": _now_ms()})
            elif msg_type == AbaroProtocol.SHUTDOWN_ACK:
                break
            else:
                raise AbaroProtocolError(
                    "worker {} sent unexpected message {}".format(worker_id, AbaroProtocol.name(msg_type))
                )

    def _handle_worker_task_result(self, conn: AbaroConnection, payload: dict) -> None:
        stage_id = payload.get("stageId")
        task_id = payload.get("taskId")
        ok = bool(payload.get("ok"))
        with self._lock:
            worker_id = None
            for candidate_id, record in self._workers.items():
                if record["conn"] is conn:
                    worker_id = candidate_id
                    break
            if worker_id is not None:
                record = self._workers[worker_id]
                record["runningTasks"].pop(task_id, None)
                record["freeSlots"] = min(record["cores"], record["freeSlots"] + 1)
                if ok:
                    self._tasks_completed += 1
                else:
                    self._tasks_failed += 1
            stage = self._stages.get(stage_id)
            if stage is not None and task_id in stage["tasks"]:
                entry = stage["tasks"][task_id]
                entry["state"] = "DONE" if ok else "FAILED"
                entry["workerId"] = worker_id
                if not ok:
                    error = payload.get("error") or {}
                    if error.get("kind") == "missing_body" and worker_id is not None:
                        worker_record = self._workers.get(worker_id)
                        if worker_record is not None:
                            worker_record["bodies"].discard(entry.get("bodyId"))
            if stage is not None:
                stage["jobResults"] = stage.get("jobResults", 0) + 1
            driver_conn = stage.get("driverConn") if stage else None
        with self._condition:
            self._condition.notify_all()
        if driver_conn is not None and driver_conn is not conn:
            with contextlib.suppress(AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError,
                                      AbaroSerializationError):
                driver_conn.send(AbaroProtocol.TASK_RESULT, payload)

    def _serve_driver(self, conn: AbaroConnection, hello: dict) -> None:
        info = hello.get("info") or {}
        app_id = info.get("appId") or "app-{}".format(_uuid_hex()[:8])
        with self._lock:
            self._driver_conns[app_id] = conn
            worker_table = self._worker_table_locked()
        conn.send(AbaroProtocol.REGISTER_DRIVER_ACK, {
            "appId": app_id, "version": __version__, "workers": worker_table,
        })
        while self._running:
            msg_type, payload = conn.recv()
            if msg_type == AbaroProtocol.SUBMIT_STAGE:
                self._handle_stage_submission(conn, payload)
            elif msg_type == AbaroProtocol.JOB_CANCEL:
                self._handle_job_cancel(payload.get("jobId"))
                conn.send(AbaroProtocol.CANCEL_ACK, {"jobId": payload.get("jobId")})
            elif msg_type == AbaroProtocol.STORE_BROADCAST:
                broadcast_id = payload.get("id")
                data = payload.get("data")
                compressed = bool(payload.get("compressed"))
                with self._condition:
                    self._broadcasts[broadcast_id] = {"data": data, "compressed": compressed}
                    self._broadcast_acks[broadcast_id] = set()
                    for record in self._workers.values():
                        if record["state"] == "ALIVE":
                            self._send_broadcast(record["conn"], broadcast_id, data, compressed)
                deadline = _mono_ms() + int(self._request_timeout * 1000)
                with self._condition:
                    while True:
                        alive_ids = {record["id"] for record in self._workers.values()
                                     if record["state"] == "ALIVE"}
                        acked = self._broadcast_acks.get(broadcast_id, set())
                        if acked >= alive_ids or _mono_ms() > deadline:
                            break
                        self._condition.wait(0.2)
                    stored = len(self._broadcast_acks.get(broadcast_id, set()))
                conn.send(AbaroProtocol.BROADCAST_ACK, {"id": broadcast_id, "workers": stored})
            elif msg_type == AbaroProtocol.REMOVE_BROADCAST:
                broadcast_id = payload.get("id")
                with self._lock:
                    self._broadcasts.pop(broadcast_id, None)
                    for record in self._workers.values():
                        if record["state"] == "ALIVE":
                            with contextlib.suppress(Exception):
                                record["conn"].send(AbaroProtocol.REMOVE_BROADCAST, {"id": broadcast_id})
                conn.send(AbaroProtocol.BROADCAST_ACK, {"id": broadcast_id, "removed": True})
            elif msg_type == AbaroProtocol.PING:
                conn.send(AbaroProtocol.PONG, {"at": _now_ms()})
            elif msg_type == AbaroProtocol.SHUTDOWN:
                self.stop(notify_workers=True)
                break
            else:
                raise AbaroProtocolError(
                    "driver {} sent unexpected message {}".format(app_id, AbaroProtocol.name(msg_type))
                )

    def _handle_stage_submission(self, conn: AbaroConnection, payload: dict) -> None:
        stage_id = payload.get("stageId")
        bodies = payload.get("bodies") or {}
        with self._lock:
            for body_id, body_bytes in bodies.items():
                is_new = body_id not in self._bodies
                self._bodies[body_id] = body_bytes
                self._bodies.move_to_end(body_id)
                while len(self._bodies) > self._MAX_BODIES:
                    self._bodies.popitem(last=False)
                if is_new:
                    for record in self._workers.values():
                        if record["state"] == "ALIVE" and body_id not in record["bodies"]:
                            self._send_task_body(record["conn"], body_id, body_bytes)
            stage = self._stages.get(stage_id)
            if stage is None:
                stage = {"stageId": stage_id, "jobId": payload.get("jobId"),
                         "driverConn": conn, "maxFailures": payload.get("maxFailures", 4),
                         "tasks": {}, "submittedAt": _now_ms()}
                self._stages[stage_id] = stage
            else:
                stage["driverConn"] = conn
                stage["maxFailures"] = payload.get("maxFailures", stage["maxFailures"])
            for task in payload.get("tasks") or []:
                task_id = task["taskId"]
                existing = stage["tasks"].get(task_id)
                if existing is not None and existing["state"] == "DONE":
                    continue
                entry = {"taskId": task_id, "stageId": stage_id, "jobId": payload.get("jobId"),
                         "bodyId": task.get("bodyId"), "specBytes": task.get("specBytes"),
                         "timeoutSeconds": task.get("timeoutSeconds") or 0,
                         "attempt": task.get("attempt", 0),
                         "preferredHosts": task.get("preferredHosts") or [],
                         "state": "PENDING", "workerId": None}
                stage["tasks"][task_id] = entry
                self._task_queue.append(entry)
            worker_table = self._worker_table_locked()
            jobs_queued = len(self._task_queue)
            self._condition.notify_all()
        try:
            conn.send(AbaroProtocol.STAGE_ACCEPTED, {
                "stageId": stage_id, "jobsQueued": jobs_queued, "workers": worker_table,
            })
        except (AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError, AbaroSerializationError):
            return

    def _handle_job_cancel(self, job_id) -> None:
        with self._lock:
            stage_ids = [sid for sid, stage in self._stages.items() if stage.get("jobId") == job_id]
            for stage_id in stage_ids:
                stage = self._stages[stage_id]
                for task_id, entry in list(stage["tasks"].items()):
                    if entry["state"] == "PENDING":
                        entry["state"] = "CANCELLED"
                    elif entry["state"] == "RUNNING":
                        worker = self._workers.get(entry.get("workerId"))
                        if worker is not None:
                            with contextlib.suppress(Exception):
                                worker["conn"].send(AbaroProtocol.TASK_CANCEL, {"taskId": task_id})
            self._task_queue = collections.deque(
                entry for entry in self._task_queue if entry.get("jobId") != job_id
            )

    def _cancel_driver_stages_locked(self, conn: AbaroConnection) -> None:
        stage_ids = [sid for sid, stage in self._stages.items() if stage.get("driverConn") is conn]
        for stage_id in stage_ids:
            stage = self._stages.pop(stage_id)
            for task_id, entry in stage["tasks"].items():
                if entry["state"] == "RUNNING":
                    worker = self._workers.get(entry.get("workerId"))
                    if worker is not None:
                        with contextlib.suppress(Exception):
                            worker["conn"].send(AbaroProtocol.TASK_CANCEL, {"taskId": task_id})
            self._task_queue = collections.deque(
                entry for entry in self._task_queue if entry.get("stageId") != stage_id
            )

    def _serve_operator(self, conn: AbaroConnection) -> None:
        while self._running:
            msg_type, payload = conn.recv()
            if msg_type == AbaroProtocol.STATUS_REQ:
                conn.send(AbaroProtocol.STATUS_RESP, self.status())
            elif msg_type == AbaroProtocol.PING:
                conn.send(AbaroProtocol.PONG, {"at": _now_ms()})
            elif msg_type == AbaroProtocol.SHUTDOWN:
                conn.send(AbaroProtocol.SHUTDOWN_ACK, {})
                self.stop(notify_workers=True)
                break
            else:
                raise AbaroProtocolError(
                    "operator sent unexpected message {}".format(AbaroProtocol.name(msg_type))
                )

    def _send_task_body(self, conn: AbaroConnection, body_id, body_bytes) -> None:
        with contextlib.suppress(AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError,
                                 AbaroSerializationError):
            conn.send(AbaroProtocol.TASK_BODY, {"bodyId": body_id, "data": body_bytes})

    def _send_broadcast(self, conn: AbaroConnection, broadcast_id, data, compressed: bool) -> None:
        with contextlib.suppress(AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError,
                                 AbaroSerializationError):
            conn.send(AbaroProtocol.STORE_BROADCAST, {
                "id": broadcast_id, "data": data, "compressed": compressed,
            })

    def _schedule_loop(self) -> None:
        while self._running:
            with self._condition:
                self._condition.wait(0.1)
                remaining = collections.deque()
                while self._task_queue:
                    entry = self._task_queue.popleft()
                    worker = self._pick_worker_locked(entry)
                    if worker is None:
                        remaining.append(entry)
                    else:
                        self._dispatch_task_locked(worker, entry)
                self._task_queue = remaining
                for stage_id in [sid for sid, stage in self._stages.items()
                                 if stage.get("jobResults", 0) >= len(stage["tasks"])
                                 and stage["tasks"]]:
                    self._stages.pop(stage_id, None)

    def _pick_worker_locked(self, entry: dict):
        candidates = [record for record in self._workers.values()
                      if record["state"] == "ALIVE" and record["freeSlots"] > 0
                      and entry["bodyId"] in record["bodies"]]
        if not candidates:
            return None
        preferred = [record for record in candidates if record["host"] in entry["preferredHosts"]]
        pool = preferred or candidates
        return min(pool, key=lambda record: (record["freeSlots"], record["id"]))

    def _dispatch_task_locked(self, worker: dict, entry: dict) -> None:
        entry["state"] = "RUNNING"
        entry["workerId"] = worker["id"]
        worker["freeSlots"] -= 1
        worker["runningTasks"][entry["taskId"]] = entry
        self._tasks_dispatched += 1
        try:
            worker["conn"].send(AbaroProtocol.TASK_RUN, {
                "taskId": entry["taskId"], "stageId": entry["stageId"], "jobId": entry["jobId"],
                "attempt": entry["attempt"], "bodyId": entry["bodyId"],
                "specBytes": entry["specBytes"], "timeoutSeconds": entry["timeoutSeconds"],
            })
        except (AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError, AbaroSerializationError):
            self._mark_worker_lost_locked(worker["id"], "failed to dispatch task")

    def _failure_loop(self) -> None:
        while self._running:
            time.sleep(2.0)
            now = _now_ms()
            with self._lock:
                for worker_id in [wid for wid, record in self._workers.items()
                                  if record["state"] == "ALIVE"
                                  and now - record["lastHeartbeat"] > self._worker_timeout_ms]:
                    self._mark_worker_lost_locked(worker_id, "heartbeat timed out")

    def _mark_worker_lost_locked(self, worker_id: str, reason: str) -> None:
        record = self._workers.get(worker_id)
        if record is None or record["state"] != "ALIVE":
            return
        record["state"] = "LOST"
        lost_tasks = list(record["runningTasks"].items())
        record["runningTasks"] = {}
        driver_payloads = []
        for task_id, entry in lost_tasks:
            entry["state"] = "FAILED"
            stage = self._stages.get(entry.get("stageId"))
            driver_conn = stage.get("driverConn") if stage else None
            failure = {
                "stageId": entry.get("stageId"), "taskId": task_id, "jobId": entry.get("jobId"),
                "attempt": entry.get("attempt", 0), "ok": False,
                "workerHost": record["host"], "workerDataPort": record["dataPort"],
                "error": {"kind": "worker_lost",
                          "message": "worker {} was lost ({}); the task will be retried".format(worker_id, reason)},
            }
            if driver_conn is not None:
                driver_payloads.append((driver_conn, failure))
        with contextlib.suppress(Exception):
            record["conn"].close()
        for driver_conn, failure in driver_payloads:
            with contextlib.suppress(AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError,
                                     AbaroSerializationError):
                driver_conn.send(AbaroProtocol.TASK_RESULT, failure)
        self._notify_worker_table()

    def _worker_table_locked(self) -> list:
        return [
            {"id": record["id"], "host": record["host"], "dataPort": record["dataPort"],
             "cores": record["cores"], "memoryMB": record["memoryMB"], "state": record["state"],
             "freeSlots": record["freeSlots"], "runningTasks": len(record["runningTasks"]),
             "bodiesCached": len(record["bodies"]), "lastHeartbeat": record["lastHeartbeat"],
             "stats": record["stats"]}
            for record in self._workers.values()
        ]

    def _notify_worker_table(self) -> None:
        with self._lock:
            table = self._worker_table_locked()
            driver_conns = list(self._driver_conns.values())
        for conn in driver_conns:
            with contextlib.suppress(AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError,
                                     AbaroSerializationError):
                conn.send(AbaroProtocol.WORKER_STATUS_EVENT, {"workers": table})

    def status(self) -> dict:
        with self._lock:
            return {
                "version": __version__,
                "startedAt": self._started_at,
                "uptimeSeconds": round((_now_ms() - self._started_at) / 1000.0, 1) if self._started_at else 0,
                "host": self._host,
                "port": self._port,
                "authRequired": self._require_auth,
                "tls": self._ssl_context is not None,
                "workers": self._worker_table_locked(),
                "drivers": len(self._driver_conns),
                "stagesTracked": len(self._stages),
                "queuedTasks": len(self._task_queue),
                "bodiesCached": len(self._bodies),
                "broadcastsCached": len(self._broadcasts),
                "tasksDispatched": self._tasks_dispatched,
                "tasksCompleted": self._tasks_completed,
                "tasksFailed": self._tasks_failed,
            }
def _read_status_rss_mb() -> float:
    try:
        with open("/proc/self/status", "r", encoding="ascii") as handle:
            for line in handle:
                if line.startswith("VmRSS:"):
                    return round(int(line.split()[1]) / 1024.0, 1)
    except OSError:
        return 0.0
    return 0.0


class AbaroWorker:
    _MAX_BODIES = 1024

    def __init__(self, coordinator_address, token: str = "", worker_id: str = "",
                 cores: int = 0, memory_mb: int = 0, data_port: int = 0, spill_dir: str = "",
                 advertise_host: str = "", conf: AbaroConf | None = None,
                 task_execution: str = "processes"):
        self._conf = conf or AbaroConf()
        self._address = coordinator_address
        self._token = token or self._conf.get("abaro.cluster.token")
        self._id = worker_id or self._conf.get("abaro.worker.id") or "worker-{}".format(_uuid_hex()[:8])
        self._cores = cores or self._conf.getInt("abaro.worker.cores") or _cpu_slots()
        self._memory_mb = memory_mb or self._conf.getInt("abaro.worker.memoryMB")
        self._advertise_host = advertise_host or self._conf.get("abaro.cluster.advertiseHost") or _local_socket_ip()
        self._task_execution = task_execution if task_execution in ("processes", "threads") else \
            self._conf.get("abaro.worker.taskExecution")
        root = spill_dir or self._conf.get("abaro.worker.spillDir") or os.path.join(
            tempfile.gettempdir(), "abaro-worker-{}".format(self._id)
        )
        self._store = AbaroBlockStore(root)
        self._max_message_bytes = self._conf.getInt("abaro.rpc.maxMessageSizeMB") * 1024 * 1024
        self._request_timeout = self._conf.getFloat("abaro.rpc.requestTimeoutSeconds")
        self._connect_timeout = self._conf.getFloat("abaro.rpc.connectTimeoutSeconds")
        self._heartbeat_interval = self._conf.getFloat("abaro.worker.heartbeatIntervalSeconds")
        self._ssl_ca = self._conf.get("abaro.cluster.sslCA")
        self._running = False
        self._shutdown_requested = False
        self._conn: AbaroConnection | None = None
        self._data_server: socket.socket | None = None
        self._data_port = 0
        self._threads: list = []
        self._tickets: dict = {}
        self._tickets_lock = threading.Lock()
        self._body_cache: dict = {}
        self._completed_tasks = 0
        self._failed_tasks = 0
        message_limit = self._max_message_bytes
        self._env = AbaroExecutionEnvironment(
            shuffle_dir=self._store.shuffle_dir, cache_dir=self._store.cache_dir,
            spill_dir=self._store.spill_dir, fetcher_factory=self._fetch_block,
            compress=self._conf.getBool("abaro.shuffle.compress"),
            compress_level=self._conf.getInt("abaro.shuffle.compressLevel"),
            combine_flush_bytes=int(self._conf.getFloat("abaro.shuffle.combineFlushMB") * 1024 * 1024),
            block_chunk_bytes=max(1024 * 1024, min(message_limit - 32 * 1024 * 1024, 128 * 1024 * 1024)),
            stop_check_records=self._conf.getInt("abaro.task.stopCheckRecords"),
            label=self._id,
        )
        if self._task_execution == "processes":
            self._executor = AbaroForkExecutor(self._cores, label=self._id)
        else:
            self._executor = AbaroThreadExecutor(self._cores, label=self._id)
        self._fetch_clients: dict = {}
        self._fetch_peer_locks: dict = {}
        self._fetch_lock = threading.Lock()

    @property
    def workerId(self) -> str:
        return self._id

    @property
    def address(self) -> tuple:
        return (self._advertise_host, self._data_port)

    def run(self, connect_timeout_seconds: float = 60.0) -> int:
        self._running = True
        self._start_data_server()
        deadline = _mono_ms() + int(connect_timeout_seconds * 1000)
        while not self._shutdown_requested:
            try:
                self._connect()
            except (AbaroNetworkError, AbaroProtocolError, AbaroAuthenticationError, AbaroTimeoutError,
                    AbaroSerializationError) as exc:
                if self._shutdown_requested:
                    break
                if _mono_ms() > deadline:
                    _ABARO_LOG.error("worker %s could not reach coordinator: %s", self._id, exc)
                    self._stop_executor()
                    return 2
                _ABARO_LOG.warning("worker %s waiting for coordinator: %s", self._id, exc)
                time.sleep(1.0)
                continue
            try:
                self._serve_coordinator()
            except (AbaroNetworkError, AbaroProtocolError, AbaroSerializationError) as exc:
                _ABARO_LOG.warning("worker %s lost coordinator connection: %s", self._id, exc)
                if self._shutdown_requested:
                    break
                time.sleep(1.0)
            except AbaroTimeoutError:
                continue
        self._drain_tasks()
        self._stop_executor()
        return 0 if not self._shutdown_requested else 0

    def request_shutdown(self) -> None:
        self._shutdown_requested = True
        conn = self._conn
        if conn is not None:
            with contextlib.suppress(AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError):
                conn.send(AbaroProtocol.SHUTDOWN, {"workerId": self._id})
            conn.close()
        self._executor.cancel_all()

    def _connect(self) -> None:
        conn = _open_client_connection(
            self._address, self._token, "worker",
            info={"id": self._id, "cores": self._cores, "memoryMB": self._memory_mb,
                  "dataPort": self._data_port, "host": self._advertise_host,
                  "taskExecution": self._task_execution, "version": __version__},
            connect_timeout=self._connect_timeout, ssl_ca=self._ssl_ca,
            max_message_bytes=self._max_message_bytes, request_timeout=None,
        )
        conn.set_timeout(0)
        self._conn = conn
        ack = conn.recv_expect(AbaroProtocol.REGISTER_WORKER_ACK)
        self._id = ack.get("workerId") or self._id
        _ABARO_LOG.info("worker %s registered with coordinator at %s", self._id, self._address)
        heartbeat = threading.Thread(target=self._heartbeat_loop, args=(conn,), name="{}-heartbeat".format(self._id), daemon=True)
        heartbeat.start()
        self._threads.append(heartbeat)

    def _serve_coordinator(self) -> None:
        conn = self._conn
        while not self._shutdown_requested:
            msg_type, payload = conn.recv()
            if msg_type == AbaroProtocol.TASK_BODY:
                self._handle_task_body(payload)
            elif msg_type == AbaroProtocol.TASK_RUN:
                self._handle_task_run(payload)
            elif msg_type == AbaroProtocol.TASK_CANCEL:
                task_id = payload.get("taskId")
                with self._tickets_lock:
                    ticket = self._tickets.get(task_id)
                if ticket is not None:
                    ticket.request_cancel()
            elif msg_type == AbaroProtocol.STORE_BROADCAST:
                self._handle_store_broadcast(payload)
            elif msg_type == AbaroProtocol.REMOVE_BROADCAST:
                _WORKER_BROADCAST_CACHE.pop(payload.get("id"), None)
                with contextlib.suppress(AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError,
                                         AbaroSerializationError):
                    conn.send(AbaroProtocol.BROADCAST_ACK, {"id": payload.get("id"), "removed": True})
            elif msg_type == AbaroProtocol.PING:
                conn.send(AbaroProtocol.PONG, {"at": _now_ms()})
            elif msg_type == AbaroProtocol.HEARTBEAT_ACK:
                continue
            elif msg_type == AbaroProtocol.CANCEL_ACK:
                continue
            elif msg_type == AbaroProtocol.BROADCAST_ACK:
                continue
            elif msg_type == AbaroProtocol.STAGE_ACCEPTED:
                continue
            elif msg_type == AbaroProtocol.WORKER_STATUS_EVENT:
                continue
            elif msg_type == AbaroProtocol.SHUTDOWN:
                self._shutdown_requested = True
                with contextlib.suppress(AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError):
                    conn.send(AbaroProtocol.SHUTDOWN_ACK, {"workerId": self._id})
                break
            else:
                raise AbaroProtocolError(
                    "coordinator sent unexpected message {}".format(AbaroProtocol.name(msg_type))
                )

    def _handle_task_body(self, payload: dict) -> None:
        body_id = payload.get("bodyId")
        data = payload.get("data")
        try:
            body = AbaroStageBody.from_transport_payload(data)
        except (AbaroFunctionTransportError, AbaroSerializationError) as exc:
            _ABARO_LOG.warning("worker %s failed to decode body %s: %s", self._id, body_id, exc)
            return
        self._body_cache[body_id] = body
        if len(self._body_cache) > self._MAX_BODIES:
            self._body_cache.pop(next(iter(self._body_cache)), None)
        with contextlib.suppress(AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError):
            self._conn.send(AbaroProtocol.TASK_BODY_ACK, {"bodyId": body_id})

    def _handle_task_run(self, payload: dict) -> None:
        task_id = payload.get("taskId")
        body_id = payload.get("bodyId")
        spec_bytes = payload.get("specBytes")
        body = self._body_cache.get(body_id)
        if body is None or spec_bytes is None:
            self._send_task_result_failure(task_id, payload, "missing_body",
                                            "body {} is not available on this worker".format(body_id))
            return
        try:
            spec = _WIRE.loads(spec_bytes)
        except AbaroSerializationError as exc:
            self._send_task_result_failure(task_id, payload, "bad_spec", str(exc))
            return
        timeout_seconds = payload.get("timeoutSeconds") or 0
        env = self._env

        def native(stop_event, body=body, spec=spec, env=env):
            return _execute_native_task(body, spec, env, stop_event)

        ticket = self._executor.submit(native, {
            "taskId": task_id, "jobId": payload.get("jobId"),
            "timeoutSeconds": timeout_seconds or 0,
        })
        with self._tickets_lock:
            self._tickets[task_id] = ticket

        def on_done(t, task_id=task_id, payload=payload):
            self._report_ticket(t, task_id, payload)

        ticket.add_done_callback(on_done)

    def _report_ticket(self, ticket: AbaroExecutionTicket, task_id, payload: dict) -> None:
        with self._tickets_lock:
            self._tickets.pop(task_id, None)
        if ticket.state == AbaroExecutionTicket.SUCCEEDED:
            with self._tickets_lock:
                self._completed_tasks += 1
            result_payload = _WIRE.dumps(ticket.execution_result.to_payload())
            message = {
                "stageId": payload.get("stageId"), "taskId": task_id, "jobId": payload.get("jobId"),
                "attempt": payload.get("attempt", 0), "ok": True,
                "workerHost": self._advertise_host, "workerDataPort": self._data_port,
                "resultBytes": result_payload,
            }
        elif ticket.state == AbaroExecutionTicket.CANCELLED:
            with self._tickets_lock:
                self._failed_tasks += 1
            message = {
                "stageId": payload.get("stageId"), "taskId": task_id, "jobId": payload.get("jobId"),
                "attempt": payload.get("attempt", 0), "ok": False,
                "workerHost": self._advertise_host, "workerDataPort": self._data_port,
                "error": {"kind": "cancelled", "message": "task was cancelled by the driver"},
            }
        else:
            with self._tickets_lock:
                self._failed_tasks += 1
            failure = ticket.failure
            message = {
                "stageId": payload.get("stageId"), "taskId": task_id, "jobId": payload.get("jobId"),
                "attempt": payload.get("attempt", 0), "ok": False,
                "workerHost": self._advertise_host, "workerDataPort": self._data_port,
                "error": {
                    "kind": _error_kind(failure) if failure is not None else "unknown",
                    "message": str(failure) if failure is not None else "task failed on worker",
                },
            }
        with contextlib.suppress(AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError,
                                 AbaroSerializationError):
            self._conn.send(AbaroProtocol.TASK_RESULT, message)

    def _send_task_result_failure(self, task_id, payload: dict, kind: str, message: str) -> None:
        with contextlib.suppress(AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError,
                                 AbaroSerializationError):
            self._conn.send(AbaroProtocol.TASK_RESULT, {
                "stageId": payload.get("stageId"), "taskId": task_id, "jobId": payload.get("jobId"),
                "attempt": payload.get("attempt", 0), "ok": False,
                "workerHost": self._advertise_host, "workerDataPort": self._data_port,
                "error": {"kind": kind, "message": message},
            })

    def _handle_store_broadcast(self, payload: dict) -> None:
        broadcast_id = payload.get("id")
        data = payload.get("data")
        try:
            if payload.get("compressed"):
                data = zlib.decompress(data)
            value = _WIRE.loads(data)
            _WORKER_BROADCAST_CACHE[broadcast_id] = value
            ok = True
        except (AbaroSerializationError, zlib.error) as exc:
            _ABARO_LOG.warning("worker %s failed to store broadcast %s: %s", self._id, broadcast_id, exc)
            ok = False
        with contextlib.suppress(AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError,
                                 AbaroSerializationError):
            self._conn.send(AbaroProtocol.BROADCAST_ACK, {"id": broadcast_id, "stored": ok})

    def _heartbeat_loop(self, conn=None) -> None:
        target_conn = conn
        while not self._shutdown_requested:
            time.sleep(self._heartbeat_interval)
            active = target_conn if target_conn is not None else self._conn
            if active is None or active.closed or self._conn is not active:
                return
            stats = self._stats()
            with contextlib.suppress(AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError,
                                     AbaroSerializationError):
                active.send(AbaroProtocol.HEARTBEAT, {"stats": stats})

    def _stats(self) -> dict:
        with self._tickets_lock:
            running = sum(1 for ticket in self._tickets.values()
                          if ticket.state in (AbaroExecutionTicket.PENDING, AbaroExecutionTicket.RUNNING))
            completed = self._completed_tasks
            failed = self._failed_tasks
        return {
            "runningTasks": running, "completedTasks": completed, "failedTasks": failed,
            "cores": self._cores, "rssMB": _read_status_rss_mb(),
            "bodiesCached": len(self._body_cache),
            "broadcastCount": len(_WORKER_BROADCAST_CACHE),
            "executor": self._task_execution,
        }

    def _start_data_server(self) -> None:
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server.bind((self._advertise_host, self._conf.getInt("abaro.worker.dataPort") or 0))
        server.listen(self._conf.getInt("abaro.rpc.socketBacklog"))
        self._data_port = server.getsockname()[1]
        self._data_server = server
        thread = threading.Thread(target=self._data_server_loop, name="{}-data".format(self._id), daemon=True)
        thread.start()
        self._threads.append(thread)

    def _data_server_loop(self) -> None:
        root = os.path.realpath(self._store.root)
        while not self._shutdown_requested:
            try:
                client_sock, address = self._data_server.accept()
            except OSError:
                if self._shutdown_requested:
                    return
                time.sleep(0.1)
                continue
            thread = threading.Thread(
                target=self._serve_data_client, args=(client_sock, address, root),
                name="{}-fetch-{}".format(self._id, address), daemon=True,
            )
            thread.start()
            self._threads.append(thread)

    def _serve_data_client(self, client_sock: socket.socket, address, root: str) -> None:
        client_sock.settimeout(self._request_timeout)
        conn = AbaroConnection(client_sock, name="{}<-fetch-{}".format(self._id, address),
                               max_message_bytes=self._max_message_bytes)
        try:
            _perform_server_handshake(conn, self._token, True, allowed_roles=("worker",))
            while True:
                msg_type, payload = conn.recv()
                if msg_type == AbaroProtocol.PING:
                    conn.send(AbaroProtocol.PONG, {"at": _now_ms()})
                elif msg_type == AbaroProtocol.FETCH_BLOCK:
                    path = payload.get("path")
                    real = os.path.realpath(path) if isinstance(path, str) else ""
                    if not real.startswith(root + os.sep) and real != root:
                        conn.send(AbaroProtocol.FETCH_BLOCK_RESP, {
                            "ok": False, "error": "path {} is outside this worker store".format(path),
                        })
                        continue
                    if not os.path.isfile(real):
                        conn.send(AbaroProtocol.FETCH_BLOCK_RESP, {
                            "ok": False, "error": "block {} does not exist".format(path),
                        })
                        continue
                    try:
                        size = os.path.getsize(real)
                    except OSError:
                        size = 0
                    if size > self._max_message_bytes:
                        conn.send(AbaroProtocol.FETCH_BLOCK_RESP, {
                            "ok": False,
                            "error": "block {} of {} bytes exceeds the transfer limit of {} bytes".format(
                                path, size, self._max_message_bytes),
                        })
                        continue
                    with open(real, "rb") as handle:
                        data = handle.read()
                    conn.send(AbaroProtocol.FETCH_BLOCK_RESP, {"ok": True, "data": data, "path": path})
                else:
                    raise AbaroProtocolError(
                        "peer sent unexpected message {}".format(AbaroProtocol.name(msg_type))
                    )
        except (AbaroTimeoutError, AbaroNetworkError, AbaroProtocolError, AbaroSerializationError,
                AbaroAuthenticationError):
            return
        finally:
            conn.close()

    def _fetch_block(self, host, port, path) -> bytes:
        key = (host, port)
        with self._fetch_lock:
            peer_lock = self._fetch_peer_locks.get(key)
            if peer_lock is None:
                peer_lock = threading.Lock()
                self._fetch_peer_locks[key] = peer_lock
        with peer_lock:
            for attempt in (1, 2):
                with self._fetch_lock:
                    conn = self._fetch_clients.get(key)
                if conn is None or conn.closed:
                    conn = _open_client_connection(
                        (host, int(port)), self._token, "worker", info={"id": self._id},
                        connect_timeout=self._connect_timeout, ssl_ca=self._ssl_ca,
                        max_message_bytes=self._max_message_bytes,
                        request_timeout=self._request_timeout,
                    )
                    conn.set_timeout(self._request_timeout)
                    with self._fetch_lock:
                        self._fetch_clients[key] = conn
                try:
                    conn.send(AbaroProtocol.FETCH_BLOCK, {"path": path})
                    msg_type, payload = conn.recv()
                    if msg_type != AbaroProtocol.FETCH_BLOCK_RESP:
                        raise AbaroProtocolError(
                            "unexpected fetch response {}".format(AbaroProtocol.name(msg_type))
                        )
                    if not payload.get("ok"):
                        raise AbaroShuffleFetchError(
                            "peer {}:{} rejected block {}: {}".format(host, port, path, payload.get("error"))
                        )
                    return payload.get("data") or b""
                except (AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError, AbaroSerializationError):
                    with self._fetch_lock:
                        if self._fetch_clients.get(key) is conn:
                            self._fetch_clients.pop(key, None)
                    conn.close()
                    if attempt == 2:
                        raise AbaroShuffleFetchError(
                            "cannot fetch block {} from {}:{}".format(path, host, port)
                        ) from None
        raise AbaroShuffleFetchError("cannot fetch block {} from {}:{}".format(path, host, port))

    def _drain_tasks(self) -> None:
        deadline = _mono_ms() + int(self._conf.getFloat("abaro.streaming.gracefulStopTimeoutSeconds") * 1000)
        while _mono_ms() < deadline:
            with self._tickets_lock:
                running = self._tickets
            if not running:
                return
            time.sleep(0.1)

    def _stop_executor(self) -> None:
        self._executor.shutdown(timeout=10.0)
        with self._fetch_lock:
            clients = list(self._fetch_clients.values())
            self._fetch_clients.clear()
        for conn in clients:
            conn.close()
        if self._data_server is not None:
            with contextlib.suppress(OSError):
                self._data_server.close()
        self._store.cleanup()
class AbaroClusterSchedulerBackend(AbaroSchedulerBackend):
    is_remote = True

    def __init__(self, context):
        self._context = context
        conf = context.conf
        token = conf.get("abaro.cluster.token")
        if not token:
            raise AbaroConfigurationError(
                "cluster mode requires a shared secret; set abaro.cluster.token or pass "
                "the token when starting the coordinator and workers"
            )
        self._token = token
        self._address = context._cluster_address
        self._ssl_ca = conf.get("abaro.cluster.sslCA")
        self._max_message_bytes = conf.getInt("abaro.rpc.maxMessageSizeMB") * 1024 * 1024
        self._request_timeout = conf.getFloat("abaro.rpc.requestTimeoutSeconds")
        self._connect_timeout = conf.getFloat("abaro.rpc.connectTimeoutSeconds")
        self._max_body_bytes = conf.getInt("abaro.driver.maxBodySizeMB") * 1024 * 1024
        self._conn = _open_client_connection(
            self._address, self._token, "driver",
            info={"appId": context.appId, "name": conf.get("abaro.app.name"),
                  "version": __version__, "master": conf.get("abaro.master")},
            connect_timeout=self._connect_timeout, ssl_ca=self._ssl_ca,
            max_message_bytes=self._max_message_bytes, request_timeout=self._request_timeout,
        )
        self._conn.set_timeout(0)
        ack = self._conn.recv_expect(AbaroProtocol.REGISTER_DRIVER_ACK)
        self._coordinator_version = ack.get("version")
        self._slots = 0
        for worker in ack.get("workers") or []:
            if worker.get("state") == "ALIVE":
                self._slots += int(worker.get("cores") or 0)
        self._owner_cache: dict = {}
        self._broadcast_pending: dict = {}
        self._distributed_broadcasts: set = set()
        self._stage_bodies: collections.OrderedDict = collections.OrderedDict()
        self._inflight: dict = {}
        self._inflight_lock = threading.Lock()
        self._stopped = False
        self._reader = threading.Thread(target=self._reader_loop, name="abaro-cluster-reader", daemon=True)
        self._reader.start()
        self._workers_snapshot: list = ack.get("workers") or []

    def num_slots(self) -> int:
        return max(1, self._slots)

    def worker_snapshot(self) -> list:
        return list(self._workers_snapshot)

    def submit_stage(self, stage, submissions) -> None:
        if self._stopped:
            raise AbaroSessionError("cluster backend has been stopped")
        bodies: dict = {}
        task_entries = []
        for spec, body, task_record in submissions:
            body_key = id(body)
            entry = self._stage_bodies.get(body_key)
            if entry is None or entry[1] is not body:
                bundle_bytes, broadcast_ids = body.transport_bundle()
                if len(bundle_bytes) > self._max_body_bytes:
                    raise AbaroTaskError(
                        "stage body is {} which exceeds abaro.driver.maxBodySizeMB; split the "
                        "computation or read data from files instead of parallelize/createDataFrame "
                        "with very large in-memory datasets".format(_human_bytes(len(bundle_bytes)))
                    )
                self._ensure_broadcasts_distributed(broadcast_ids)
                body_id = _sha256_hex(bundle_bytes)[:16]
                self._stage_bodies[body_key] = (body_id, body)
                self._stage_bodies.move_to_end(body_key)
                while len(self._stage_bodies) > 256:
                    self._stage_bodies.popitem(last=False)
                bodies[body_id] = bundle_bytes
            else:
                body_id = entry[0]
                self._stage_bodies.move_to_end(body_key)
            spec_bytes = _WIRE.dumps(spec)
            task_entries.append({
                "taskId": spec["taskId"], "attempt": spec.get("attempt", 0),
                "bodyId": body_id, "specBytes": spec_bytes,
                "timeoutSeconds": spec.get("timeoutSeconds") or 0,
                "preferredHosts": spec.get("preferredHosts") or [],
            })
        message = {
            "stageId": submissions[0][0].get("stageId"), "jobId": submissions[0][0].get("jobId"),
            "stageAttempt": submissions[0][0].get("stageAttempt", 0),
            "maxFailures": self._context.conf.getInt("abaro.task.maxFailures"),
            "bodies": bodies, "tasks": task_entries,
        }
        with self._inflight_lock:
            for entry in task_entries:
                self._inflight[entry["taskId"]] = message["stageId"]
        self._conn.send(AbaroProtocol.SUBMIT_STAGE, message)

    def cancel_job(self, job_id: int) -> None:
        if self._stopped:
            return
        with contextlib.suppress(AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError):
            self._conn.send(AbaroProtocol.JOB_CANCEL, {"jobId": job_id})

    def block_owner_info(self, task_id: int) -> dict:
        return dict(self._owner_cache.get(task_id) or {})

    def remove_broadcast(self, identifier) -> None:
        self._distributed_broadcasts.discard(identifier)
        with contextlib.suppress(AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError):
            self._conn.send(AbaroProtocol.REMOVE_BROADCAST, {"id": identifier})

    def _ensure_broadcasts_distributed(self, broadcast_ids: list) -> None:
        registry = self._context._broadcast_registry
        for identifier in broadcast_ids:
            if identifier in self._distributed_broadcasts:
                continue
            broadcast = registry.get(identifier)
            if broadcast is None:
                raise AbaroError(
                    "broadcast {} referenced by task code is not registered on this driver".format(identifier)
                )
            wire_value = _WIRE.dumps(broadcast.value)
            compress = self._context.conf.getBool("abaro.broadcast.compress")
            data = zlib.compress(wire_value, 1) if compress else wire_value
            event = threading.Event()
            self._broadcast_pending[identifier] = event
            try:
                self._conn.send(AbaroProtocol.STORE_BROADCAST, {
                    "id": identifier, "data": data, "compressed": compress,
                })
                if not event.wait(self._request_timeout):
                    raise AbaroTimeoutError(
                        "timed out distributing broadcast {} to cluster workers".format(identifier)
                    )
            finally:
                self._broadcast_pending.pop(identifier, None)
            self._distributed_broadcasts.add(identifier)

    def _reader_loop(self) -> None:
        waited = 0.0
        while self.completion_handler is None and not self._stopped and waited < 30.0:
            time.sleep(0.05)
            waited += 0.05
        handler = self.completion_handler
        try:
            while not self._stopped:
                try:
                    msg_type, payload = self._conn.recv()
                except AbaroTimeoutError:
                    with contextlib.suppress(KeyboardInterrupt):
                        time.sleep(0.05)
                    continue
                if msg_type == AbaroProtocol.TASK_RESULT:
                    current_handler = self.completion_handler or handler
                    if current_handler is None:
                        _ABARO_LOG.error("task result arrived before the scheduler was attached")
                        continue
                    self._handle_task_result(payload, current_handler)
                elif msg_type == AbaroProtocol.STAGE_ACCEPTED:
                    self._workers_snapshot = payload.get("workers") or []
                    self._slots = sum(int(w.get("cores") or 0) for w in self._workers_snapshot
                                      if w.get("state") == "ALIVE")
                elif msg_type == AbaroProtocol.WORKER_STATUS_EVENT:
                    self._workers_snapshot = payload.get("workers") or []
                    if self._context is not None and self._context._session is not None:
                        self._context._session._monitor.update_workers(self._workers_snapshot)
                elif msg_type == AbaroProtocol.BROADCAST_ACK:
                    event = self._broadcast_pending.get(payload.get("id"))
                    if event is not None:
                        event.set()
                elif msg_type == AbaroProtocol.CANCEL_ACK:
                    continue
                elif msg_type == AbaroProtocol.PING:
                    continue
                else:
                    _ABARO_LOG.debug("driver received %s", AbaroProtocol.name(msg_type))
        except (AbaroNetworkError, AbaroProtocolError, AbaroSerializationError) as exc:
            if not self._stopped:
                _ABARO_LOG.error("driver lost coordinator connection: %s", exc)
                self._fail_all(handler, "coordinator connection lost: {}".format(exc))

    def _handle_task_result(self, payload: dict, handler) -> None:
        stage_id = payload.get("stageId")
        task_id = payload.get("taskId")
        with self._inflight_lock:
            self._inflight.pop(task_id, None)
        host = payload.get("workerHost")
        data_port = payload.get("workerDataPort")
        if host and data_port:
            self._owner_cache[task_id] = {"host": host, "dataPort": data_port}
        if payload.get("ok"):
            try:
                result = AbaroTaskExecutionResult.from_payload(_WIRE.loads(payload.get("resultBytes")))
            except AbaroSerializationError as exc:
                handler(stage_id, task_id, None, AbaroTaskError("task result decode failed: {}".format(exc)), False)
                return
            handler(stage_id, task_id, result, None, False)
        else:
            error = payload.get("error") or {}
            failure = AbaroTaskError(
                "{} (worker {}:{})".format(error.get("message", "task failed on worker"), host, data_port),
                task_id=task_id,
            )
            failure_kind = error.get("kind")
            if failure_kind == "worker_lost":
                failure = AbaroWorkerLostError(str(failure))
            elif failure_kind == "shuffle_fetch":
                failure = AbaroShuffleFetchError(str(failure))
            elif failure_kind == "block_corrupt":
                failure = AbaroStorageError(str(failure))
            elif failure_kind == "timeout":
                failure = AbaroTimeoutError(str(failure))
            handler(stage_id, task_id, None, failure, False)

    def _fail_all(self, handler, message: str) -> None:
        failure = AbaroNetworkError(message)
        with self._inflight_lock:
            inflight = list(self._inflight.items())
            self._inflight.clear()
        for task_id, stage_id in inflight:
            handler(stage_id, task_id, None, failure, False)

    def stop(self) -> None:
        if self._stopped:
            return
        self._stopped = True
        with contextlib.suppress(AbaroNetworkError, AbaroProtocolError, AbaroTimeoutError):
            self._conn.send(AbaroProtocol.PING, {"bye": True})
        self._conn.close()
        self._reader.join(3.0)
class AbaroType:
    name = "type"

    def __repr__(self) -> str:
        return self._simpleString()

    def __str__(self) -> str:
        return self._simpleString()

    def _simpleString(self) -> str:
        return self.name

    def _jsonValue(self) -> dict:
        return {"type": self.name}

    @classmethod
    def _fromJsonValue(cls, payload: dict) -> "AbaroType":
        kind = payload.get("type")
        if kind == "decimal":
            return AbaroDecimalType(payload.get("precision", 10), payload.get("scale", 2))
        if kind == "array":
            return AbaroArrayType(AbaroType._fromJsonValue(payload["elementType"]))
        if kind == "map":
            return AbaroMapType(AbaroType._fromJsonValue(payload["keyType"]),
                                AbaroType._fromJsonValue(payload["valueType"]))
        if kind == "struct":
            return AbaroStructType([AbaroField._fromJsonValue(f) for f in payload.get("fields", [])])
        for candidate in (AbaroNullType, AbaroByteType, AbaroShortType, AbaroIntegerType, AbaroLongType,
                          AbaroFloatType, AbaroDoubleType, AbaroStringType, AbaroBooleanType,
                          AbaroDateType, AbaroTimestampType):
            if candidate.name == kind:
                return candidate()
        raise AbaroSchemaError("unknown type name {} in schema JSON".format(kind))


class AbaroNullType(AbaroType):
    name = "void"

    def __eq__(self, other) -> bool:
        return isinstance(other, AbaroNullType)

    def __hash__(self) -> int:
        return hash("void")


class AbaroByteType(AbaroType):
    name = "tinyint"

    def __eq__(self, other) -> bool:
        return isinstance(other, AbaroByteType)

    def __hash__(self) -> int:
        return hash("tinyint")


class AbaroShortType(AbaroType):
    name = "smallint"

    def __eq__(self, other) -> bool:
        return isinstance(other, AbaroShortType)

    def __hash__(self) -> int:
        return hash("smallint")


class AbaroIntegerType(AbaroType):
    name = "int"

    def __eq__(self, other) -> bool:
        return isinstance(other, AbaroIntegerType)

    def __hash__(self) -> int:
        return hash("int")


class AbaroLongType(AbaroType):
    name = "bigint"

    def __eq__(self, other) -> bool:
        return isinstance(other, AbaroLongType)

    def __hash__(self) -> int:
        return hash("bigint")


class AbaroFloatType(AbaroType):
    name = "float"

    def __eq__(self, other) -> bool:
        return isinstance(other, AbaroFloatType)

    def __hash__(self) -> int:
        return hash("float")


class AbaroDoubleType(AbaroType):
    name = "double"

    def __eq__(self, other) -> bool:
        return isinstance(other, AbaroDoubleType)

    def __hash__(self) -> int:
        return hash("double")


class AbaroDecimalType(AbaroType):
    def __init__(self, precision: int = 10, scale: int = 2):
        if not 1 <= precision <= 38:
            raise AbaroSchemaError("decimal precision must be within [1, 38], got {}".format(precision))
        if not 0 <= scale <= precision:
            raise AbaroSchemaError("decimal scale must be within [0, precision]")
        self.precision = precision
        self.scale = scale
        self.name = "decimal"

    def _simpleString(self) -> str:
        return "decimal({},{})".format(self.precision, self.scale)

    def _jsonValue(self) -> dict:
        return {"type": "decimal", "precision": self.precision, "scale": self.scale}

    def __eq__(self, other) -> bool:
        return isinstance(other, AbaroDecimalType) and other.precision == self.precision and other.scale == self.scale

    def __hash__(self) -> int:
        return hash(("decimal", self.precision, self.scale))


class AbaroStringType(AbaroType):
    name = "string"

    def __eq__(self, other) -> bool:
        return isinstance(other, AbaroStringType)

    def __hash__(self) -> int:
        return hash("string")


class AbaroBooleanType(AbaroType):
    name = "boolean"

    def __eq__(self, other) -> bool:
        return isinstance(other, AbaroBooleanType)

    def __hash__(self) -> int:
        return hash("boolean")


class AbaroDateType(AbaroType):
    name = "date"

    def __eq__(self, other) -> bool:
        return isinstance(other, AbaroDateType)

    def __hash__(self) -> int:
        return hash("date")


class AbaroTimestampType(AbaroType):
    name = "timestamp"

    def __eq__(self, other) -> bool:
        return isinstance(other, AbaroTimestampType)

    def __hash__(self) -> int:
        return hash("timestamp")


class AbaroArrayType(AbaroType):
    def __init__(self, element_type: AbaroType):
        self.elementType = element_type
        self.name = "array"

    def _simpleString(self) -> str:
        return "array<{}>".format(self.elementType._simpleString())

    def _jsonValue(self) -> dict:
        return {"type": "array", "elementType": self.elementType._jsonValue()}

    def __eq__(self, other) -> bool:
        return isinstance(other, AbaroArrayType) and other.elementType == self.elementType

    def __hash__(self) -> int:
        return hash(("array", self.elementType))


class AbaroMapType(AbaroType):
    def __init__(self, key_type: AbaroType, value_type: AbaroType):
        self.keyType = key_type
        self.valueType = value_type
        self.name = "map"

    def _simpleString(self) -> str:
        return "map<{},{}>".format(self.keyType._simpleString(), self.valueType._simpleString())

    def _jsonValue(self) -> dict:
        return {"type": "map", "keyType": self.keyType._jsonValue(), "valueType": self.valueType._jsonValue()}

    def __eq__(self, other) -> bool:
        return isinstance(other, AbaroMapType) and other.keyType == self.keyType and other.valueType == self.valueType

    def __hash__(self) -> int:
        return hash(("map", self.keyType, self.valueType))


class AbaroField:
    def __init__(self, name: str, field_type, nullable: bool = True):
        if not isinstance(name, str) or not name:
            raise AbaroSchemaError("field name must be a non-empty string, got {!r}".format(name))
        if isinstance(field_type, str):
            field_type = _type_from_sql_name(field_type)
        if not isinstance(field_type, AbaroType):
            raise AbaroSchemaError("field {} has invalid type {!r}".format(name, field_type))
        self.name = name
        self.type = field_type
        self.nullable = bool(nullable)

    def _jsonValue(self) -> dict:
        return {"name": self.name, "type": self.type._jsonValue(), "nullable": self.nullable}

    @classmethod
    def _fromJsonValue(cls, payload: dict) -> "AbaroField":
        return cls(payload["name"], AbaroType._fromJsonValue(payload["type"]), payload.get("nullable", True))

    def __repr__(self) -> str:
        return "AbaroField({}, {}, nullable={})".format(self.name, self.type._simpleString(), self.nullable)

    def __eq__(self, other) -> bool:
        return isinstance(other, AbaroField) and self.name == other.name and \
            self.type == other.type and self.nullable == other.nullable

    def __hash__(self) -> int:
        return hash((self.name, self.type, self.nullable))


class AbaroStructType(AbaroType):
    def __init__(self, fields=None):
        self.fields = list(fields or [])
        self.name = "struct"

    def add(self, name: str, field_type, nullable: bool = True) -> "AbaroStructType":
        self.fields.append(AbaroField(name, field_type, nullable))
        return self

    def fieldNames(self) -> list:
        return [field.name for field in self.fields]

    def indexOf(self, name: str) -> int:
        for position, field in enumerate(self.fields):
            if field.name == name:
                return position
        return -1

    def __len__(self) -> int:
        return len(self.fields)

    def __getitem__(self, key):
        if isinstance(key, int):
            return self.fields[key]
        for field in self.fields:
            if field.name == key:
                return field
        raise KeyError("field {} is not part of {}".format(key, self._simpleString()))

    def __eq__(self, other) -> bool:
        return isinstance(other, AbaroStructType) and self.fields == other.fields

    def __hash__(self) -> int:
        return hash(("struct", tuple(field.name for field in self.fields)))

    def _simpleString(self) -> str:
        return "struct<{}>".format(
            ",".join("{}:{}".format(field.name, field.type._simpleString()) for field in self.fields)
        )

    def _jsonValue(self) -> dict:
        return {"type": "struct", "fields": [field._jsonValue() for field in self.fields]}

    def treeString(self, indent: int = 0) -> str:
        lines = ["root"]
        for field in self.fields:
            lines.extend(_field_tree_lines(field, " |-- "))
        return "\n".join(lines)


def _field_tree_lines(field: AbaroField, prefix: str) -> list:
    lines = ["{}{}: {} (nullable = {})".format(prefix, field.name, field.type.name, field.nullable)]
    if isinstance(field.type, AbaroArrayType) and isinstance(field.type.elementType, AbaroStructType):
        lines.append("{} |-- element: struct".format(prefix.rstrip()))
        for sub in field.type.elementType.fields:
            lines.extend(_field_tree_lines(sub, " |     |-- "))
    elif isinstance(field.type, AbaroStructType):
        for sub in field.type.fields:
            lines.extend(_field_tree_lines(sub, prefix.replace("|-- ", "|    |-- ")))
    return lines


class AbaroSchema(AbaroStructType):
    def json(self) -> str:
        return json.dumps(self._jsonValue(), separators=(",", ":"))

    @classmethod
    def fromJson(cls, payload) -> "AbaroSchema":
        if isinstance(payload, str):
            payload = json.loads(payload)
        if isinstance(payload, dict):
            if payload.get("type") != "struct":
                raise AbaroSchemaError("schema JSON root must be a struct")
            fields = [AbaroField._fromJsonValue(f) for f in payload.get("fields", [])]
            return cls(fields)
        raise AbaroSchemaError("fromJson expects a JSON string or dict")

    def __repr__(self) -> str:
        return "AbaroSchema({})".format(", ".join(
            "{}: {}".format(field.name, field.type._simpleString()) for field in self.fields
        ))


_SQL_TYPE_ALIASES = {
    "void": AbaroNullType, "null": AbaroNullType,
    "tinyint": AbaroByteType, "byte": AbaroByteType,
    "smallint": AbaroShortType, "short": AbaroShortType,
    "int": AbaroIntegerType, "integer": AbaroIntegerType,
    "bigint": AbaroLongType, "long": AbaroLongType,
    "float": AbaroFloatType, "real": AbaroFloatType,
    "double": AbaroDoubleType, "double precision": AbaroDoubleType,
    "string": AbaroStringType, "varchar": AbaroStringType, "char": AbaroStringType,
    "text": AbaroStringType,
    "boolean": AbaroBooleanType, "bool": AbaroBooleanType,
    "date": AbaroDateType, "timestamp": AbaroTimestampType, "datetime": AbaroTimestampType,
}


def _type_from_sql_name(name: str, precision: int | None = None, scale: int | None = None):
    key = str(name).strip().lower()
    if key in ("decimal", "dec", "numeric"):
        return AbaroDecimalType(precision or 10, scale or 2)
    factory = _SQL_TYPE_ALIASES.get(key)
    if factory is None:
        raise AbaroSchemaError("unknown type name {!r}".format(name))
    return factory()


def _split_ddl_top(text: str) -> list:
    parts = []
    current = []
    depth = 0
    for char in text:
        if char in "<(":
            depth += 1
            current.append(char)
            continue
        if char in ">)":
            depth -= 1
            current.append(char)
            continue
        if char == "," and depth == 0:
            parts.append("".join(current))
            current = []
            continue
        current.append(char)
    if current:
        parts.append("".join(current))
    return [part.strip() for part in parts if part.strip()]


def _parse_ddl_type(text: str) -> AbaroType:
    cleaned = text.strip()
    lowered = cleaned.lower()
    if lowered.startswith("struct<") and cleaned.endswith(">"):
        inner = cleaned[7:-1]
        fields = []
        for token in _split_ddl_top(inner):
            name, separator, type_text = token.strip().partition(":")
            if not separator:
                name, _, type_text = token.strip().partition(" ")
            fields.append(AbaroField(name.strip(), _parse_ddl_type(type_text)))
        return AbaroStructType(fields)
    if lowered.startswith("array<") and cleaned.endswith(">"):
        return AbaroArrayType(_parse_ddl_type(cleaned[6:-1]))
    if lowered.startswith("map<") and cleaned.endswith(">"):
        parts = _split_ddl_top(cleaned[4:-1])
        if len(parts) != 2:
            raise AbaroSchemaError("invalid map DDL type {!r}".format(cleaned))
        return AbaroMapType(_parse_ddl_type(parts[0]), _parse_ddl_type(parts[1]))
    if lowered.startswith(("decimal(", "dec(", "numeric(")) and cleaned.endswith(")"):
        params = cleaned[cleaned.index("(") + 1:-1].split(",")
        precision = int(params[0].strip())
        scale = int(params[1].strip()) if len(params) > 1 else 0
        return AbaroDecimalType(precision, scale)
    return _type_from_sql_name(cleaned)


def _parse_ddl_schema(text: str) -> AbaroSchema:
    fields = []
    for token in _split_ddl_top(text):
        name, _, type_text = token.strip().partition(" ")
        if not name or not type_text:
            raise AbaroSchemaError("invalid DDL schema fragment {!r}".format(token))
        fields.append(AbaroField(name.strip(), _parse_ddl_type(type_text)))
    if not fields:
        raise AbaroSchemaError("empty DDL schema")
    return AbaroSchema(fields)


def _coerce_value(value, field_type, field_name: str, strict: bool = True):
    if value is None:
        return None
    kind = type(field_type)
    if kind is AbaroNullType:
        return None if value is None else value
    if kind in (AbaroByteType, AbaroShortType, AbaroIntegerType, AbaroLongType):
        if isinstance(value, bool):
            return int(value)
        if isinstance(value, int):
            return value
        if isinstance(value, float) and not strict:
            return int(value)
        raise AbaroTypeError(
            "field {} expects an integer, got {}".format(field_name, _type_name(value))
        )
    if kind in (AbaroFloatType, AbaroDoubleType):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            if strict:
                raise AbaroTypeError(
                    "field {} expects a number, got {}".format(field_name, _type_name(value))
                )
        if isinstance(value, (int, float)):
            return float(value)
        raise AbaroTypeError(
            "field {} expects a number, got {}".format(field_name, _type_name(value))
        )
    if kind is AbaroDecimalType:
        try:
            if isinstance(value, decimal.Decimal):
                return _quantize_decimal(value, field_type)
            if isinstance(value, int) and not isinstance(value, bool):
                return _quantize_decimal(decimal.Decimal(value), field_type)
            if isinstance(value, float) and not strict:
                return _quantize_decimal(decimal.Decimal(str(value)), field_type)
        except (decimal.InvalidOperation, ValueError, ArithmeticError):
            raise AbaroTypeError(
                "field {} cannot hold value {!r} as {}".format(
                    field_name, value, field_type._simpleString()
                )
            ) from None
        raise AbaroTypeError(
            "field {} expects a decimal value, got {}".format(field_name, _type_name(value))
        )
    if kind is AbaroStringType:
        if isinstance(value, str):
            return value
        raise AbaroTypeError(
            "field {} expects a string, got {}".format(field_name, _type_name(value))
        )
    if kind is AbaroBooleanType:
        if isinstance(value, bool):
            return value
        raise AbaroTypeError(
            "field {} expects a boolean, got {}".format(field_name, _type_name(value))
        )
    if kind is AbaroDateType:
        if isinstance(value, datetime.datetime):
            return value.date()
        if isinstance(value, datetime.date):
            return value
        if isinstance(value, str):
            parsed = _parse_iso_date(value)
            if parsed is not None:
                return parsed
        raise AbaroTypeError(
            "field {} expects a date (YYYY-MM-DD), got {}".format(field_name, _type_name(value))
        )
    if kind is AbaroTimestampType:
        if isinstance(value, datetime.datetime):
            return value
        if isinstance(value, datetime.date):
            return datetime.datetime(value.year, value.month, value.day)
        if isinstance(value, str):
            parsed = _parse_iso_datetime(value)
            if parsed is not None:
                return parsed
        raise AbaroTypeError(
            "field {} expects a timestamp, got {}".format(field_name, _type_name(value))
        )
    if kind is AbaroArrayType:
        if isinstance(value, (list, tuple)):
            return [_coerce_value(item, field_type.elementType, field_name + "[]", strict) for item in value]
        raise AbaroTypeError(
            "field {} expects a list, got {}".format(field_name, _type_name(value))
        )
    if kind is AbaroMapType:
        if isinstance(value, dict):
            return {
                _coerce_value(k, field_type.keyType, field_name + "{}", strict):
                    _coerce_value(v, field_type.valueType, field_name + "{}", strict)
                for k, v in value.items()
            }
        raise AbaroTypeError(
            "field {} expects a map, got {}".format(field_name, _type_name(value))
        )
    if kind is AbaroStructType:
        if isinstance(value, dict):
            output = []
            for field in field_type.fields:
                if field.name in value:
                    output.append(_coerce_value(value[field.name], field.type, field_name + "." + field.name, strict))
                else:
                    output.append(None)
            return tuple(output)
        if isinstance(value, (tuple, list)):
            if len(value) != len(field_type.fields):
                raise AbaroTypeError(
                    "field {} expects {} struct values, got {}".format(
                        field_name, len(field_type.fields), len(value)
                    )
                )
            return tuple(
                _coerce_value(item, field.type, field_name + "." + field.name, strict)
                for item, field in zip(value, field_type.fields)
            )
        if isinstance(value, AbaroRow):
            return _coerce_value(tuple(value), field_type, field_name, strict)
        raise AbaroTypeError(
            "field {} expects a struct, got {}".format(field_name, _type_name(value))
        )
    raise AbaroTypeError("field {} has unsupported type {}".format(field_name, field_type))


def _quantize_decimal(value: decimal.Decimal, field_type: AbaroDecimalType):
    quantum = decimal.Decimal(1).scaleb(-field_type.scale)
    return value.quantize(quantum, rounding=decimal.ROUND_HALF_UP, context=decimal.Context(prec=field_type.precision))


def _infer_type(value, infer_dates: bool = True) -> AbaroType:
    if value is None:
        return AbaroNullType()
    if isinstance(value, bool):
        return AbaroBooleanType()
    if isinstance(value, int):
        return AbaroLongType()
    if isinstance(value, float):
        return AbaroDoubleType()
    if isinstance(value, decimal.Decimal):
        digits = len(value.as_tuple().digits)
        exponent = value.as_tuple().exponent
        scale = max(0, -exponent)
        significant = digits + max(0, exponent)
        return AbaroDecimalType(max(significant, scale), scale)
    if isinstance(value, str):
        if infer_dates:
            if _parse_iso_date(value) is not None:
                return AbaroDateType()
            if _parse_iso_datetime(value) is not None:
                return AbaroTimestampType()
        return AbaroStringType()
    if isinstance(value, datetime.datetime):
        return AbaroTimestampType()
    if isinstance(value, datetime.date):
        return AbaroDateType()
    if isinstance(value, (list, tuple)):
        element = AbaroNullType()
        for item in value:
            element = _merge_type(element, _infer_type(item, infer_dates))
        return AbaroArrayType(element)
    if isinstance(value, dict):
        key = AbaroNullType()
        val = AbaroNullType()
        for k, v in value.items():
            key = _merge_type(key, _infer_type(k, infer_dates))
            val = _merge_type(val, _infer_type(v, infer_dates))
        return AbaroMapType(key, val)
    raise AbaroTypeError("cannot infer type for value of type {}".format(_type_name(value)))


def _merge_type(first: AbaroType, second: AbaroType) -> AbaroType:
    if isinstance(first, AbaroNullType):
        return second
    if isinstance(second, AbaroNullType):
        return first
    if first == second:
        return first
    if isinstance(first, AbaroByteType) and isinstance(second, AbaroShortType) or \
       isinstance(first, AbaroShortType) and isinstance(second, AbaroByteType):
        return AbaroShortType()
    if isinstance(first, (AbaroByteType, AbaroShortType, AbaroIntegerType)) and \
       isinstance(second, (AbaroByteType, AbaroShortType, AbaroIntegerType)):
        return AbaroIntegerType()
    if isinstance(first, (AbaroByteType, AbaroShortType, AbaroIntegerType, AbaroLongType)) and \
       isinstance(second, (AbaroByteType, AbaroShortType, AbaroIntegerType, AbaroLongType)):
        return AbaroLongType()
    if isinstance(first, (AbaroByteType, AbaroShortType, AbaroIntegerType, AbaroLongType)) and \
       isinstance(second, (AbaroFloatType, AbaroDoubleType)) or \
       isinstance(first, (AbaroFloatType, AbaroDoubleType)) and \
       isinstance(second, (AbaroByteType, AbaroShortType, AbaroIntegerType, AbaroLongType)):
        return AbaroDoubleType()
    if isinstance(first, (AbaroFloatType, AbaroDoubleType)) and isinstance(second, (AbaroFloatType, AbaroDoubleType)):
        return AbaroDoubleType()
    if isinstance(first, (AbaroIntegerType, AbaroLongType)) and isinstance(second, AbaroDecimalType) or \
       isinstance(first, AbaroDecimalType) and isinstance(second, (AbaroIntegerType, AbaroLongType)):
        return AbaroDecimalType(38, max(2, second.scale if isinstance(second, AbaroDecimalType) else 0))
    if isinstance(first, AbaroDecimalType) and isinstance(second, AbaroDecimalType):
        return AbaroDecimalType(max(first.precision, second.precision), max(first.scale, second.scale))
    if isinstance(first, AbaroDateType) and isinstance(second, AbaroTimestampType) or \
       isinstance(first, AbaroTimestampType) and isinstance(second, AbaroDateType):
        return AbaroTimestampType()
    if isinstance(first, AbaroArrayType) and isinstance(second, AbaroArrayType):
        return AbaroArrayType(_merge_type(first.elementType, second.elementType))
    if isinstance(first, AbaroMapType) and isinstance(second, AbaroMapType):
        return AbaroMapType(_merge_type(first.keyType, second.keyType),
                            _merge_type(first.valueType, second.valueType))
    if isinstance(first, AbaroStructType) and isinstance(second, AbaroStructType):
        if len(first.fields) != len(second.fields):
            return AbaroStringType()
        merged_fields = []
        for a, b in zip(first.fields, second.fields):
            if a.name != b.name:
                return AbaroStringType()
            merged_fields.append(AbaroField(a.name, _merge_type(a.type, b.type), a.nullable and b.nullable))
        return AbaroStructType(merged_fields)
    return AbaroStringType()


class AbaroRow(tuple):
    def __new__(cls, values=None, schema=None, **kwargs):
        if values is not None and kwargs:
            raise AbaroTypeError("AbaroRow accepts either positional values or keyword arguments, not both")
        if kwargs:
            names = list(kwargs.keys())
            items = [kwargs[name] for name in names]
        else:
            names = None
            if values is None:
                items = []
            elif isinstance(values, dict):
                names = list(values.keys())
                items = [values[name] for name in names]
            else:
                items = list(values)
        row = tuple.__new__(cls, items)
        row._row_fields = names if names is not None else (
            list(schema.fieldNames()) if schema is not None else None
        )
        return row

    @property
    def _fields(self):
        return self._row_fields

    def __getattr__(self, name: str):
        fields = self.__dict__.get("_row_fields")
        if fields and name in fields:
            return tuple.__getitem__(self, fields.index(name))
        if name.startswith("_row_fields"):
            raise AttributeError(name)
        raise AttributeError(
            "AbaroRow has no field {}; available fields: {}".format(
                name, ", ".join(fields or [])
            )
        )

    def __getitem__(self, key):
        fields = self.__dict__.get("_row_fields")
        if isinstance(key, str):
            if fields is None or key not in fields:
                raise KeyError("AbaroRow has no field {!r}; available: {}".format(key, fields or []))
            return tuple.__getitem__(self, fields.index(key))
        return tuple.__getitem__(self, key)

    def asDict(self, recursive: bool = False) -> dict:
        fields = self.__dict__.get("_row_fields")
        if fields is None:
            raise AbaroTypeError(
                "asDict requires field names; construct the row with a schema or keyword arguments"
            )
        result = {}
        for index, name in enumerate(fields):
            value = tuple.__getitem__(self, index)
            result[name] = AbaroRow.asDictRecursive(value) if recursive else value
        return result

    @staticmethod
    def asDictRecursive(value):
        if isinstance(value, AbaroRow):
            return value.asDict(True)
        if isinstance(value, list):
            return [AbaroRow.asDictRecursive(item) for item in value]
        if isinstance(value, dict):
            return {k: AbaroRow.asDictRecursive(v) for k, v in value.items()}
        return value

    def __repr__(self) -> str:
        fields = self.__dict__.get("_row_fields")
        if fields:
            parts = ["{}={!r}".format(name, tuple.__getitem__(self, index))
                     for index, name in enumerate(fields)]
            return "Row({})".format(", ".join(parts))
        return "Row({})".format(", ".join(repr(item) for item in self))
_SESSION_STATE: dict = {"active": None}
_SESSION_LOCK = threading.Lock()


class AbaroBuilder:
    def __init__(self):
        self._options: dict = {}

    def appName(self, name: str) -> "AbaroBuilder":
        self._options["abaro.app.name"] = str(name)
        return self

    def master(self, master: str) -> "AbaroBuilder":
        self._options["abaro.master"] = str(master)
        return self

    def config(self, key, value=None):
        if isinstance(key, dict):
            for option_key, option_value in key.items():
                self._options[str(option_key)] = option_value
        else:
            self._options[str(key)] = value
        return self

    def getOrCreate(self) -> "AbaroSession":
        with _SESSION_LOCK:
            current = _SESSION_STATE["active"]
            if current is not None and not current._stopped:
                for key, value in self._options.items():
                    current.conf.set(key, value)
                current._monitor.set_session_info(current._session_info())
                return current
            conf = AbaroConf()
            for key, value in self._options.items():
                conf.set(key, value)
            session = AbaroSession(conf)
            _SESSION_STATE["active"] = session
            return session


class _AbaroBuilderDescriptor:
    def __get__(self, instance, owner):
        return AbaroBuilder()


class AbaroSession:
    builder = _AbaroBuilderDescriptor()

    def __init__(self, conf: AbaroConf):
        self.conf = conf
        self.appId = "app-{}-{}".format(
            time.strftime("%Y%m%d%H%M%S"), _uuid_hex()[:8]
        )
        self.appName = conf.get("abaro.app.name")
        tmp_root = conf.get("abaro.tmp.root") or tempfile.gettempdir()
        self._tmp_root = os.path.abspath(tmp_root)
        self._store = AbaroBlockStore(
            os.path.join(self._tmp_root, "abaro-{}-{}".format(self.appId, _uuid_hex()[:8]))
        )
        self._monitor = AbaroMonitor(conf)
        self._monitor.set_session_info(self._session_info())
        event_path = conf.get("abaro.eventLog.path") or os.path.join(
            self._tmp_root, "abaro-events-{}.jsonl".format(self.appId)
        )
        self._event_log = _AbaroEventLog(event_path, conf.getBool("abaro.eventLog.enabled"))
        self._block_manager = AbaroBlockManager(self._store, conf)
        self._context = AbaroContext(self)
        self._catalog = AbaroCatalog(self)
        self._udf = AbaroUDFRegistration(self)
        self._streams = AbaroStreamingQueryManager(self)
        self._read = AbaroReader(self)
        self._plan_cache: dict = {}
        self._cache_counter = itertools.count(1)
        self._stopped = False

    def _session_info(self) -> dict:
        return {
            "appId": self.appId, "appName": self.appName,
            "master": self.conf.get("abaro.master"),
            "version": __version__,
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "startedAt": time.strftime("%Y-%m-%d %H:%M:%S"),
        }

    @property
    def sparkContext(self) -> AbaroContext:
        return self._context

    @property
    def abaroContext(self) -> AbaroContext:
        return self._context

    @property
    def read(self) -> "AbaroReader":
        return self._read

    @property
    def readStream(self) -> "AbaroStreamReader":
        return AbaroStreamReader(self)

    @property
    def catalog(self) -> "AbaroCatalog":
        return self._catalog

    @property
    def udf(self) -> "AbaroUDFRegistration":
        return self._udf

    @property
    def streams(self) -> "AbaroStreamingQueryManager":
        return self._streams

    @property
    def monitor(self) -> AbaroMonitor:
        return self._monitor

    @property
    def version(self) -> str:
        return __version__

    @property
    def statusTracker(self) -> "AbaroStatusTracker":
        return AbaroStatusTracker(self)

    def newSession(self) -> "AbaroSession":
        return AbaroSession(self.conf.copy())

    def _next_cache_id(self) -> int:
        return next(self._cache_counter)

    def _remove_cached_plan(self, cache_id: int) -> None:
        cached = self._plan_cache.pop(cache_id, None)
        if cached is not None:
            cached[0].unpersist()

    def setActiveSession(self, session: "AbaroSession") -> None:
        with _SESSION_LOCK:
            _SESSION_STATE["active"] = session

    @classmethod
    def getActiveSession(cls) -> "AbaroSession | None":
        with _SESSION_LOCK:
            current = _SESSION_STATE["active"]
            if current is not None and not current._stopped:
                return current
            return None

    def clearActiveSession(self) -> None:
        with _SESSION_LOCK:
            if _SESSION_STATE["active"] is self:
                _SESSION_STATE["active"] = None

    def createDataFrame(self, data, schema=None, samplingRatio=None):
        if self._stopped:
            raise AbaroSessionError("session has been stopped")
        return _create_dataframe(self, data, schema)

    def createDataset(self, data, schema=None):
        return self.createDataFrame(data, schema)

    def range(self, start, end=None, step: int = 1, numPartitions=None):
        if end is None:
            start, end = 0, start
        rdd = self._context.range(start, end, step, numPartitions)
        schema = AbaroSchema([AbaroField("id", AbaroLongType(), False)])
        return self.createDataFrame(rdd, schema)

    def sql(self, sqlText: str):
        return _execute_sql(self, sqlText)

    def table(self, name: str):
        return self._catalog.table(name)

    def stop(self) -> None:
        if self._stopped:
            return
        self._stopped = True
        self._streams.stop_all()
        self._context.stop()
        self._event_log.write("session_stop", {"appId": self.appId})
        self._event_log.close()
        with _SESSION_LOCK:
            if _SESSION_STATE["active"] is self:
                _SESSION_STATE["active"] = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback_text):
        self.stop()
        return False

    def __repr__(self) -> str:
        return "AbaroSession(appId={}, appName={}, master={})".format(
            self.appId, self.appName, self.conf.get("abaro.master")
        )


class AbaroStatusTracker:
    def __init__(self, session: AbaroSession):
        self._session = session

    def getJobIdsForGroup(self, group: str) -> list:
        summary = self._session._monitor.summary()
        return [job["jobId"] for job in summary["jobs"]
                if job.get("jobGroup") == group and job.get("state") == "RUNNING"]

    def getJobInfo(self, job_id: int) -> dict | None:
        summary = self._session._monitor.summary()
        for job in summary["jobs"]:
            if job["jobId"] == job_id:
                return job
        return None

    def getStageInfo(self, stage_id: int) -> dict | None:
        summary = self._session._monitor.summary()
        for stage in summary["stages"]:
            if stage["stageId"] == stage_id:
                return stage
        return None

    def getActiveJobIds(self) -> list:
        summary = self._session._monitor.summary()
        return [job["jobId"] for job in summary["jobs"] if job.get("state") == "RUNNING"]

    def getActiveStageIds(self) -> list:
        summary = self._session._monitor.summary()
        return [stage["stageId"] for stage in summary["stages"] if stage.get("state") == "RUNNING"]
_SQL_LITERAL_QUOTE = "'"


def _literal_type(value) -> AbaroType:
    if value is None:
        return AbaroNullType()
    if isinstance(value, bool):
        return AbaroBooleanType()
    if isinstance(value, int):
        if -(2 ** 31) <= value <= 2 ** 31 - 1:
            return AbaroIntegerType()
        return AbaroLongType()
    if isinstance(value, float):
        return AbaroDoubleType()
    if isinstance(value, str):
        return AbaroStringType()
    if isinstance(value, datetime.datetime):
        return AbaroTimestampType()
    if isinstance(value, datetime.date):
        return AbaroDateType()
    if isinstance(value, decimal.Decimal):
        return _infer_type(value)
    raise AbaroTypeError("unsupported literal type {}".format(_type_name(value)))


class AbaroExpression:
    def children(self) -> list:
        return []

    def _key(self):
        return (type(self).__name__,)

    def __eq__(self, other) -> bool:
        return isinstance(other, AbaroExpression) and self._key() == other._key()

    def __hash__(self) -> int:
        return hash(self._key())

    def _sqlString(self) -> str:
        return type(self).__name__

    def __str__(self) -> str:
        return self._sqlString()

    def __repr__(self) -> str:
        return self._sqlString()


class AbaroLiteral(AbaroExpression):
    def __init__(self, value):
        self.value = value
        self.dataType = _literal_type(value)

    def _key(self):
        return ("Literal", self.value, type(self.dataType).__name__)

    def _sqlString(self) -> str:
        if self.value is None:
            return "NULL"
        if isinstance(self.value, str):
            return "'{}'".format(self.value.replace("'", "''"))
        if isinstance(self.value, bool):
            return "true" if self.value else "false"
        if isinstance(self.value, datetime.datetime):
            return "TIMESTAMP '{}'".format(self.value.isoformat())
        if isinstance(self.value, datetime.date):
            return "DATE '{}'".format(self.value.isoformat())
        if isinstance(self.value, decimal.Decimal):
            return str(self.value)
        return str(self.value)


class AbaroUnresolvedAttribute(AbaroExpression):
    def __init__(self, name, qualifier=None, path=None):
        parts = name.split(".") if isinstance(name, str) and "." in name and qualifier is None else None
        if parts is not None and len(parts) > 1 and qualifier is None:
            self.name = parts[-1]
            self.path = parts[1:-1]
            self.qualifier = parts[0]
        else:
            self.name = name
            self.qualifier = qualifier
            self.path = path or []

    def _key(self):
        return ("Attribute", self.qualifier, self.name, tuple(self.path or []))

    def _sqlString(self) -> str:
        base = self.qualifier + "." + self.name if self.qualifier else self.name
        for part in self.path or []:
            base = base + "." + part
        return base


class AbaroBoundAttribute(AbaroExpression):
    def __init__(self, index: int, name: str, data_type, qualifier=None, path=None):
        self.index = index
        self.name = name
        self.dataType = data_type
        self.qualifier = qualifier
        self.path = path or []

    def children(self) -> list:
        return []

    def _key(self):
        return ("BoundAttribute", self.index, self.name, tuple(self.path or []))

    def _sqlString(self) -> str:
        base = "{}.{}".format(self.qualifier, self.name) if self.qualifier else self.name
        for part in self.path:
            base = "{}.{}".format(base, part[1] if isinstance(part, tuple) else part)
        return base


class AbaroAlias(AbaroExpression):

    @property
    def dataType(self):
        return self.child.dataType

    def __init__(self, child, name):
        self.child = child
        self.name = name

    def children(self) -> list:
        return [self.child]

    def _key(self):
        return ("Alias", self.child._key(), self.name)

    def _sqlString(self) -> str:
        return "{} AS {}".format(self.child._sqlString(), self.name)


class AbaroStar(AbaroExpression):
    def __init__(self, qualifier=None):
        self.qualifier = qualifier

    def _key(self):
        return ("Star", self.qualifier)

    def _sqlString(self) -> str:
        return (self.qualifier + ".*") if self.qualifier else "*"


class AbaroBinaryArithmetic(AbaroExpression):
    def __init__(self, op, left, right):
        self.op = op
        self.left = left
        self.right = right

    def children(self) -> list:
        return [self.left, self.right]

    def _key(self):
        return ("Arithmetic", self.op, self.left._key(), self.right._key())

    def _sqlString(self) -> str:
        return "({} {} {})".format(self.left._sqlString(), self.op, self.right._sqlString())


class AbaroUnaryMinus(AbaroExpression):
    def __init__(self, child):
        self.child = child

    def children(self) -> list:
        return [self.child]

    def _key(self):
        return ("UnaryMinus", self.child._key())

    def _sqlString(self) -> str:
        return "(-{})".format(self.child._sqlString())


class AbaroComparison(AbaroExpression):

    @property
    def dataType(self):
        return AbaroBooleanType()
    OPS = ("=", "==", "<>", "!=", "<", "<=", ">", ">=", "<=>")

    def __init__(self, op, left, right):
        if op == "==":
            op = "="
        if op == "!=":
            op = "<>"
        self.op = op
        self.left = left
        self.right = right

    def children(self) -> list:
        return [self.left, self.right]

    def _key(self):
        return ("Comparison", self.op, self.left._key(), self.right._key())

    def _sqlString(self) -> str:
        return "({} {} {})".format(self.left._sqlString(), self.op, self.right._sqlString())


class AbaroAnd(AbaroExpression):

    @property
    def dataType(self):
        return AbaroBooleanType()

    def __init__(self, left, right):
        self.left = left
        self.right = right

    def children(self) -> list:
        return [self.left, self.right]

    def _key(self):
        return ("And", self.left._key(), self.right._key())

    def _sqlString(self) -> str:
        return "({} AND {})".format(self.left._sqlString(), self.right._sqlString())


class AbaroOr(AbaroExpression):

    @property
    def dataType(self):
        return AbaroBooleanType()

    def __init__(self, left, right):
        self.left = left
        self.right = right

    def children(self) -> list:
        return [self.left, self.right]

    def _key(self):
        return ("Or", self.left._key(), self.right._key())

    def _sqlString(self) -> str:
        return "({} OR {})".format(self.left._sqlString(), self.right._sqlString())


class AbaroNot(AbaroExpression):

    @property
    def dataType(self):
        return AbaroBooleanType()

    def __init__(self, child):
        self.child = child

    def children(self) -> list:
        return [self.child]

    def _key(self):
        return ("Not", self.child._key())

    def _sqlString(self) -> str:
        return "(NOT {})".format(self.child._sqlString())


class AbaroIsNull(AbaroExpression):

    @property
    def dataType(self):
        return AbaroBooleanType()

    def __init__(self, child):
        self.child = child

    def children(self) -> list:
        return [self.child]

    def _key(self):
        return ("IsNull", self.child._key())

    def _sqlString(self) -> str:
        return "({} IS NULL)".format(self.child._sqlString())


class AbaroIsNotNull(AbaroExpression):

    @property
    def dataType(self):
        return AbaroBooleanType()

    def __init__(self, child):
        self.child = child

    def children(self) -> list:
        return [self.child]

    def _key(self):
        return ("IsNotNull", self.child._key())

    def _sqlString(self) -> str:
        return "({} IS NOT NULL)".format(self.child._sqlString())


class AbaroIn(AbaroExpression):

    @property
    def dataType(self):
        return AbaroBooleanType()

    def __init__(self, child, values, negated=False):
        self.child = child
        self.values = list(values)
        self.negated = negated

    def children(self) -> list:
        return [self.child] + self.values

    def _key(self):
        return ("In", self.child._key(), tuple(v._key() for v in self.values), self.negated)

    def _sqlString(self) -> str:
        body = ", ".join(v._sqlString() for v in self.values)
        template = "({} NOT IN ({}))" if self.negated else "({} IN ({}))"
        return template.format(self.child._sqlString(), body)


class AbaroBetween(AbaroExpression):

    @property
    def dataType(self):
        return AbaroBooleanType()

    def __init__(self, child, low, high, negated=False):
        self.child = child
        self.low = low
        self.high = high
        self.negated = negated

    def children(self) -> list:
        return [self.child, self.low, self.high]

    def _key(self):
        return ("Between", self.child._key(), self.low._key(), self.high._key(), self.negated)

    def _sqlString(self) -> str:
        template = "({} NOT BETWEEN {} AND {})" if self.negated else "({} BETWEEN {} AND {})"
        return template.format(self.child._sqlString(), self.low._sqlString(), self.high._sqlString())


class AbaroLike(AbaroExpression):

    @property
    def dataType(self):
        return AbaroBooleanType()

    def __init__(self, child, pattern, negated=False, escape=None):
        self.child = child
        self.pattern = pattern
        self.negated = negated
        self.escape = escape

    def children(self) -> list:
        return [self.child]

    def _key(self):
        return ("Like", self.child._key(), self.pattern, self.negated, self.escape)

    def _sqlString(self) -> str:
        template = "({} NOT LIKE '{}')" if self.negated else "({} LIKE '{}')"
        return template.format(self.child._sqlString(), self.pattern)


class AbaroCaseWhen(AbaroExpression):
    def __init__(self, branches, else_value=None):
        self.branches = list(branches)
        self.else_value = else_value

    def children(self) -> list:
        flat = []
        for condition, result in self.branches:
            flat.extend([condition, result])
        if self.else_value is not None:
            flat.append(self.else_value)
        return flat

    def _key(self):
        return ("CaseWhen", tuple((c._key(), r._key()) for c, r in self.branches),
                self.else_value._key() if self.else_value is not None else None)

    def _sqlString(self) -> str:
        parts = []
        for condition, result in self.branches:
            parts.append("WHEN {} THEN {}".format(condition._sqlString(), result._sqlString()))
        if self.else_value is not None:
            parts.append("ELSE {}".format(self.else_value._sqlString()))
        return "CASE {} END".format(" ".join(parts))


class AbaroCoalesce(AbaroExpression):
    def __init__(self, args):
        self.args = list(args)

    def children(self) -> list:
        return self.args

    def _key(self):
        return ("Coalesce", tuple(a._key() for a in self.args))

    def _sqlString(self) -> str:
        return "coalesce({})".format(", ".join(a._sqlString() for a in self.args))


class AbaroNullIf(AbaroExpression):
    def __init__(self, left, right):
        self.left = left
        self.right = right

    def children(self) -> list:
        return [self.left, self.right]

    def _key(self):
        return ("NullIf", self.left._key(), self.right._key())

    def _sqlString(self) -> str:
        return "nullif({}, {})".format(self.left._sqlString(), self.right._sqlString())


class AbaroCast(AbaroExpression):
    def __init__(self, child, target_name, precision=None, scale=None):
        self.child = child
        self.targetName = target_name
        self.precision = precision
        self.scale = scale
        if isinstance(target_name, AbaroType):
            self.dataType = target_name
        elif precision is not None or scale is not None:
            self.dataType = _type_from_sql_name(target_name, precision, scale)
        else:
            self.dataType = _parse_ddl_type(str(target_name))

    def children(self) -> list:
        return [self.child]

    def _key(self):
        return ("Cast", self.child._key(), self.targetName, self.precision, self.scale)

    def _sqlString(self) -> str:
        return "CAST({} AS {})".format(self.child._sqlString(), self.dataType._simpleString())


class AbaroBoundCast(AbaroExpression):
    def __init__(self, child, source_type, target_type):
        self.child = child
        self.sourceType = source_type
        self.dataType = target_type

    def children(self) -> list:
        return [self.child]

    def _key(self):
        return ("BoundCast", self.child._key(), self.dataType._simpleString())

    def _sqlString(self) -> str:
        return "CAST({} AS {})".format(self.child._sqlString(), self.dataType._simpleString())


class AbaroFunctionCall(AbaroExpression):
    def __init__(self, name, args, distinct=False, is_star=False):
        self.name = str(name)
        self.args = list(args)
        self.distinct = distinct
        self.isStar = is_star

    def children(self) -> list:
        return self.args

    def _key(self):
        return ("Function", self.name.lower(), tuple(a._key() for a in self.args), self.distinct, self.isStar)

    def _sqlString(self) -> str:
        inner = ", ".join(a._sqlString() for a in self.args)
        if self.isStar:
            inner = "*"
        if self.distinct:
            inner = "DISTINCT " + inner
        return "{}({})".format(self.name, inner)


class AbaroBoundFunction(AbaroExpression):
    def __init__(self, name, args, data_type, impl_key, category="scalar", distinct=False):
        self.name = name
        self.args = list(args)
        self.dataType = data_type
        self.implKey = impl_key
        self.category = category
        self.distinct = distinct

    def children(self) -> list:
        return self.args

    def _key(self):
        return ("BoundFunction", self.name.lower(), tuple(a._key() for a in self.args))

    def _sqlString(self) -> str:
        return "{}({})".format(self.name, ", ".join(a._sqlString() for a in self.args))


class AbaroUserFunction(AbaroExpression):
    def __init__(self, name, function, args, data_type):
        self.name = name
        self.function = function
        self.args = list(args)
        self.dataType = data_type

    def children(self) -> list:
        return self.args

    def _key(self):
        return ("UserFunction", self.name, tuple(a._key() for a in self.args))

    def _sqlString(self) -> str:
        return "{}({})".format(self.name, ", ".join(a._sqlString() for a in self.args))


class AbaroSubqueryValue(AbaroExpression):
    def __init__(self, plan, subquery_kind="scalar", negated=False, operand=None):
        self.plan = plan
        self.kind = subquery_kind
        self.negated = negated
        self.operand = operand

    def children(self) -> list:
        return [self.operand] if self.operand is not None else []

    def _key(self):
        return ("Subquery", self.kind, self.negated, id(self.plan))

    def _sqlString(self) -> str:
        if self.kind == "scalar":
            return "scalar-subquery"
        if self.kind == "exists":
            return "{}EXISTS(subquery)".format("NOT " if self.negated else "")
        return "{} IN (subquery)".format("NOT " if self.negated else "")


class AbaroSortOrder(AbaroExpression):

    @property
    def dataType(self):
        return self.child.dataType

    def __init__(self, child, ascending=True, nulls_first=None):
        self.child = child
        self.ascending = ascending
        if nulls_first is None:
            self.nullsFirst = ascending
        else:
            self.nullsFirst = nulls_first

    def children(self) -> list:
        return [self.child]

    def _key(self):
        return ("SortOrder", self.child._key(), self.ascending, self.nullsFirst)

    def _sqlString(self) -> str:
        direction = "ASC" if self.ascending else "DESC"
        nulls = "NULLS FIRST" if self.nullsFirst else "NULLS LAST"
        return "{} {} {}".format(self.child._sqlString(), direction, nulls)


def _and3(a, b):
    if a is False or b is False:
        return False
    if a is None or b is None:
        return None
    return True


def _or3(a, b):
    if a is True or b is True:
        return True
    if a is None or b is None:
        return None
    return False


def _not3(a):
    if a is None:
        return None
    return not a


def _cast_value(value, target: AbaroType, source: AbaroType):
    if value is None:
        return None
    kind = type(target)
    source_kind = type(source)
    if kind is AbaroNullType:
        return None
    if kind is source_kind and kind not in (AbaroDecimalType, AbaroArrayType, AbaroMapType, AbaroStructType):
        return value
    if kind in (AbaroByteType, AbaroShortType, AbaroIntegerType, AbaroLongType):
        if isinstance(value, bool):
            return int(value)
        if isinstance(value, int):
            return value
        if isinstance(value, float):
            return int(value)
        if isinstance(value, str):
            try:
                return int(value.strip())
            except ValueError:
                return None
        if isinstance(value, decimal.Decimal):
            return int(value)
        return None
    if kind in (AbaroFloatType, AbaroDoubleType):
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return float(value)
        if isinstance(value, decimal.Decimal):
            return float(value)
        if isinstance(value, bool):
            return 1.0 if value else 0.0
        if isinstance(value, str):
            try:
                return float(value.strip())
            except ValueError:
                return None
        return None
    if kind is AbaroDecimalType:
        try:
            if isinstance(value, decimal.Decimal):
                return _quantize_decimal(value, target)
            if isinstance(value, bool):
                return _quantize_decimal(decimal.Decimal(int(value)), target)
            if isinstance(value, int):
                return _quantize_decimal(decimal.Decimal(value), target)
            if isinstance(value, float):
                return _quantize_decimal(decimal.Decimal(str(value)), target)
            if isinstance(value, str):
                return _quantize_decimal(decimal.Decimal(value.strip()), target)
        except (decimal.InvalidOperation, ValueError, ArithmeticError):
            return None
        return None
    if kind is AbaroStringType:
        return _value_to_string(value)
    if kind is AbaroBooleanType:
        if isinstance(value, bool):
            return value
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return value != 0
        if isinstance(value, str):
            lowered = value.strip().lower()
            if lowered in ("true", "t", "1", "yes"):
                return True
            if lowered in ("false", "f", "0", "no"):
                return False
        return None
    if kind is AbaroDateType:
        if isinstance(value, datetime.datetime):
            return value.date()
        if isinstance(value, datetime.date):
            return value
        if isinstance(value, str):
            return _parse_iso_date(value)
        return None
    if kind is AbaroTimestampType:
        if isinstance(value, datetime.datetime):
            return value
        if isinstance(value, datetime.date):
            return datetime.datetime(value.year, value.month, value.day)
        if isinstance(value, str):
            return _parse_iso_datetime(value)
        return None
    if kind is AbaroArrayType:
        if isinstance(value, (list, tuple)):
            fallback = source.elementType if isinstance(source, AbaroArrayType) else AbaroNullType()
            return [_cast_value(item, target.elementType, _item_source_type(item, fallback))
                    for item in value]
        return None
    if kind is AbaroStructType:
        source_fields = source.fields if isinstance(source, AbaroStructType) and \
            len(source.fields) == len(target.fields) else None
        if isinstance(value, (tuple, list)) and len(value) == len(target.fields):
            return tuple(
                _cast_value(item, field.type,
                            _item_source_type(item, source_fields[position].type if source_fields is not None else AbaroNullType()))
                for position, (item, field) in enumerate(zip(value, target.fields))
            )
        if isinstance(value, dict):
            return tuple(
                _cast_value(value.get(field.name), field.type,
                            _item_source_type(value.get(field.name), AbaroNullType()))
                for field in target.fields
            )
        return None
    if kind is AbaroMapType:
        if isinstance(value, dict):
            key_fallback = source.keyType if isinstance(source, AbaroMapType) else AbaroNullType()
            val_fallback = source.valueType if isinstance(source, AbaroMapType) else AbaroNullType()
            result = {}
            for k, v in value.items():
                ck = _cast_value(k, target.keyType, _item_source_type(k, key_fallback))
                cv = _cast_value(v, target.valueType, _item_source_type(v, val_fallback))
                if ck is not None:
                    result[ck] = cv
            return result
        return None
    return None


def _item_source_type(item, fallback: AbaroType) -> AbaroType:
    if item is None:
        return AbaroNullType()
    try:
        return _literal_type(item)
    except AbaroTypeError:
        return fallback


def _value_to_string(value) -> str:
    if value is None:
        return None
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, datetime.datetime):
        return value.isoformat()
    if isinstance(value, datetime.date):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, float):
        return repr(value)
    if isinstance(value, (list, tuple)):
        return json.dumps([_jsonable(item) for item in value], separators=(",", ":"))
    if isinstance(value, dict):
        return json.dumps({str(k): _jsonable(v) for k, v in value.items()}, separators=(",", ":"))
    return str(value)


def _jsonable(value):
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    return value


def _compile_like_pattern(pattern: str, escape: str | None):
    escape_char = escape if escape else "\\"
    parts = ["^"]
    index = 0
    while index < len(pattern):
        char = pattern[index]
        if escape_char is not None and char == escape_char and index + 1 < len(pattern):
            parts.append(re.escape(pattern[index + 1]))
            index += 2
            continue
        if char == "%":
            parts.append(".*")
        elif char == "_":
            parts.append(".")
        else:
            parts.append(re.escape(char))
        index += 1
    parts.append("$")
    return re.compile("".join(parts), re.DOTALL)
def _numeric_type_rank(data_type: AbaroType) -> int:
    if isinstance(data_type, AbaroByteType):
        return 1
    if isinstance(data_type, AbaroShortType):
        return 2
    if isinstance(data_type, AbaroIntegerType):
        return 3
    if isinstance(data_type, AbaroLongType):
        return 4
    if isinstance(data_type, AbaroDecimalType):
        return 5
    if isinstance(data_type, AbaroFloatType):
        return 6
    if isinstance(data_type, AbaroDoubleType):
        return 7
    return 0


def _is_numeric_type(data_type: AbaroType) -> bool:
    return _numeric_type_rank(data_type) > 0


def _is_string_type(data_type: AbaroType) -> bool:
    return isinstance(data_type, AbaroStringType)


def _widen_numeric(left: AbaroType, right: AbaroType) -> AbaroType:
    if isinstance(left, AbaroDecimalType) and isinstance(right, AbaroDecimalType):
        scale = max(left.scale, right.scale)
        precision = max(left.precision - left.scale, right.precision - right.scale) + scale + 1
        return AbaroDecimalType(min(38, precision), scale)
    if isinstance(left, AbaroDecimalType) or isinstance(right, AbaroDecimalType):
        decimal_side = left if isinstance(left, AbaroDecimalType) else right
        other = right if isinstance(left, AbaroDecimalType) else left
        if isinstance(other, (AbaroFloatType, AbaroDoubleType)):
            return AbaroDoubleType()
        whole_digits = 19 if isinstance(other, AbaroLongType) else 10
        scale = decimal_side.scale
        return AbaroDecimalType(min(38, whole_digits + scale + 1), scale)
    return left if _numeric_type_rank(left) >= _numeric_type_rank(right) else right


def _common_comparison_type(left: AbaroType, right: AbaroType):
    if isinstance(left, AbaroNullType):
        return right
    if isinstance(right, AbaroNullType):
        return left
    if isinstance(left, AbaroBooleanType) and isinstance(right, AbaroBooleanType):
        return AbaroBooleanType()
    if _is_numeric_type(left) and _is_numeric_type(right):
        return _widen_numeric(left, right)
    if _is_numeric_type(left) and _is_string_type(right):
        return left
    if _is_string_type(left) and _is_numeric_type(right):
        return right
    if _is_string_type(left) and _is_string_type(right):
        return AbaroStringType()
    if isinstance(left, (AbaroDateType, AbaroTimestampType)) or isinstance(right, (AbaroDateType, AbaroTimestampType)):
        if isinstance(left, (AbaroDateType, AbaroTimestampType)) and isinstance(right, (AbaroDateType, AbaroTimestampType)):
            return AbaroTimestampType() if isinstance(left, AbaroTimestampType) or isinstance(right, AbaroTimestampType) else AbaroDateType()
        if _is_string_type(left) or _is_string_type(right):
            if isinstance(left, AbaroTimestampType) or isinstance(right, AbaroTimestampType):
                return AbaroTimestampType()
            return AbaroDateType()
    return None


def _comparison_operands_match(left: AbaroType, right: AbaroType) -> bool:
    return _common_comparison_type(left, right) is not None


class AbaroExpressionAnalyzer:
    def __init__(self, schema: AbaroSchema, qualifier=None, case_sensitive=False, udf_registry=None,
                 qualifiers=None):
        self.schema = schema
        self.qualifier = qualifier
        self.caseSensitive = case_sensitive
        self.udfRegistry = udf_registry or {}
        self.fieldQualifiers = qualifiers

    def field_names(self) -> list:
        return self.schema.fieldNames()

    def resolve(self, expr: AbaroExpression) -> AbaroExpression:
        if isinstance(expr, AbaroLiteral):
            return expr
        if isinstance(expr, AbaroBoundAttribute):
            return expr
        if isinstance(expr, AbaroUnresolvedAttribute):
            return self._bind_attribute(expr.name, expr.qualifier, expr.path)
        if isinstance(expr, AbaroAlias):
            return AbaroAlias(self.resolve(expr.child), expr.name)
        if isinstance(expr, AbaroStar):
            raise AbaroAnalysisError(
                "'*' is only allowed as a top-level select item, not inside expressions"
            )
        if isinstance(expr, AbaroBinaryArithmetic):
            return self._resolve_arithmetic(expr)
        if isinstance(expr, AbaroUnaryMinus):
            child = self.resolve(expr.child)
            if not _is_numeric_type(child.dataType):
                raise AbaroAnalysisError(
                    "unary minus requires a numeric operand, got {}".format(child.dataType._simpleString())
                )
            resolved = AbaroUnaryMinus(child)
            resolved.dataType = child.dataType
            return resolved
        if isinstance(expr, AbaroComparison):
            return self._resolve_comparison(expr)
        if isinstance(expr, AbaroAnd):
            left = self._resolve_boolean_operand(expr.left, "AND")
            right = self._resolve_boolean_operand(expr.right, "AND")
            return AbaroAnd(left, right)
        if isinstance(expr, AbaroOr):
            left = self._resolve_boolean_operand(expr.left, "OR")
            right = self._resolve_boolean_operand(expr.right, "OR")
            return AbaroOr(left, right)
        if isinstance(expr, AbaroNot):
            child = self._resolve_boolean_operand(expr.child, "NOT")
            return AbaroNot(child)
        if isinstance(expr, AbaroIsNull):
            return AbaroIsNull(self.resolve(expr.child))
        if isinstance(expr, AbaroIsNotNull):
            return AbaroIsNotNull(self.resolve(expr.child))
        if isinstance(expr, AbaroIn):
            child = self.resolve(expr.child)
            values = [self.resolve(value) for value in expr.values]
            target = child.dataType
            for value in values:
                common = _common_comparison_type(target, value.dataType)
                if common is None:
                    raise AbaroAnalysisError(
                        "IN list value of type {} cannot be compared with {}".format(
                            value.dataType._simpleString(), target._simpleString()
                        )
                    )
                target = common
            if not isinstance(child.dataType, AbaroNullType) and child.dataType != target:
                child = AbaroBoundCast(child, child.dataType, target)
            cast_values = []
            for value in values:
                if not isinstance(value.dataType, AbaroNullType) and value.dataType != target:
                    value = AbaroBoundCast(value, value.dataType, target)
                cast_values.append(value)
            return AbaroIn(child, cast_values, expr.negated)
        if isinstance(expr, AbaroBetween):
            child = self.resolve(expr.child)
            low = self.resolve(expr.low)
            high = self.resolve(expr.high)
            common = _common_comparison_type(child.dataType, low.dataType)
            if common is None or _common_comparison_type(child.dataType, high.dataType) is None:
                raise AbaroAnalysisError("BETWEEN bounds are not comparable with the tested expression")
            common = _common_comparison_type(common, high.dataType)
            if common is not None:
                if not isinstance(child.dataType, AbaroNullType) and child.dataType != common:
                    child = AbaroBoundCast(child, child.dataType, common)
                if not isinstance(low.dataType, AbaroNullType) and low.dataType != common:
                    low = AbaroBoundCast(low, low.dataType, common)
                if not isinstance(high.dataType, AbaroNullType) and high.dataType != common:
                    high = AbaroBoundCast(high, high.dataType, common)
            return AbaroBetween(child, low, high, expr.negated)
        if isinstance(expr, AbaroLike):
            child = self.resolve(expr.child)
            if not _is_string_type(child.dataType) and not isinstance(child.dataType, AbaroNullType):
                raise AbaroAnalysisError(
                    "LIKE requires a string operand, got {}".format(child.dataType._simpleString())
                )
            return AbaroLike(child, expr.pattern, expr.negated, expr.escape)
        if isinstance(expr, AbaroCaseWhen):
            return self._resolve_case(expr)
        if isinstance(expr, AbaroCoalesce):
            args = [self.resolve(arg) for arg in expr.args]
            result_type = self._common_type_all([arg.dataType for arg in args])
            if result_type is None:
                raise AbaroAnalysisError("COALESCE arguments have incompatible types")
            cast_args = [self._maybe_cast(arg, result_type) for arg in args]
            resolved = AbaroCoalesce(cast_args)
            resolved.dataType = result_type
            return resolved
        if isinstance(expr, AbaroNullIf):
            left = self.resolve(expr.left)
            right = self.resolve(expr.right)
            common = _common_comparison_type(left.dataType, right.dataType)
            if common is None:
                raise AbaroAnalysisError("NULLIF arguments are not comparable")
            if not isinstance(left.dataType, AbaroNullType) and left.dataType != common:
                left = AbaroBoundCast(left, left.dataType, common)
            if not isinstance(right.dataType, AbaroNullType) and right.dataType != common:
                right = AbaroBoundCast(right, right.dataType, common)
            resolved = AbaroNullIf(left, right)
            resolved.dataType = left.dataType
            return resolved
        if isinstance(expr, AbaroCast):
            child = self.resolve(expr.child)
            return AbaroBoundCast(child, child.dataType, expr.dataType)
        if isinstance(expr, AbaroFunctionCall):
            return self._resolve_function(expr)
        if isinstance(expr, (AbaroBoundFunction, AbaroUserFunction, AbaroBoundCast, AbaroSortOrder)):
            return expr
        if isinstance(expr, _ExplodeMarker):
            return type(expr)(self.resolve(expr.child))
        if isinstance(expr, AbaroSubqueryValue):
            return expr
        if isinstance(expr, AbaroCaseWhen):
            return self._resolve_case(expr)
        raise AbaroAnalysisError("unsupported expression node {}".format(_type_name(expr)))

    def _bind_attribute(self, name, qualifier, path) -> AbaroBoundAttribute:
        if qualifier is not None and (self.qualifier is None or not self._names_equal(qualifier, self.qualifier)):
            struct_candidates = []
            for index, field in enumerate(self.schema.fields):
                if self._names_equal(field.name, qualifier):
                    struct_candidates.append((index, field))
            if len(struct_candidates) == 1:
                index, field = struct_candidates[0]
                combined_path = list(path or []) + [name]
                accessors = []
                current_type = field.type
                for part in combined_path:
                    if isinstance(current_type, AbaroStructType):
                        field_index = _struct_find(current_type, part) if not self.caseSensitive \
                            else current_type.indexOf(part)
                        if field_index < 0:
                            raise AbaroAnalysisError(
                                "struct field '{}' does not exist in {}".format(part, current_type._simpleString())
                            )
                        accessors.append(("index", field_index))
                        current_type = current_type.fields[field_index].type
                    elif isinstance(current_type, AbaroMapType):
                        accessors.append(("key", part))
                        current_type = current_type.valueType
                    else:
                        raise AbaroAnalysisError(
                            "cannot access field '{}' on type {}".format(part, current_type._simpleString())
                        )
                return AbaroBoundAttribute(index, qualifier, current_type, self.qualifier, accessors)
        if qualifier is not None and self.qualifier is not None:
            if not self._names_equal(qualifier, self.qualifier):
                raise AbaroAnalysisError(
                    "column reference {}.{} cannot be resolved; this side of the plan is qualified as {}".format(
                        qualifier, name, self.qualifier
                    )
                )
        candidates = []
        for index, field in enumerate(self.schema.fields):
            if self._names_equal(field.name, name):
                candidates.append((index, field))
        if not candidates:
            raise AbaroAnalysisError(
                "column '{}' cannot be resolved from {}".format(
                    self._qualified_display(name, qualifier), self.schema._simpleString()
                )
            )
        if len(candidates) > 1:
            raise AbaroAnalysisError(
                "column reference '{}' is ambiguous; it matches multiple fields {}".format(
                    name, [field.name for _, field in candidates]
                )
            )
        index, field = candidates[0]
        accessors = []
        current_type = field.type
        for part in path or []:
            if isinstance(current_type, AbaroStructType):
                field_index = current_type.indexOf(part) if self.caseSensitive else _struct_find(current_type, part)
                if field_index < 0:
                    raise AbaroAnalysisError(
                        "struct field '{}' does not exist in {}".format(part, current_type._simpleString())
                    )
                accessors.append(("index", field_index))
                current_type = current_type.fields[field_index].type
            elif isinstance(current_type, AbaroMapType):
                accessors.append(("key", part))
                current_type = current_type.valueType
            else:
                raise AbaroAnalysisError(
                    "cannot access field '{}' on type {}".format(part, current_type._simpleString())
                )
        return AbaroBoundAttribute(index, field.name, current_type, self.qualifier, accessors)

    def _names_equal(self, first: str, second: str) -> bool:
        if self.caseSensitive:
            return first == second
        return first.lower() == second.lower()

    def _qualified_display(self, name, qualifier) -> str:
        return "{}.{}".format(qualifier, name) if qualifier else name

    def _resolve_boolean_operand(self, expr, operator: str) -> AbaroExpression:
        resolved = self.resolve(expr)
        if not isinstance(resolved.dataType, AbaroBooleanType) and not isinstance(resolved.dataType, AbaroNullType):
            if _is_numeric_type(resolved.dataType):
                return AbaroBoundCast(resolved, resolved.dataType, AbaroBooleanType())
            raise AbaroAnalysisError(
                "operand of {} must be boolean, got {}".format(operator, resolved.dataType._simpleString())
            )
        return resolved

    def _resolve_arithmetic(self, expr: AbaroBinaryArithmetic) -> AbaroExpression:
        left = self.resolve(expr.left)
        right = self.resolve(expr.right)
        if not _is_numeric_type(left.dataType) or not _is_numeric_type(right.dataType):
            raise AbaroAnalysisError(
                "arithmetic operation '{}' requires numeric operands, got {} and {}".format(
                    expr.op, left.dataType._simpleString(), right.dataType._simpleString()
                )
            )
        if expr.op == "/":
            result_type = AbaroDoubleType()
        elif expr.op == "div":
            result_type = AbaroLongType()
        elif expr.op == "pow":
            result_type = AbaroDoubleType()
        else:
            result_type = _widen_numeric(left.dataType, right.dataType)
        resolved = AbaroBinaryArithmetic(expr.op, left, right)
        resolved.dataType = result_type
        return resolved

    def _resolve_comparison(self, expr: AbaroComparison) -> AbaroExpression:
        left = self.resolve(expr.left)
        right = self.resolve(expr.right)
        common = _common_comparison_type(left.dataType, right.dataType)
        if common is None and not (isinstance(left.dataType, AbaroNullType) or isinstance(right.dataType, AbaroNullType)):
            raise AbaroAnalysisError(
                "cannot compare {} with {} using '{}'".format(
                    left.dataType._simpleString(), right.dataType._simpleString(), expr.op
                )
            )
        if common is not None:
            if not isinstance(left.dataType, AbaroNullType) and left.dataType != common:
                left = AbaroBoundCast(left, left.dataType, common)
            if not isinstance(right.dataType, AbaroNullType) and right.dataType != common:
                right = AbaroBoundCast(right, right.dataType, common)
        return AbaroComparison(expr.op, left, right)

    def _resolve_case(self, expr: AbaroCaseWhen) -> AbaroExpression:
        branches = []
        for condition, result in expr.branches:
            branches.append((self._resolve_boolean_operand(condition, "CASE WHEN"), self.resolve(result)))
        else_value = self.resolve(expr.else_value) if expr.else_value is not None else None
        result_types = [result.dataType for _, result in branches]
        if else_value is not None:
            result_types.append(else_value.dataType)
        else:
            result_types.append(AbaroNullType())
        common = self._common_type_all(result_types)
        if common is None:
            raise AbaroAnalysisError("CASE branches have incompatible types")
        branches = [
            (condition, self._maybe_cast(result, common) if result.dataType != common else result)
            for condition, result in branches
        ]
        if else_value is not None and else_value.dataType != common:
            else_value = self._maybe_cast(else_value, common)
        resolved = AbaroCaseWhen(branches, else_value)
        resolved.dataType = common
        return resolved

    def _common_type_all(self, types: list):
        current = types[0] if types else AbaroNullType()
        for other in types[1:]:
            candidate = _common_comparison_type(current, other)
            if candidate is None:
                if isinstance(current, (AbaroArrayType, AbaroMapType, AbaroStructType)):
                    return current if current == other else AbaroStringType()
                return None
            current = candidate
        return current

    def _maybe_cast(self, expr: AbaroExpression, target: AbaroType) -> AbaroExpression:
        if expr.dataType == target or isinstance(expr.dataType, AbaroNullType):
            return expr
        return AbaroBoundCast(expr, expr.dataType, target)

    def _resolve_function(self, expr: AbaroFunctionCall) -> AbaroExpression:
        name = expr.name.lower()
        udf = self.udfRegistry.get(name) if self.udfRegistry else None
        if udf is not None:
            if len(expr.args) != len(udf["argCount"]) if isinstance(udf.get("argCount"), list) else \
               len(expr.args) < udf.get("minArgs", 0) or len(expr.args) > udf.get("maxArgs", 99):
                raise AbaroAnalysisError(
                    "user defined function {} does not accept {} arguments".format(expr.name, len(expr.args))
                )
            args = [self.resolve(arg) for arg in expr.args]
            return_type = udf.get("returnType")
            if return_type is None:
                try:
                    return_type = _literal_type(udf["function"](*([None] * len(args))))
                except Exception:
                    return_type = AbaroNullType()
            return AbaroUserFunction(name, udf["function"], args, return_type)
        if name == "coalesce":
            return self.resolve(AbaroCoalesce(expr.args))
        if name == "nullif":
            if len(expr.args) != 2:
                raise AbaroAnalysisError("nullif expects exactly 2 arguments")
            return self.resolve(AbaroNullIf(expr.args[0], expr.args[1]))
        if name == "get_field":
            if len(expr.args) != 2:
                raise AbaroAnalysisError("get_field expects exactly 2 arguments")
            target = self.resolve(expr.args[0])
            key_expr = self.resolve(expr.args[1])
            if isinstance(target.dataType, AbaroStructType) and isinstance(key_expr, AbaroLiteral) and isinstance(key_expr.value, str):
                field_index = _struct_find(target.dataType, key_expr.value) if not self.caseSensitive else target.dataType.indexOf(key_expr.value)
                if field_index < 0:
                    raise AbaroAnalysisError(
                        "struct field '{}' does not exist in {}".format(key_expr.value, target.dataType._simpleString())
                    )
                return AbaroBoundFunction(
                    "get_field", [target, AbaroLiteral(field_index)],
                    target.dataType.fields[field_index].type, "get_field", "scalar", False,
                )
            if isinstance(target.dataType, AbaroMapType):
                return AbaroBoundFunction(
                    "get_field", [target, key_expr],
                    target.dataType.valueType, "get_field", "scalar", False,
                )
        spec = _lookup_builtin(name)
        if spec is None:
            raise AbaroAnalysisError(
                "unknown function {}; registered functions: {}".format(
                    expr.name, ", ".join(sorted(_BUILTIN_NAMES))
                )
            )
        arg_count = len(expr.args)
        if arg_count < spec["minArgs"] or arg_count > spec["maxArgs"]:
            raise AbaroAnalysisError(
                "function {} expects {} {} argument(s), got {}".format(
                    expr.name,
                    spec["minArgs"] if spec["minArgs"] == spec["maxArgs"] else "between {} and".format(spec["minArgs"]),
                    spec["maxArgs"], arg_count,
                )
            )
        if spec.get("noDistinct") and expr.distinct:
            raise AbaroAnalysisError("function {} does not support DISTINCT".format(expr.name))
        args = [self.resolve(arg) for arg in expr.args]
        coerced = []
        for position, arg in enumerate(args):
            expectation = spec["argTypes"][min(position, len(spec["argTypes"]) - 1)]
            coerced.append(self._coerce_function_arg(name, arg, expectation))
        return AbaroBoundFunction(name, coerced, spec["returnType"](coerced), name,
                                 spec.get("category", "scalar"), expr.distinct)

    def _coerce_function_arg(self, name, arg, expectation):
        data_type = arg.dataType
        if expectation == "any":
            return arg
        if expectation == "numeric":
            if not _is_numeric_type(data_type):
                raise AbaroAnalysisError(
                    "function {} requires numeric argument, got {}".format(name, data_type._simpleString())
                )
            return arg
        if expectation == "string":
            if _is_string_type(data_type) or isinstance(data_type, AbaroNullType):
                return arg
            return AbaroBoundCast(arg, data_type, AbaroStringType())
        if expectation == "int":
            if isinstance(data_type, (AbaroIntegerType, AbaroLongType, AbaroShortType, AbaroByteType)):
                return arg
            if _is_numeric_type(data_type) or _is_string_type(data_type):
                return AbaroBoundCast(arg, data_type, AbaroIntegerType())
            raise AbaroAnalysisError(
                "function {} requires an integer argument, got {}".format(name, data_type._simpleString())
            )
        if expectation == "date":
            if isinstance(data_type, (AbaroDateType, AbaroTimestampType)):
                return AbaroBoundCast(arg, data_type, AbaroDateType())
            if _is_string_type(data_type):
                return AbaroBoundCast(arg, data_type, AbaroDateType())
            raise AbaroAnalysisError(
                "function {} requires a date argument, got {}".format(name, data_type._simpleString())
            )
        if expectation == "datetime":
            if isinstance(data_type, (AbaroDateType, AbaroTimestampType)):
                return arg
            if _is_string_type(data_type):
                return AbaroBoundCast(arg, data_type, AbaroTimestampType())
            raise AbaroAnalysisError(
                "function {} requires a date or timestamp argument, got {}".format(name, data_type._simpleString())
            )
        if expectation == "boolean":
            if isinstance(data_type, (AbaroBooleanType, AbaroNullType)):
                return arg
            raise AbaroAnalysisError(
                "function {} requires a boolean argument, got {}".format(name, data_type._simpleString())
            )
        return arg


def _struct_find(struct_type: AbaroStructType, name: str) -> int:
    lowered = name.lower()
    for index, field in enumerate(struct_type.fields):
        if field.name.lower() == lowered:
            return index
    return -1


def _compare_values(left, right, op: str):
    if op == "<=>":
        if left is None and right is None:
            return True
        if left is None or right is None:
            return False
        return left == right
    if left is None or right is None:
        return None
    if op == "=":
        return left == right
    if op == "<>":
        return left != right
    if op == "<":
        return left < right
    if op == "<=":
        return left <= right
    if op == ">":
        return left > right
    if op == ">=":
        return left >= right
    raise AbaroAnalysisError("unknown comparison operator {}".format(op))


def compile_expression(expr: AbaroExpression):
    if isinstance(expr, AbaroLiteral):
        value = expr.value
        return lambda row: value
    if isinstance(expr, AbaroBoundAttribute):
        index = expr.index
        accessors = list(expr.path or [])
        if not accessors:
            return lambda row: row[index]
        def access(row, index=index, accessors=accessors):
            value = row[index]
            for kind, payload in accessors:
                if value is None:
                    return None
                if kind == "index":
                    value = value[payload]
                else:
                    value = value.get(payload)
            return value
        return access
    if isinstance(expr, AbaroAlias):
        return compile_expression(expr.child)
    if isinstance(expr, AbaroBinaryArithmetic):
        left_fn = compile_expression(expr.left)
        right_fn = compile_expression(expr.right)
        op = expr.op
        if op == "+":
            def add(row):
                a, b = left_fn(row), right_fn(row)
                if a is None or b is None:
                    return None
                return a + b
            return add
        if op == "-":
            def sub(row):
                a, b = left_fn(row), right_fn(row)
                if a is None or b is None:
                    return None
                return a - b
            return sub
        if op == "*":
            def mul(row):
                a, b = left_fn(row), right_fn(row)
                if a is None or b is None:
                    return None
                return a * b
            return mul
        if op == "/":
            def div(row):
                a, b = left_fn(row), right_fn(row)
                if a is None or b is None:
                    return None
                if b == 0:
                    return None
                return a / b
            return div
        if op in ("div", "mod_int"):
            def intdiv(row):
                a, b = left_fn(row), right_fn(row)
                if a is None or b is None or b == 0:
                    return None
                if isinstance(a, int) and isinstance(b, int):
                    quotient = abs(a) // abs(b)
                    return quotient if (a >= 0) == (b >= 0) else -quotient
                return math.trunc(a / b)
            return intdiv
        if op == "%":
            def mod(row):
                a, b = left_fn(row), right_fn(row)
                if a is None or b is None or b == 0:
                    return None
                if isinstance(a, int) and isinstance(b, int):
                    sign = -1 if a < 0 else 1
                    return sign * (abs(a) % abs(b))
                if isinstance(a, decimal.Decimal) and isinstance(b, decimal.Decimal):
                    sign = -1 if a < 0 else 1
                    return sign * (abs(a) % abs(b))
                return math.fmod(a, b)
            return mod
        if op == "pow":
            def power(row):
                a, b = left_fn(row), right_fn(row)
                if a is None or b is None:
                    return None
                try:
                    return a ** b
                except OverflowError:
                    return math.inf if a > 1 else 0.0
            return power
        raise AbaroAnalysisError("unknown arithmetic operator {}".format(op))
    if isinstance(expr, AbaroUnaryMinus):
        child_fn = compile_expression(expr.child)
        return lambda row: (None if child_fn(row) is None else -child_fn(row))
    if isinstance(expr, AbaroComparison):
        left_fn = compile_expression(expr.left)
        right_fn = compile_expression(expr.right)
        op = expr.op
        return lambda row: _compare_values(left_fn(row), right_fn(row), op)
    if isinstance(expr, AbaroAnd):
        left_fn = compile_expression(expr.left)
        right_fn = compile_expression(expr.right)
        return lambda row: _and3(left_fn(row), right_fn(row))
    if isinstance(expr, AbaroOr):
        left_fn = compile_expression(expr.left)
        right_fn = compile_expression(expr.right)
        return lambda row: _or3(left_fn(row), right_fn(row))
    if isinstance(expr, AbaroNot):
        child_fn = compile_expression(expr.child)
        return lambda row: _not3(child_fn(row))
    if isinstance(expr, AbaroIsNull):
        child_fn = compile_expression(expr.child)
        return lambda row: child_fn(row) is None
    if isinstance(expr, AbaroIsNotNull):
        child_fn = compile_expression(expr.child)
        return lambda row: child_fn(row) is not None
    if isinstance(expr, AbaroIn):
        child_fn = compile_expression(expr.child)
        value_fns = [compile_expression(value) for value in expr.values]
        negated = expr.negated

        def in_fn(row, child_fn=child_fn, value_fns=value_fns, negated=negated):
            left = child_fn(row)
            if left is None:
                return None
            matched = False
            has_null = False
            for value_fn in value_fns:
                other = value_fn(row)
                if other is None:
                    has_null = True
                elif left == other:
                    matched = True
                    break
            if matched:
                return not negated
            if has_null:
                return None
            return negated
        return in_fn
    if isinstance(expr, AbaroBetween):
        child_fn = compile_expression(expr.child)
        low_fn = compile_expression(expr.low)
        high_fn = compile_expression(expr.high)
        negated = expr.negated
        def between(row):
            value = child_fn(row)
            low = _compare_values(value, low_fn(row), ">=")
            high = _compare_values(value, high_fn(row), "<=")
            result = _and3(low, high)
            if result is None:
                return None
            return (not result) if negated else result
        return between
    if isinstance(expr, AbaroLike):
        child_fn = compile_expression(expr.child)
        pattern = _compile_like_pattern(expr.pattern, expr.escape)
        negated = expr.negated
        def like(row):
            value = child_fn(row)
            if value is None:
                return None
            matched = pattern.match(value) is not None
            return (not matched) if negated else matched
        return like
    if isinstance(expr, AbaroCaseWhen):
        branch_fns = [(compile_expression(cond), compile_expression(result)) for cond, result in expr.branches]
        else_fn = compile_expression(expr.else_value) if expr.else_value is not None else None
        def case_when(row):
            for condition_fn, result_fn in branch_fns:
                if condition_fn(row) is True:
                    return result_fn(row)
            return else_fn(row) if else_fn is not None else None
        return case_when
    if isinstance(expr, AbaroCoalesce):
        arg_fns = [compile_expression(arg) for arg in expr.args]
        def coalesce(row):
            for arg_fn in arg_fns:
                value = arg_fn(row)
                if value is not None:
                    return value
            return None
        return coalesce
    if isinstance(expr, AbaroNullIf):
        left_fn = compile_expression(expr.left)
        right_fn = compile_expression(expr.right)
        def nullif(row):
            left = left_fn(row)
            right = right_fn(row)
            if left is None:
                return None
            if right is not None and left == right:
                return None
            return left
        return nullif
    if isinstance(expr, AbaroBoundCast):
        child_fn = compile_expression(expr.child)
        target = expr.dataType
        source = expr.sourceType
        return lambda row: _cast_value(child_fn(row), target, source)
    if isinstance(expr, AbaroBoundFunction):
        return _compile_bound_function(expr)
    if isinstance(expr, AbaroUserFunction):
        function = expr.function
        arg_fns = [compile_expression(arg) for arg in expr.args]
        def call_udf(row):
            return function(*[arg_fn(row) for arg_fn in arg_fns])
        return call_udf
    if isinstance(expr, AbaroSortOrder):
        return compile_expression(expr.child)
    if isinstance(expr, AbaroSubqueryValue):
        raise AbaroAnalysisError("subquery values must be evaluated by the query planner, not compiled inline")
    raise AbaroAnalysisError("cannot compile expression node {}".format(_type_name(expr)))
_BUILTIN_REGISTRY: dict = {}
_BUILTIN_NAMES: set = set()


def _register_builtin(name, category, min_args, max_args, arg_types, return_type, impl_builder=None,
                      no_distinct=False):
    _BUILTIN_REGISTRY[name] = {
        "category": category, "minArgs": min_args, "maxArgs": max_args, "argTypes": arg_types,
        "returnType": return_type, "impl": impl_builder, "noDistinct": no_distinct,
    }
    _BUILTIN_NAMES.add(name)


def _lookup_builtin(name: str):
    return _BUILTIN_REGISTRY.get(name)


def _make_greatest(is_greatest: bool):
    def builder(arg_fns, arg_types):
        def apply(row):
            values = [fn(row) for fn in arg_fns]
            non_null = [value for value in values if value is not None]
            if not non_null:
                return None
            try:
                return max(non_null) if is_greatest else min(non_null)
            except TypeError:
                raise AbaroTypeError(
                    "greatest/least arguments are not mutually comparable: {}".format(
                        ", ".join(_type_name(value) for value in non_null))
                )
        return apply
    return builder


def _string_return(arg_types):
    return AbaroStringType()


def _int_return(arg_types):
    return AbaroIntegerType()


def _long_return(arg_types):
    return AbaroLongType()


def _double_return(arg_types):
    return AbaroDoubleType()


def _date_return(arg_types):
    return AbaroDateType()


def _timestamp_return(arg_types):
    return AbaroTimestampType()


def _boolean_return(arg_types):
    return AbaroBooleanType()


def _first_arg_type(arg_exprs):
    return arg_exprs[0].dataType if arg_exprs else AbaroNullType()


def _array_of_first(arg_exprs):
    return AbaroArrayType(arg_exprs[0].dataType if arg_exprs else AbaroNullType())


def _sum_return(arg_exprs):
    data_type = arg_exprs[0].dataType if arg_exprs else AbaroLongType()
    if isinstance(data_type, AbaroDecimalType):
        return AbaroDecimalType(38, data_type.scale)
    if isinstance(data_type, (AbaroFloatType, AbaroDoubleType)):
        return AbaroDoubleType()
    return AbaroLongType()


def _avg_return(arg_exprs):
    data_type = arg_exprs[0].dataType if arg_exprs else AbaroDoubleType()
    if isinstance(data_type, AbaroDecimalType):
        return AbaroDecimalType(38, min(38, data_type.scale + 4))
    return AbaroDoubleType()


_STRING_FNS_SINGLE = ("upper", "lower", "trim", "ltrim", "rtrim", "initcap")


def _string_single_impl(transform):
    def builder(arg_fns, arg_types):
        def apply(row):
            value = arg_fns[0](row)
            if value is None:
                return None
            return transform(value)
        return apply
    return builder


for fn_name in _STRING_FNS_SINGLE:
    transform = {
        "upper": str.upper, "lower": str.lower, "trim": str.strip,
        "ltrim": str.lstrip, "rtrim": str.rstrip, "initcap": lambda s: s.title(),
    }[fn_name]
    _register_builtin(fn_name, "scalar", 1, 1, ["string"], _string_return, _string_single_impl(transform))

_register_builtin("length", "scalar", 1, 1, ["any"], _int_return,
                  lambda arg_fns, arg_types: lambda row: (
                      None if arg_fns[0](row) is None else
                      (len(arg_fns[0](row)) if isinstance(arg_fns[0](row), (str, list, tuple, dict)) else None)
                  ))
_register_builtin("size", "scalar", 1, 1, ["any"], _int_return,
                  lambda arg_fns, arg_types: lambda row: (
                      None if arg_fns[0](row) is None else
                      (len(arg_fns[0](row)) if isinstance(arg_fns[0](row), (list, tuple, dict)) else None)
                  ))
_register_builtin("substring", "scalar", 2, 3, ["string", "int", "int"], _string_return,
                  lambda arg_fns, arg_types: _make_substring(arg_fns))
_register_builtin("substr", "scalar", 2, 3, ["string", "int", "int"], _string_return,
                  lambda arg_fns, arg_types: _make_substring(arg_fns))
_register_builtin("concat", "scalar", 1, 32, ["string"], _string_return,
                  lambda arg_fns, arg_types: lambda row: (
                      None if any(fn(row) is None for fn in arg_fns) else
                      "".join(fn(row) for fn in arg_fns)
                  ))
_register_builtin("concat_ws", "scalar", 2, 32, ["string", "string"], _string_return,
                  lambda arg_fns, arg_types: lambda row: (
                      None if arg_fns[0](row) is None else
                      arg_fns[0](row).join(str(fn(row)) for fn in arg_fns[1:] if fn(row) is not None)
                  ))
_register_builtin("replace", "scalar", 3, 3, ["string", "string", "string"], _string_return,
                  lambda arg_fns, arg_types: lambda row: (
                      None if any(fn(row) is None for fn in arg_fns[:2]) else
                      arg_fns[0](row).replace(arg_fns[1](row), arg_fns[2](row) if arg_fns[2](row) is not None else "")
                  ))
_register_builtin("split", "scalar", 2, 2, ["string", "string"], lambda types: AbaroArrayType(AbaroStringType()),
                  lambda arg_fns, arg_types: lambda row: (
                      None if arg_fns[0](row) is None or arg_fns[1](row) is None else
                      [part for part in re.split(arg_fns[1](row), arg_fns[0](row))]
                  ))
_register_builtin("regexp_replace", "scalar", 3, 3, ["string", "string", "string"], _string_return,
                  lambda arg_fns, arg_types: lambda row: (
                      None if any(fn(row) is None for fn in arg_fns) else
                      re.sub(arg_fns[1](row), arg_fns[2](row), arg_fns[0](row))
                  ))
_register_builtin("instr", "scalar", 2, 2, ["string", "string"], _long_return,
                  lambda arg_fns, arg_types: lambda row: (
                      None if any(fn(row) is None for fn in arg_fns) else
                      arg_fns[0](row).find(arg_fns[1](row)) + 1
                  ))

_NUMERIC_FNS_SINGLE = ("abs", "sqrt", "exp", "log2", "log10")


def _numeric_single_impl(transform, double_result=True):
    def builder(arg_fns, arg_types):
        def apply(row):
            value = arg_fns[0](row)
            if value is None:
                return None
            try:
                return transform(value)
            except (ValueError, OverflowError):
                return None
        return apply
    return builder


_register_builtin("abs", "scalar", 1, 1, ["numeric"], _first_arg_type,
                  _numeric_single_impl(abs, False))
_register_builtin("sqrt", "scalar", 1, 1, ["numeric"], _double_return,
                  _numeric_single_impl(lambda v: math.sqrt(v) if v >= 0 else None))
_register_builtin("floor", "scalar", 1, 1, ["numeric"], _long_return,
                  _numeric_single_impl(lambda v: math.floor(v), False))
_register_builtin("ceil", "scalar", 1, 1, ["numeric"], _long_return,
                  _numeric_single_impl(lambda v: math.ceil(v), False))
_register_builtin("exp", "scalar", 1, 1, ["numeric"], _double_return, _numeric_single_impl(math.exp))
_register_builtin("log", "scalar", 1, 1, ["numeric"], _double_return,
                  _numeric_single_impl(lambda v: math.log(v) if v > 0 else None))
_register_builtin("ln", "scalar", 1, 1, ["numeric"], _double_return,
                  _numeric_single_impl(lambda v: math.log(v) if v > 0 else None))
_register_builtin("log2", "scalar", 1, 1, ["numeric"], _double_return,
                  _numeric_single_impl(lambda v: math.log2(v) if v > 0 else None))
_register_builtin("log10", "scalar", 1, 1, ["numeric"], _double_return,
                  _numeric_single_impl(lambda v: math.log10(v) if v > 0 else None))


def _safe_pow(base, exponent):
    try:
        return base ** exponent
    except OverflowError:
        return math.inf if base > 1 else 0.0


_register_builtin("pow", "scalar", 2, 2, ["numeric", "numeric"], _double_return,
                  lambda arg_fns, arg_types: lambda row: (
                      None if arg_fns[0](row) is None or arg_fns[1](row) is None else
                      (None if (arg_fns[0](row) < 0 and not float(arg_fns[1](row)).is_integer()) else
                       _safe_pow(float(arg_fns[0](row)), float(arg_fns[1](row))))
                  ))
_register_builtin("power", "scalar", 2, 2, ["numeric", "numeric"], _double_return,
                  lambda arg_fns, arg_types: lambda row: (
                      None if arg_fns[0](row) is None or arg_fns[1](row) is None else
                      (None if (arg_fns[0](row) < 0 and not float(arg_fns[1](row)).is_integer()) else
                       _safe_pow(float(arg_fns[0](row)), float(arg_fns[1](row))))
                  ))


def _round_return_type(arg_exprs):
    if arg_exprs and isinstance(arg_exprs[0].dataType, AbaroDecimalType):
        scale = 2
        for arg in arg_exprs[1:]:
            if isinstance(arg, AbaroLiteral) and isinstance(arg.value, int) and not isinstance(arg.value, bool):
                scale = max(0, min(38, arg.value))
            else:
                scale = 2
        return AbaroDecimalType(38, scale)
    return AbaroDoubleType()


_register_builtin("round", "scalar", 1, 2, ["numeric", "int"], _round_return_type,
                  lambda arg_fns, arg_types: _make_round(arg_fns))
_register_builtin("sign", "scalar", 1, 1, ["numeric"], _double_return,
                  lambda arg_fns, arg_types: lambda row: (
                      None if arg_fns[0](row) is None else
                      (0.0 if arg_fns[0](row) == 0 else (1.0 if arg_fns[0](row) > 0 else -1.0))
                  ))


def _rand_seed(arg_fns):
    if not arg_fns:
        return None
    try:
        return arg_fns[0](None)
    except Exception:
        return None


_register_builtin("rand", "scalar", 0, 1, ["int"], _double_return,
                  lambda arg_fns, arg_types: _make_rand(False, _rand_seed(arg_fns)))
_register_builtin("randn", "scalar", 0, 1, ["int"], _double_return,
                  lambda arg_fns, arg_types: _make_rand(True, _rand_seed(arg_fns)))
_register_builtin("greatest", "scalar", 2, 32, ["any"], _first_arg_type, _make_greatest(True))
_register_builtin("least", "scalar", 2, 32, ["any"], _first_arg_type, _make_greatest(False))
_register_builtin("array", "scalar", 0, 32, ["any"], lambda arg_exprs: AbaroArrayType(
    _merge_all_types([arg.dataType for arg in arg_exprs]) if arg_exprs else AbaroNullType()
), lambda arg_fns, arg_types: lambda row: [fn(row) for fn in arg_fns])
_register_builtin("struct", "scalar", 0, 32, ["any"], lambda arg_exprs: AbaroStructType([
    AbaroField(_expression_name(arg, position), arg.dataType, True)
    for position, arg in enumerate(arg_exprs)
]), lambda arg_fns, arg_types: lambda row: tuple(fn(row) for fn in arg_fns))
_register_builtin("isnull", "scalar", 1, 1, ["any"], _boolean_return,
                  lambda arg_fns, arg_types: lambda row: arg_fns[0](row) is None)
_register_builtin("isnotnull", "scalar", 1, 1, ["any"], _boolean_return,
                  lambda arg_fns, arg_types: lambda row: arg_fns[0](row) is not None)
_register_builtin("ifnull", "scalar", 2, 2, ["any", "any"], _first_arg_type,
                  lambda arg_fns, arg_types: lambda row: (
                      arg_fns[0](row) if arg_fns[0](row) is not None else arg_fns[1](row)
                  ))
_register_builtin("to_date", "scalar", 1, 1, ["any"], _date_return,
                  lambda arg_fns, arg_types: lambda row: _cast_value(arg_fns[0](row), AbaroDateType(), AbaroStringType()))
_register_builtin("to_timestamp", "scalar", 1, 1, ["any"], _timestamp_return,
                  lambda arg_fns, arg_types: lambda row: _cast_value(arg_fns[0](row), AbaroTimestampType(), AbaroStringType()))
for date_part, extractor in (
    ("year", lambda d: d.year), ("month", lambda d: d.month), ("day", lambda d: d.day),
    ("hour", lambda d: d.hour), ("minute", lambda d: d.minute), ("second", lambda d: d.second),
):
    _register_builtin(date_part, "scalar", 1, 1, ["datetime"], _int_return,
                      lambda arg_fns, arg_types, extractor=extractor: lambda row: (
                          None if arg_fns[0](row) is None else extractor(arg_fns[0](row))
                      ))
_register_builtin("datediff", "scalar", 2, 2, ["date", "date"], _int_return,
                  lambda arg_fns, arg_types: lambda row: (
                      None if arg_fns[0](row) is None or arg_fns[1](row) is None else
                      (arg_fns[0](row) - arg_fns[1](row)).days
                  ))
_register_builtin("date_add", "scalar", 2, 2, ["date", "int"], _date_return,
                  lambda arg_fns, arg_types: lambda row: (
                      None if arg_fns[0](row) is None or arg_fns[1](row) is None else
                      arg_fns[0](row) + datetime.timedelta(days=int(arg_fns[1](row)))
                  ))
_register_builtin("date_sub", "scalar", 2, 2, ["date", "int"], _date_return,
                  lambda arg_fns, arg_types: lambda row: (
                      None if arg_fns[0](row) is None or arg_fns[1](row) is None else
                      arg_fns[0](row) - datetime.timedelta(days=int(arg_fns[1](row)))
                  ))
_register_builtin("current_date", "scalar", 0, 0, [], _date_return,
                  lambda arg_fns, arg_types: lambda row: datetime.date.today(), no_distinct=True)
_register_builtin("current_timestamp", "scalar", 0, 0, [], _timestamp_return,
                  lambda arg_fns, arg_types: lambda row: datetime.datetime.now(), no_distinct=True)

_register_builtin("count", "aggregate", 0, 1, ["any"], _long_return, None)
_register_builtin("sum", "aggregate", 1, 1, ["numeric"], _sum_return, None)
_register_builtin("avg", "aggregate", 1, 1, ["numeric"], _avg_return, None)
_register_builtin("mean", "aggregate", 1, 1, ["numeric"], _avg_return, None)
_register_builtin("min", "aggregate", 1, 1, ["any"], _first_arg_type, None)
_register_builtin("max", "aggregate", 1, 1, ["any"], _first_arg_type, None)
_register_builtin("first", "aggregate", 1, 2, ["any", "boolean"], _first_arg_type, None)
_register_builtin("last", "aggregate", 1, 2, ["any", "boolean"], _first_arg_type, None)
_register_builtin("collect_list", "aggregate", 1, 1, ["any"], _array_of_first, None)
_register_builtin("collect_set", "aggregate", 1, 1, ["any"], lambda arg_exprs: AbaroArrayType(
    arg_exprs[0].dataType if arg_exprs else AbaroNullType()
), None)
_register_builtin("variance", "aggregate", 1, 1, ["numeric"], _double_return, None)
_register_builtin("var_samp", "aggregate", 1, 1, ["numeric"], _double_return, None)
_register_builtin("var_pop", "aggregate", 1, 1, ["numeric"], _double_return, None)
_register_builtin("stddev", "aggregate", 1, 1, ["numeric"], _double_return, None)
_register_builtin("stddev_samp", "aggregate", 1, 1, ["numeric"], _double_return, None)
_register_builtin("stddev_pop", "aggregate", 1, 1, ["numeric"], _double_return, None)


def _expression_name(expr, position: int) -> str:
    if isinstance(expr, AbaroAlias):
        return expr.name
    if isinstance(expr, AbaroBoundAttribute):
        return expr.name
    return "col{}".format(position)


def _merge_all_types(types: list) -> AbaroType:
    current = types[0] if types else AbaroNullType()
    for other in types[1:]:
        current = _merge_type(current, other)
    return current


def _make_substring(arg_fns):
    def substring(row):
        value = arg_fns[0](row)
        if value is None:
            return None
        start = arg_fns[1](row)
        if start is None:
            return None
        length = arg_fns[2](row) if len(arg_fns) > 2 else None
        if start > 0:
            begin = start - 1
        elif start < 0:
            begin = max(0, len(value) + start)
        else:
            begin = 0
        if length is None:
            return value[begin:]
        if length < 0:
            return ""
        return value[begin:begin + length]
    return substring


def _make_round(arg_fns):
    def round_value(row):
        value = arg_fns[0](row)
        if value is None:
            return None
        scale = arg_fns[1](row) if len(arg_fns) > 1 else 0
        if scale is None:
            scale = 0
        if isinstance(value, decimal.Decimal):
            quantum = decimal.Decimal(1).scaleb(-int(scale))
            return value.quantize(quantum, rounding=decimal.ROUND_HALF_UP)
        return float(
            decimal.Decimal(float(value)).quantize(
                decimal.Decimal(1).scaleb(-int(scale)), rounding=decimal.ROUND_HALF_UP)
        ) + 0.0
    return round_value


def _make_rand(normal: bool, seed=None):
    generator = random.Random(seed)
    if normal:
        return lambda row: generator.gauss(0.0, 1.0)
    return lambda row: generator.random()


def _compile_bound_function(expr: AbaroBoundFunction):
    spec = _lookup_builtin(expr.name.lower())
    if spec is None:
        raise AbaroAnalysisError("function {} is no longer registered".format(expr.name))
    if spec["category"] != "scalar":
        raise AbaroAnalysisError(
            "aggregate function {} can only be used in GROUP BY aggregations or global aggregations".format(expr.name)
        )
    if spec["impl"] is None:
        raise AbaroAnalysisError("function {} has no scalar implementation".format(expr.name))
    arg_fns = [compile_expression(arg) for arg in expr.args]
    return spec["impl"](arg_fns, [arg.dataType for arg in expr.args])


class _CaseWhenBuilder:
    def __init__(self, condition, value):
        self._branches = [(condition, value)]

    def when(self, condition, value):
        condition_expr = condition.expr if isinstance(condition, AbaroColumn) else AbaroLiteral(condition)
        value_expr = value.expr if isinstance(value, AbaroColumn) else AbaroLiteral(value)
        self._branches.append((condition_expr, value_expr))
        return self

    def otherwise(self, value):
        value_expr = value.expr if isinstance(value, AbaroColumn) else AbaroLiteral(value)
        return AbaroColumn(AbaroCaseWhen(self._branches, value_expr))


class AbaroColumn:
    def __init__(self, expr: AbaroExpression):
        if isinstance(expr, str):
            expr = AbaroUnresolvedAttribute(expr)
        self.expr = expr

    def _binary(self, other, op) -> "AbaroColumn":
        other_expr = other.expr if isinstance(other, AbaroColumn) else AbaroLiteral(other)
        return AbaroColumn(AbaroBinaryArithmetic(op, self.expr, other_expr))

    def __add__(self, other):
        return self._binary(other, "+")

    def __sub__(self, other):
        return self._binary(other, "-")

    def __mul__(self, other):
        return self._binary(other, "*")

    def __truediv__(self, other):
        return self._binary(other, "/")

    def __mod__(self, other):
        return self._binary(other, "%")

    def __pow__(self, other):
        return self._binary(other, "pow")

    def __radd__(self, other):
        return AbaroColumn(AbaroBinaryArithmetic("+", AbaroLiteral(other), self.expr))

    def __rsub__(self, other):
        return AbaroColumn(AbaroBinaryArithmetic("-", AbaroLiteral(other), self.expr))

    def __rmul__(self, other):
        return AbaroColumn(AbaroBinaryArithmetic("*", AbaroLiteral(other), self.expr))

    def __neg__(self):
        return AbaroColumn(AbaroUnaryMinus(self.expr))

    def _compare(self, other, op) -> "AbaroColumn":
        other_expr = other.expr if isinstance(other, AbaroColumn) else AbaroLiteral(other)
        return AbaroColumn(AbaroComparison(op, self.expr, other_expr))

    def __lt__(self, other):
        return self._compare(other, "<")

    def __le__(self, other):
        return self._compare(other, "<=")

    def __gt__(self, other):
        return self._compare(other, ">")

    def __ge__(self, other):
        return self._compare(other, ">=")

    def __eq__(self, other):
        if isinstance(other, (type(None), AbaroNullType)):
            return AbaroColumn(AbaroIsNull(self.expr))
        return self._compare(other, "=")

    def __ne__(self, other):
        if isinstance(other, (type(None), AbaroNullType)):
            return AbaroColumn(AbaroIsNotNull(self.expr))
        return self._compare(other, "<>")

    def eqNullSafe(self, other) -> "AbaroColumn":
        return self._compare(other, "<=>")

    def __and__(self, other):
        other_expr = other.expr if isinstance(other, AbaroColumn) else AbaroLiteral(other)
        return AbaroColumn(AbaroAnd(self.expr, other_expr))

    def __or__(self, other):
        other_expr = other.expr if isinstance(other, AbaroColumn) else AbaroLiteral(other)
        return AbaroColumn(AbaroOr(self.expr, other_expr))

    def __invert__(self):
        return AbaroColumn(AbaroNot(self.expr))

    def __rand__(self, other):
        return self & other

    def __ror__(self, other):
        other_expr = other.expr if isinstance(other, AbaroColumn) else AbaroLiteral(other)
        return AbaroColumn(AbaroOr(other_expr, self.expr))

    def alias(self, name: str) -> "AbaroColumn":
        return AbaroColumn(AbaroAlias(self.expr, name))

    def name(self, name: str) -> "AbaroColumn":
        return self.alias(name)

    def cast(self, data_type) -> "AbaroColumn":
        if isinstance(data_type, str):
            parts = data_type.strip().lower().split("(")
            name = parts[0].strip()
            precision = scale = None
            if len(parts) > 1:
                params = parts[1].strip(") ").split(",")
                precision = int(params[0].strip()) if params and params[0].strip().isdigit() else None
                scale = int(params[1].strip()) if len(params) > 1 and params[1].strip().isdigit() else None
            return AbaroColumn(AbaroCast(self.expr, name, precision, scale))
        if isinstance(data_type, AbaroType):
            return AbaroColumn(AbaroCast(self.expr, data_type.name,
                                         getattr(data_type, "precision", None),
                                         getattr(data_type, "scale", None)))
        raise AbaroTypeError("cast target must be a type name string or AbaroType")

    def astype(self, data_type) -> "AbaroColumn":
        return self.cast(data_type)

    def asc(self) -> "AbaroColumn":
        return AbaroColumn(AbaroSortOrder(self.expr, True))

    def desc(self) -> "AbaroColumn":
        return AbaroColumn(AbaroSortOrder(self.expr, False))

    def asc_nulls_first(self) -> "AbaroColumn":
        return AbaroColumn(AbaroSortOrder(self.expr, True, True))

    def asc_nulls_last(self) -> "AbaroColumn":
        return AbaroColumn(AbaroSortOrder(self.expr, True, False))

    def desc_nulls_first(self) -> "AbaroColumn":
        return AbaroColumn(AbaroSortOrder(self.expr, False, True))

    def desc_nulls_last(self) -> "AbaroColumn":
        return AbaroColumn(AbaroSortOrder(self.expr, False, False))

    def between(self, low, high) -> "AbaroColumn":
        low_expr = low.expr if isinstance(low, AbaroColumn) else AbaroLiteral(low)
        high_expr = high.expr if isinstance(high, AbaroColumn) else AbaroLiteral(high)
        return AbaroColumn(AbaroBetween(self.expr, low_expr, high_expr))

    def isin(self, *values) -> "AbaroColumn":
        value_exprs = [v.expr if isinstance(v, AbaroColumn) else AbaroLiteral(v) for v in values]
        return AbaroColumn(AbaroIn(self.expr, value_exprs))

    def isNull(self) -> "AbaroColumn":
        return AbaroColumn(AbaroIsNull(self.expr))

    def isNotNull(self) -> "AbaroColumn":
        return AbaroColumn(AbaroIsNotNull(self.expr))

    def like(self, pattern: str) -> "AbaroColumn":
        return AbaroColumn(AbaroLike(self.expr, pattern))

    def rlike(self, pattern: str) -> "AbaroColumn":
        return AbaroColumn(AbaroFunctionCall("rlike", [self.expr, AbaroLiteral(pattern)]))

    def startswith(self, prefix: str) -> "AbaroColumn":
        return self.like(_escape_like_prefix(prefix) + "%")

    def endswith(self, suffix: str) -> "AbaroColumn":
        return self.like("%" + _escape_like_prefix(suffix))

    def contains(self, fragment: str) -> "AbaroColumn":
        return self.like("%" + _escape_like_prefix(fragment) + "%")

    def substr(self, start, length) -> "AbaroColumn":
        start_expr = start.expr if isinstance(start, AbaroColumn) else AbaroLiteral(start)
        length_expr = length.expr if isinstance(length, AbaroColumn) else AbaroLiteral(length)
        return AbaroColumn(AbaroFunctionCall("substring", [self.expr, start_expr, length_expr]))

    def getField(self, field_name: str) -> "AbaroColumn":
        if isinstance(self.expr, AbaroUnresolvedAttribute):
            return AbaroColumn(AbaroUnresolvedAttribute(
                self.expr.name, self.expr.qualifier,
                list(self.expr.path or []) + [field_name],
            ))
        return AbaroColumn(AbaroFunctionCall("get_field", [self.expr, AbaroLiteral(field_name)]))

    def __getitem__(self, key):
        if isinstance(key, str):
            return self.getField(key)
        raise AbaroUnsupportedError("AbaroColumn subscript supports struct field names only")

    def when(self, condition, value) -> _CaseWhenBuilder:
        raise AbaroAnalysisError("when() is available on the result of F.when(condition, value) only")

    def otherwise(self, value):
        raise AbaroAnalysisError("otherwise() is available on the result of F.when(condition, value) only")

    def _display_name(self) -> str:
        return self.expr._sqlString()

    def __repr__(self) -> str:
        return "AbaroColumn({})".format(self.expr._sqlString())

    def __str__(self) -> str:
        return self.expr._sqlString()


def _rlike_column(column: AbaroColumn, pattern: str):
    return AbaroColumn(AbaroFunctionCall("rlike", [column.expr, AbaroLiteral(pattern)]))


def _escape_like_prefix(text: str) -> str:
    return text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


_register_builtin("rlike", "scalar", 2, 2, ["string", "string"], _boolean_return,
                  lambda arg_fns, arg_types: lambda row: (
                      None if arg_fns[0](row) is None or arg_fns[1](row) is None else
                      (re.search(arg_fns[1](row), arg_fns[0](row)) is not None)
                  ))
def _eval_get_field(val, key):
    if val is None or key is None:
        return None
    if isinstance(key, int) and isinstance(val, (tuple, list)):
        return val[key] if 0 <= key < len(val) else None
    if isinstance(val, dict):
        return val.get(key)
    if isinstance(val, AbaroRow):
        return val.asDict(recursive=False).get(key)
    return None


_register_builtin("get_field", "scalar", 2, 2, ["any", "any"], lambda types: AbaroNullType(),
                  lambda arg_fns, arg_types: lambda row: _eval_get_field(arg_fns[0](row), arg_fns[1](row)))


class AbaroFunctions:
    @staticmethod
    def lit(value) -> AbaroColumn:
        return AbaroColumn(AbaroLiteral(value))

    @staticmethod
    def col(name: str) -> AbaroColumn:
        return AbaroColumn(AbaroUnresolvedAttribute(name))

    @staticmethod
    def column(name: str) -> AbaroColumn:
        return AbaroColumn(AbaroUnresolvedAttribute(name))

    @staticmethod
    def when(condition, value) -> _CaseWhenBuilder:
        condition_expr = condition.expr if isinstance(condition, AbaroColumn) else AbaroLiteral(condition)
        value_expr = value.expr if isinstance(value, AbaroColumn) else AbaroLiteral(value)
        return _CaseWhenBuilder(condition_expr, value_expr)

    @staticmethod
    def coalesce(*columns) -> AbaroColumn:
        return AbaroColumn(AbaroCoalesce([c.expr if isinstance(c, AbaroColumn) else AbaroLiteral(c) for c in columns]))

    @staticmethod
    def greatest(*columns) -> AbaroColumn:
        return AbaroColumn(AbaroFunctionCall("greatest", [c.expr if isinstance(c, AbaroColumn) else AbaroLiteral(c) for c in columns]))

    @staticmethod
    def least(*columns) -> AbaroColumn:
        return AbaroColumn(AbaroFunctionCall("least", [c.expr if isinstance(c, AbaroColumn) else AbaroLiteral(c) for c in columns]))


def _wrap_scalar(name):
    def method(*args):
        return AbaroColumn(AbaroFunctionCall(name, [_function_arg(arg) for arg in args]))
    return staticmethod(method)


def _function_arg(arg) -> AbaroExpression:
    if isinstance(arg, AbaroColumn):
        return arg.expr
    if isinstance(arg, AbaroExpression):
        return arg
    if isinstance(arg, str):
        return AbaroUnresolvedAttribute(arg)
    return AbaroLiteral(arg)


for _scalar_name in (
    "upper", "lower", "length", "trim", "ltrim", "rtrim", "initcap", "substring", "substr",
    "concat", "concat_ws", "replace", "split", "regexp_replace", "instr", "abs", "round",
    "floor", "ceil", "sqrt", "pow", "power", "exp", "log", "ln", "log2", "log10", "sign",
    "rand", "randn", "array", "struct", "isnull", "isnotnull", "ifnull", "to_date", "to_timestamp",
    "year", "month", "day", "hour", "minute", "second", "datediff", "date_add", "date_sub",
    "current_date", "current_timestamp", "size", "rlike",
):
    setattr(AbaroFunctions, _scalar_name, _wrap_scalar(_scalar_name))


def _wrap_aggregate(name, distinct_capable=True):
    def method(*args):
        arg_exprs = [_function_arg(arg) for arg in args]
        return AbaroColumn(AbaroFunctionCall(name, arg_exprs))
    return staticmethod(method)


for _agg_name in (
    "count", "sum", "avg", "mean", "min", "max", "first", "last", "collect_list", "collect_set",
    "variance", "var_samp", "var_pop", "stddev", "stddev_samp", "stddev_pop",
):
    setattr(AbaroFunctions, _agg_name, _wrap_aggregate(_agg_name))


def _count_distinct(*columns) -> AbaroColumn:
    arg_exprs = [_function_arg(c) for c in columns]
    return AbaroColumn(AbaroFunctionCall("count", arg_exprs, distinct=True))


AbaroFunctions.countDistinct = staticmethod(_count_distinct)


class _ExplodeMarker:
    @property
    def dataType(self):
        return self.child.dataType


class _ExplodeExpression(_ExplodeMarker, AbaroExpression):
    def __init__(self, child):
        self.child = child

    def children(self) -> list:
        return [self.child]

    def _key(self):
        return ("Explode", self.child._key())

    def _sqlString(self) -> str:
        return "explode({})".format(self.child._sqlString())


def _explode(column) -> AbaroColumn:
    return AbaroColumn(_ExplodeExpression(_function_arg(column)))


def _explode_outer(column) -> AbaroColumn:
    return AbaroColumn(_ExplodeOuterExpression(_function_arg(column)))


class _ExplodeOuterExpression(_ExplodeExpression):
    def _key(self):
        return ("ExplodeOuter", self.child._key())

    def _sqlString(self) -> str:
        return "explode_outer({})".format(self.child._sqlString())


AbaroFunctions.explode = staticmethod(_explode)
AbaroFunctions.explode_outer = staticmethod(_explode_outer)

functions = AbaroFunctions()
F = AbaroFunctions()
class AbaroLogicalPlan:
    def children(self) -> list:
        return []

    def _node_name(self) -> str:
        return type(self).__name__

    def _describe_lines(self) -> list:
        return ["{}".format(self._node_name())]

    def treeString(self) -> str:
        lines = []
        self._collect_lines(lines, 0)
        return "\n".join(lines)

    def _collect_lines(self, lines: list, depth: int) -> None:
        lines.append("{}{}".format("  " * depth, self._describe_lines()[0] if self._describe_lines() else self._node_name()))
        for extra in self._describe_lines()[1:]:
            lines.append("{}{}".format("  " * depth, extra))
        for child in self.children():
            child._collect_lines(lines, depth + 1)

    def _signature(self) -> str:
        return "{}#{}".format(self._node_name(), id(self))


class AbaroLocalRelation(AbaroLogicalPlan):
    def __init__(self, schema: AbaroSchema, rows: list):
        self.schema = schema
        self.rows = [tuple(row) for row in rows]

    def children(self) -> list:
        return []

    def _describe_lines(self) -> list:
        return ["LocalRelation rows={} [{}]".format(len(self.rows), self._schema_text())]

    def _schema_text(self) -> str:
        return ", ".join("{} {}".format(f.name, f.type._simpleString()) for f in self.schema.fields)

    def _signature(self) -> str:
        return "LocalRelation:{}".format(len(self.rows))


class AbaroRangeRelation(AbaroLogicalPlan):
    def __init__(self, start: int, stop: int, step: int = 1):
        self.start = start
        self.stop = stop
        self.step = step
        self.schema = AbaroSchema([AbaroField("id", AbaroLongType(), False)])

    def _describe_lines(self) -> list:
        return ["Range({}, {}, {})".format(self.start, self.stop, self.step)]

    def _signature(self) -> str:
        return "Range:{}:{}:{}".format(self.start, self.stop, self.step)


class AbaroFileScan(AbaroLogicalPlan):
    def __init__(self, schema: AbaroSchema, partitions: list, source_format: str, options: dict, paths: list):
        self.schema = schema
        self.partitions = partitions
        self.format = source_format
        self.options = dict(options)
        self.paths = paths
        self.pushedFilter = None
        self.pushedColumns = None

    def children(self) -> list:
        return []

    def _describe_lines(self) -> list:
        extras = []
        if self.pushedFilter is not None:
            extras.append("PushedFilter: {}".format(self.pushedFilter._sqlString()))
        if self.pushedColumns:
            extras.append("PushedColumns: {}".format(self.pushedColumns))
        head = "FileScan {} rows~{} [{}]".format(
            self.format, self._estimated_rows(), self._schema_text()
        )
        return [head] + ["  {}".format(extra) for extra in extras]

    def _schema_text(self) -> str:
        return ", ".join("{} {}".format(f.name, f.type._simpleString()) for f in self.schema.fields)

    def _estimated_rows(self) -> int:
        return max(1, self._estimated_size_bytes() // 64)

    def _estimated_size_bytes(self) -> int:
        total = 0
        for partition in self.partitions:
            for path, start, end, is_gz in partition:
                if is_gz:
                    total += 4096
                else:
                    total += max(1, end - start)
        return total

    def _signature(self) -> str:
        return "FileScan:{}:{}:{}".format(self.format, self.paths, self.schema.json())


class AbaroRDDScan(AbaroLogicalPlan):
    def __init__(self, schema: AbaroSchema, rdd):
        self.schema = schema
        self.rdd = rdd

    def _describe_lines(self) -> list:
        return ["RDDScan[{}] {}".format(self.rdd.id if self.rdd else "-", self._schema_text())]

    def _schema_text(self) -> str:
        return ", ".join("{} {}".format(f.name, f.type._simpleString()) for f in self.schema.fields)

    def _signature(self) -> str:
        return "RDDScan:{}".format(self.rdd.id if self.rdd else "none")


class AbaroSubqueryAlias(AbaroLogicalPlan):
    def __init__(self, child, alias: str):
        self.child = child
        self.alias = alias

    def children(self) -> list:
        return [self.child]

    @property
    def schema(self) -> AbaroSchema:
        return self.child.schema

    def _describe_lines(self) -> list:
        return ["SubqueryAlias {}".format(self.alias)]

    def _signature(self) -> str:
        return "SubqueryAlias:{}:{}".format(self.alias, self.child._signature())


class AbaroProject(AbaroLogicalPlan):
    def __init__(self, items, child):
        self.items = list(items)
        self.child = child

    def children(self) -> list:
        return [self.child]

    @property
    def schema(self) -> AbaroSchema:
        fields = []
        for position, (name, expr) in enumerate(self.items):
            fields.append(AbaroField(name, expr.dataType, True))
        return AbaroSchema(fields)

    def _describe_lines(self) -> list:
        body = ", ".join("{} AS {}".format(expr._sqlString(), name) for name, expr in self.items)
        return ["Project [{}]".format(body)]

    def _signature(self) -> str:
        return "Project:{}:{}".format(
            tuple((name, expr._key()) for name, expr in self.items), self.child._signature()
        )


class AbaroFilter(AbaroLogicalPlan):
    def __init__(self, condition, child):
        self.condition = condition
        self.child = child

    def children(self) -> list:
        return [self.child]

    @property
    def schema(self) -> AbaroSchema:
        return self.child.schema

    def _describe_lines(self) -> list:
        return ["Filter {}".format(self.condition._sqlString())]

    def _signature(self) -> str:
        return "Filter:{}:{}".format(self.condition._key(), self.child._signature())


class AbaroAggregate(AbaroLogicalPlan):
    def __init__(self, group_exprs, items, child):
        self.groupExprs = list(group_exprs)
        self.items = list(items)
        self.child = child

    def children(self) -> list:
        return [self.child]

    @property
    def schema(self) -> AbaroSchema:
        fields = []
        for name, expr in self.items:
            fields.append(AbaroField(name, expr.dataType, True))
        return AbaroSchema(fields)

    def _describe_lines(self) -> list:
        groups = ", ".join(expr._sqlString() for expr in self.groupExprs) or "<global>"
        items = ", ".join("{} AS {}".format(expr._sqlString(), name) for name, expr in self.items)
        return ["Aggregate keys=[{}] items=[{}]".format(groups, items)]

    def _signature(self) -> str:
        return "Aggregate:{}:{}:{}".format(
            tuple(e._key() for e in self.groupExprs),
            tuple((n, e._key()) for n, e in self.items),
            self.child._signature(),
        )


class AbaroSort(AbaroLogicalPlan):
    def __init__(self, orders, child, global_sort: bool = True):
        self.orders = list(orders)
        self.child = child
        self.globalSort = global_sort

    def children(self) -> list:
        return [self.child]

    @property
    def schema(self) -> AbaroSchema:
        return self.child.schema

    def _describe_lines(self) -> list:
        body = ", ".join(order._sqlString() for order in self.orders)
        return ["Sort [{}] {}".format(body, "global" if self.globalSort else "within-partitions")]

    def _signature(self) -> str:
        return "Sort:{}:{}".format(tuple(o._key() for o in self.orders), self.child._signature())


class AbaroLimit(AbaroLogicalPlan):
    def __init__(self, count: int, child):
        self.count = count
        self.child = child

    def children(self) -> list:
        return [self.child]

    @property
    def schema(self) -> AbaroSchema:
        return self.child.schema

    def _describe_lines(self) -> list:
        return ["Limit {}".format(self.count)]

    def _signature(self) -> str:
        return "Limit:{}:{}".format(self.count, self.child._signature())


class AbaroOffset(AbaroLogicalPlan):
    def __init__(self, count: int, child):
        self.count = count
        self.child = child

    def children(self) -> list:
        return [self.child]

    @property
    def schema(self) -> AbaroSchema:
        return self.child.schema

    def _describe_lines(self) -> str:
        return ["Offset {}".format(self.count)]

    def _signature(self) -> str:
        return "Offset:{}:{}".format(self.count, self.child._signature())


class AbaroDistinct(AbaroLogicalPlan):
    def __init__(self, child):
        self.child = child

    def children(self) -> list:
        return [self.child]

    @property
    def schema(self) -> AbaroSchema:
        return self.child.schema

    def _describe_lines(self) -> list:
        return ["Distinct"]

    def _signature(self) -> str:
        return "Distinct:{}".format(self.child._signature())


class AbaroJoin(AbaroLogicalPlan):
    KINDS = ("inner", "left", "right", "full", "cross", "left_semi", "left_anti")

    def __init__(self, left, right, kind: str, condition=None):
        if kind not in self.KINDS:
            raise AbaroPlanError(
                "unsupported join type {}; supported: {}".format(kind, ", ".join(self.KINDS))
            )
        self.left = left
        self.right = right
        self.kind = kind
        self.condition = condition

    def children(self) -> list:
        return [self.left, self.right]

    @property
    def schema(self) -> AbaroSchema:
        if self.kind in ("left_semi", "left_anti"):
            return self.left.schema
        fields = list(self.left.schema.fields) + list(self.right.schema.fields)
        return AbaroSchema(fields)

    def _describe_lines(self) -> list:
        condition = self.condition._sqlString() if self.condition is not None else "true"
        return ["Join {} ON {}".format(self.kind.upper(), condition)]

    def _signature(self) -> str:
        return "Join:{}:{}:{}:{}".format(
            self.kind,
            self.condition._key() if self.condition is not None else None,
            self.left._signature(), self.right._signature(),
        )


class AbaroUnion(AbaroLogicalPlan):
    def __init__(self, children_plans):
        self.plans = list(children_plans)

    def children(self) -> list:
        return self.plans

    @property
    def schema(self) -> AbaroSchema:
        return self.plans[0].schema

    def _describe_lines(self) -> list:
        return ["Union {} inputs".format(len(self.plans))]

    def _signature(self) -> str:
        return "Union:{}".format(tuple(p._signature() for p in self.plans))


class AbaroIntersect(AbaroLogicalPlan):
    def __init__(self, left, right, is_all: bool):
        self.left = left
        self.right = right
        self.isAll = is_all

    def children(self) -> list:
        return [self.left, self.right]

    @property
    def schema(self) -> AbaroSchema:
        return self.left.schema

    def _describe_lines(self) -> list:
        return ["Intersect{}".format(" ALL" if self.isAll else "")]

    def _signature(self) -> str:
        return "Intersect:{}:{}".format(self.left._signature(), self.right._signature())


class AbaroExcept(AbaroLogicalPlan):
    def __init__(self, left, right, is_all: bool):
        self.left = left
        self.right = right
        self.isAll = is_all

    def children(self) -> list:
        return [self.left, self.right]

    @property
    def schema(self) -> AbaroSchema:
        return self.left.schema

    def _describe_lines(self) -> str:
        return ["Except{}".format(" ALL" if self.isAll else "")]

    def _signature(self) -> str:
        return "Except:{}:{}".format(self.left._signature(), self.right._signature())


class AbaroRepartition(AbaroLogicalPlan):
    def __init__(self, num_partitions: int, child, shuffle: bool = True):
        self.numPartitions = num_partitions
        self.child = child
        self.shuffle = shuffle

    def children(self) -> list:
        return [self.child]

    @property
    def schema(self) -> AbaroSchema:
        return self.child.schema

    def _describe_lines(self) -> str:
        name = "Repartition" if self.shuffle else "Coalesce"
        return ["{} {}".format(name, self.numPartitions)]

    def _signature(self) -> str:
        return "Repartition:{}:{}:{}".format(self.numPartitions, self.shuffle, self.child._signature())


class AbaroSample(AbaroLogicalPlan):
    def __init__(self, fraction: float, with_replacement: bool, seed, child):
        self.fraction = fraction
        self.withReplacement = with_replacement
        self.seed = seed
        self.child = child

    def children(self) -> list:
        return [self.child]

    @property
    def schema(self) -> AbaroSchema:
        return self.child.schema

    def _describe_lines(self) -> list:
        return ["Sample fraction={} withReplacement={} seed={}".format(
            self.fraction, self.withReplacement, self.seed
        )]

    def _signature(self) -> str:
        return "Sample:{}:{}:{}:{}".format(
            self.fraction, self.withReplacement, self.seed, self.child._signature()
        )


class AbaroExplode(AbaroLogicalPlan):
    def __init__(self, child, column, outer: bool, output_name: str = "col"):
        self.child = child
        self.column = column
        self.outer = outer
        self.outputName = output_name

    def children(self) -> list:
        return [self.child]

    @property
    def schema(self) -> AbaroSchema:
        element_type = self.column.dataType
        if isinstance(element_type, AbaroArrayType):
            element_type = element_type.elementType
        elif isinstance(element_type, AbaroMapType):
            element_type = AbaroStructType([
                AbaroField("key", element_type.keyType, True), AbaroField("value", element_type.valueType, True)
            ])
        fields = list(self.child.schema.fields) + [AbaroField(self.outputName, element_type, True)]
        return AbaroSchema(fields)

    def _describe_lines(self) -> str:
        return ["Explode{} {}".format("_OUTER" if self.outer else "", self.column._sqlString())]

    def _signature(self) -> str:
        return "Explode:{}:{}:{}".format(self.outer, self.column._key(), self.child._signature())


class AbaroCachedPlan(AbaroLogicalPlan):
    def __init__(self, child, cache_id: int, level):
        self.child = child
        self.cacheId = cache_id
        self.level = level

    def children(self) -> list:
        return [self.child]

    @property
    def schema(self) -> AbaroSchema:
        return self.child.schema

    def _describe_lines(self) -> list:
        return ["Cached#{} {}".format(self.cacheId, self.level.name)]

    def _signature(self) -> str:
        return "Cached:{}:{}".format(self.cacheId, self.child._signature())
class AbaroPlanAnalyzer:
    def __init__(self, session=None, case_sensitive: bool | None = None):
        self.session = session
        if case_sensitive is None:
            case_sensitive = session.conf.getBool("abaro.sql.caseSensitive") if session else False
        self.caseSensitive = case_sensitive

    def analyze(self, plan: AbaroLogicalPlan) -> AbaroLogicalPlan:
        return self._analyze_node(plan)

    def _analyze_node(self, plan: AbaroLogicalPlan) -> AbaroLogicalPlan:
        if isinstance(plan, AbaroLocalRelation):
            return plan
        if isinstance(plan, AbaroRangeRelation):
            return plan
        if isinstance(plan, AbaroFileScan):
            return plan
        if isinstance(plan, AbaroRDDScan):
            return plan
        if isinstance(plan, AbaroSubqueryAlias):
            plan.child = self._analyze_node(plan.child)
            return plan
        if isinstance(plan, AbaroProject):
            plan.child = self._analyze_node(plan.child)
            return self._analyze_project(plan)
        if isinstance(plan, AbaroFilter):
            plan.child = self._analyze_node(plan.child)
            return self._analyze_filter(plan)
        if isinstance(plan, AbaroAggregate):
            plan.child = self._analyze_node(plan.child)
            return self._analyze_aggregate(plan)
        if isinstance(plan, AbaroSort):
            plan.child = self._analyze_node(plan.child)
            return self._analyze_sort(plan)
        if isinstance(plan, (AbaroLimit, AbaroOffset)):
            plan.child = self._analyze_node(plan.child)
            return plan
        if isinstance(plan, AbaroDistinct):
            plan.child = self._analyze_node(plan.child)
            return plan
        if isinstance(plan, AbaroJoin):
            plan.left = self._analyze_node(plan.left)
            plan.right = self._analyze_node(plan.right)
            return self._analyze_join(plan)
        if isinstance(plan, AbaroUnion):
            plan.plans = [self._analyze_node(child) for child in plan.plans]
            return self._analyze_union(plan)
        if isinstance(plan, (AbaroIntersect, AbaroExcept)):
            plan.left = self._analyze_node(plan.left)
            plan.right = self._analyze_node(plan.right)
            if plan.left.schema != plan.right.schema:
                if len(plan.left.schema.fields) != len(plan.right.schema.fields):
                    raise AbaroAnalysisError(
                        "{} requires inputs with the same number of columns, got {} and {}".format(
                            plan._node_name(), len(plan.left.schema.fields), len(plan.right.schema.fields)
                        )
                    )
                merged = _merged_schema([plan.left.schema, plan.right.schema])
                plan.left = self._cast_child_to(plan.left, merged)
                plan.right = self._cast_child_to(plan.right, merged)
            return plan
        if isinstance(plan, AbaroRepartition):
            plan.child = self._analyze_node(plan.child)
            return plan
        if isinstance(plan, AbaroSample):
            plan.child = self._analyze_node(plan.child)
            return plan
        if isinstance(plan, AbaroExplode):
            plan.child = self._analyze_node(plan.child)
            return self._analyze_explode(plan)
        if isinstance(plan, AbaroCachedPlan):
            plan.child = self._analyze_node(plan.child)
            return plan
        raise AbaroPlanError("cannot analyze plan node {}".format(_type_name(plan)))

    def _analyzer_for(self, child: AbaroLogicalPlan, qualifiers: list | None = None) -> AbaroExpressionAnalyzer:
        udf_registry = {}
        if self.session is not None and self.session._udf is not None:
            udf_registry = self.session._udf._functions
        if isinstance(child, (AbaroFilter, AbaroSort, AbaroLimit, AbaroOffset, AbaroDistinct, AbaroRepartition, AbaroCachedPlan)):
            inner = child.child
            while isinstance(inner, (AbaroFilter, AbaroSort, AbaroLimit, AbaroOffset, AbaroDistinct, AbaroRepartition, AbaroCachedPlan)):
                inner = inner.child
            if isinstance(inner, AbaroJoin):
                return self._analyzer_for(inner)
            if isinstance(inner, AbaroSubqueryAlias):
                return AbaroExpressionAnalyzer(
                    inner.schema, qualifier=inner.alias, case_sensitive=self.caseSensitive,
                    udf_registry=udf_registry,
                )
        if isinstance(child, AbaroJoin):
            left = child.left
            right = child.right
            left_qualifiers = _plan_field_qualifiers(left)
            if child.kind in ("left_semi", "left_anti"):
                if any(q is not None for q in left_qualifiers):
                    return AbaroJoinExpressionAnalyzer(
                        left.schema, left_qualifiers, len(left.schema.fields),
                        self.caseSensitive, udf_registry,
                    )
                return AbaroExpressionAnalyzer(
                    left.schema, qualifier=_plan_qualifier(left), case_sensitive=self.caseSensitive,
                    udf_registry=udf_registry,
                )
            fields = list(left.schema.fields) + list(right.schema.fields)
            field_qualifiers = left_qualifiers + _plan_field_qualifiers(right)
            return AbaroJoinExpressionAnalyzer(
                AbaroSchema(fields), field_qualifiers, len(left.schema.fields),
                self.caseSensitive, udf_registry,
            )
        return AbaroExpressionAnalyzer(
            child.schema, qualifier=_plan_qualifier(child), case_sensitive=self.caseSensitive,
            udf_registry=udf_registry, qualifiers=qualifiers,
        )

    def _expand_stars(self, items, child: AbaroLogicalPlan) -> list:
        expanded = []
        for name, expr in items:
            if isinstance(expr, AbaroStar):
                qualifier = expr.qualifier
                if isinstance(child, AbaroJoin) and child.kind not in ("left_semi", "left_anti"):
                    matched_any = False
                    for side in (child.left, child.right):
                        side_qualifier = _plan_qualifier(side)
                        if qualifier is None or (
                                side_qualifier is not None and self._name_matches(side_qualifier, qualifier)):
                            for field in side.schema.fields:
                                if side_qualifier is not None:
                                    expanded.append((field.name, AbaroUnresolvedAttribute(
                                        field.name, qualifier=side_qualifier)))
                                else:
                                    expanded.append((field.name, AbaroUnresolvedAttribute(field.name)))
                            matched_any = True
                    if qualifier is not None and not matched_any:
                        raise AbaroAnalysisError(
                            "cannot expand {}.{}; available relation aliases are {}".format(
                                qualifier, "*",
                                ", ".join((_plan_qualifier(side) or "<unnamed>")
                                          for side in (child.left, child.right))
                            )
                        )
                    continue
                matched_any = False
                for field in child.schema.fields:
                    if qualifier is None or self._name_matches(_plan_qualifier(child), qualifier):
                        expanded.append((field.name, AbaroUnresolvedAttribute(field.name)))
                        matched_any = True
                if qualifier is not None and not self._name_matches(_plan_qualifier(child), qualifier):
                    raise AbaroAnalysisError(
                        "cannot expand {}.{}; available relation alias is {}".format(
                            qualifier, "*", _plan_qualifier(child) or "<unnamed>"
                        )
                    )
                if not matched_any and not child.schema.fields:
                    continue
            else:
                expanded.append((name, expr))
        return expanded

    def _name_matches(self, actual, expected) -> bool:
        if actual is None or expected is None:
            return actual == expected
        if self.caseSensitive:
            return actual == expected
        return actual.lower() == expected.lower()

    def _analyze_project(self, plan: AbaroProject) -> AbaroProject:
        plan.items = self._expand_stars(plan.items, plan.child)
        analyzer = self._analyzer_for(plan.child)
        resolved_items = []
        seen_names = {}
        for position, (name, expr) in enumerate(plan.items):
            resolved = analyzer.resolve(expr)
            if name is None:
                name = _expression_display_name(resolved, position)
            lowered = name.lower()
            if lowered in seen_names:
                seen_names[lowered] += 1
                name = "{}{}".format(name, seen_names[lowered])
            else:
                seen_names[lowered] = 0
            resolved_items.append((name, resolved))
        plan.items = resolved_items
        return plan

    def _analyze_filter(self, plan: AbaroFilter) -> AbaroFilter:
        if isinstance(plan.child, AbaroAggregate):
            plan.condition = self._resolve_output_context_expr(plan.condition, plan.child)
            return plan
        analyzer = self._analyzer_for(plan.child)
        resolved = analyzer.resolve(plan.condition)
        if isinstance(resolved, AbaroLiteral):
            if resolved.value is not None and not isinstance(resolved.value, bool):
                raise AbaroAnalysisError(
                    "filter condition must be boolean, got {}".format(type(resolved.value).__name__)
                )
            plan.condition = resolved
            return plan
        if resolved.dataType is None:
            plan.condition = resolved
            return plan
        if not isinstance(resolved.dataType, (AbaroBooleanType, AbaroNullType)):
            if _is_numeric_type(resolved.dataType):
                resolved = AbaroBoundCast(resolved, resolved.dataType, AbaroBooleanType())
            else:
                raise AbaroAnalysisError(
                    "filter condition must be boolean, got {}".format(resolved.dataType._simpleString())
                )
        plan.condition = resolved
        return plan

    def _analyze_aggregate(self, plan: AbaroAggregate) -> AbaroAggregate:
        analyzer = self._analyzer_for(plan.child)
        plan.groupExprs = [self._resolve_group_expr(expr, plan, analyzer) for expr in plan.groupExprs]
        group_keys = set()
        for expr in plan.groupExprs:
            inner = expr.child if isinstance(expr, AbaroAlias) else expr
            group_keys.add(inner._key())
        group_names = {}
        for expr in plan.groupExprs:
            if isinstance(expr, AbaroAlias):
                expr = expr.child
            if isinstance(expr, AbaroBoundAttribute):
                group_names[expr.name.lower()] = expr

        def check_grouped(node):
            if isinstance(node, AbaroBoundFunction) and node.category == "aggregate":
                return
            if node._key() in group_keys:
                return
            if isinstance(node, AbaroBoundAttribute):
                raise AbaroAnalysisError(
                    "column '{}' must appear in the GROUP BY clause or be used in an aggregate function".format(
                        node._sqlString()
                    )
                )
            for child in node.children():
                check_grouped(child)

        resolved_items = []
        for position, (name, expr) in enumerate(plan.items):
            resolved = analyzer.resolve(expr)
            if name is None:
                name = _expression_display_name(resolved, position)
            inner = resolved.child if isinstance(resolved, AbaroAlias) else resolved
            check_grouped(inner)
            resolved_items.append((name, resolved))
        if not resolved_items and not plan.groupExprs:
            raise AbaroAnalysisError("aggregation requires at least one output expression")
        plan.items = resolved_items
        return plan

    def _resolve_group_expr(self, expr: AbaroExpression, plan: AbaroAggregate,
                            analyzer: AbaroExpressionAnalyzer) -> AbaroExpression:
        try:
            return analyzer.resolve(expr)
        except AbaroAnalysisError:
            if isinstance(expr, AbaroUnresolvedAttribute):
                for item_name, item_expr in plan.items:
                    if item_name is not None and self._name_matches(item_name, expr.name):
                        inner = item_expr.child if isinstance(item_expr, AbaroAlias) else item_expr
                        if not _collect_aggregates(inner):
                            return analyzer.resolve(inner)
            raise

    def _analyze_sort(self, plan: AbaroSort) -> AbaroSort:
        child = plan.child
        if isinstance(child, AbaroAggregate):
            resolved_orders = []
            for order in plan.orders:
                if isinstance(order, AbaroSortOrder):
                    resolved = self._resolve_output_context_expr(order.child, child)
                    resolved_orders.append(AbaroSortOrder(resolved, order.ascending, order.nullsFirst))
                else:
                    resolved_orders.append(
                        AbaroSortOrder(self._resolve_output_context_expr(order, child), True))
            plan.orders = resolved_orders
            return plan
        analyzer = self._analyzer_for(child)
        try:
            resolved_orders = []
            for order in plan.orders:
                if isinstance(order, AbaroSortOrder):
                    resolved_orders.append(
                        AbaroSortOrder(analyzer.resolve(order.child), order.ascending, order.nullsFirst))
                else:
                    resolved_orders.append(AbaroSortOrder(analyzer.resolve(order), True))
            plan.orders = resolved_orders
            return plan
        except AbaroAnalysisError as first_error:
            source = _unwrap_sort_source(child)
            if source is child:
                raise first_error
            source_analyzer = self._analyzer_for(source)
            resolved_orders = []
            extra_items = []
            extra_index = {}
            if isinstance(child, AbaroProject):
                base_items = list(child.items)
                base_child = child.child
            else:
                base_items = [
                    (field.name, AbaroBoundAttribute(index, field.name, field.type))
                    for index, field in enumerate(child.schema.fields)
                ]
                base_child = child
            for order in plan.orders:
                order_expr = order.child if isinstance(order, AbaroSortOrder) else order
                try:
                    resolved = analyzer.resolve(order_expr)
                except AbaroAnalysisError:
                    resolved = source_analyzer.resolve(order_expr)
                    key = resolved._key()
                    if key not in extra_index:
                        extra_name = "__sort_col_{}".format(len(extra_items))
                        extra_index[key] = len(base_items) + len(extra_items)
                        extra_items.append((extra_name, resolved))
                position = extra_index.get(resolved._key())
                if position is not None:
                    resolved = AbaroBoundAttribute(position, "__sort_col_{}".format(
                        position - len(base_items)), resolved.dataType)
                if isinstance(order, AbaroSortOrder):
                    resolved_orders.append(AbaroSortOrder(resolved, order.ascending, order.nullsFirst))
                else:
                    resolved_orders.append(AbaroSortOrder(resolved, True))
            extended = AbaroProject(base_items + extra_items, base_child)
            sort_node = AbaroSort(resolved_orders, extended, plan.globalSort)
            outer_items = []
            for position, (item_name, item_expr) in enumerate(base_items):
                display = item_name if item_name is not None else \
                    _expression_display_name(item_expr, position)
                outer_items.append((display, AbaroBoundAttribute(position, display, item_expr.dataType)))
            return AbaroProject(outer_items, sort_node)

    def _resolve_with_fallback(self, expr, primary: AbaroExpressionAnalyzer, fallback):
        try:
            return primary.resolve(expr)
        except AbaroAnalysisError:
            if fallback is not None:
                return fallback.resolve(expr)
            raise

    def _analyze_join(self, plan: AbaroJoin) -> AbaroJoin:
        if plan.condition is None:
            if plan.kind in ("cross",):
                return plan
            raise AbaroAnalysisError("{} join requires an ON condition".format(plan.kind.upper()))
        left = plan.left
        right = plan.right
        left_schema = left.schema
        right_schema = right.schema
        combined_fields = list(left_schema.fields) + list(right_schema.fields)
        left_offset = len(left_schema.fields)
        qualifiers = _plan_field_qualifiers(left) + _plan_field_qualifiers(right)
        udf_registry = {}
        if self.session is not None and self.session._udf is not None:
            udf_registry = self.session._udf._functions
        analyzer = AbaroJoinExpressionAnalyzer(
            AbaroSchema(combined_fields), qualifiers, left_offset, self.caseSensitive, udf_registry
        )
        resolved = analyzer.resolve(plan.condition)
        if not isinstance(resolved.dataType, (AbaroBooleanType, AbaroNullType)):
            raise AbaroAnalysisError(
                "join condition must be boolean, got {}".format(resolved.dataType._simpleString())
            )
        plan.condition = resolved
        return plan

    def _analyze_union(self, plan: AbaroUnion) -> AbaroUnion:
        widths = {len(child.schema.fields) for child in plan.plans}
        if len(widths) > 1:
            raise AbaroAnalysisError(
                "UNION requires inputs with the same number of columns, got {}".format(sorted(widths))
            )
        merged = _merged_schema([child.schema for child in plan.plans])
        plan.plans = [self._cast_child_to(child, merged) for child in plan.plans]
        return plan

    def _cast_child_to(self, child: AbaroLogicalPlan, merged: AbaroSchema) -> AbaroLogicalPlan:
        if child.schema == merged:
            return child
        items = []
        for index, field in enumerate(child.schema.fields):
            attribute = AbaroBoundAttribute(index, field.name, field.type)
            target = merged.fields[index]
            if field.type == target.type or isinstance(field.type, AbaroNullType):
                items.append((field.name, attribute))
            else:
                items.append((field.name, AbaroBoundCast(attribute, field.type, target.type)))
        return AbaroProject(items, child)

    def _resolve_output_context_expr(self, expr: AbaroExpression, agg: AbaroAggregate) -> AbaroExpression:
        udf_registry = {}
        if self.session is not None and self.session._udf is not None:
            udf_registry = self.session._udf._functions
        output_analyzer = AbaroExpressionAnalyzer(agg.schema, None, self.caseSensitive, udf_registry)
        child_analyzer = self._analyzer_for(agg.child)
        item_positions = {}

        def register_positions():
            for position, (_, item_expr) in enumerate(agg.items):
                item_positions[item_expr._key()] = position
                for aggregate in _collect_aggregates(item_expr):
                    item_positions[aggregate._key()] = position

        register_positions()

        def rewrite(node):
            if isinstance(node, AbaroFunctionCall):
                spec = _lookup_builtin(node.name.lower())
                if spec is not None and spec["category"] == "aggregate":
                    resolved = child_analyzer.resolve(node)
                    if isinstance(resolved, AbaroAlias):
                        resolved = resolved.child
                    position = item_positions.get(resolved._key())
                    if position is None:
                        display = _expression_display_name(resolved, len(agg.items))
                        agg.items.append((display, resolved))
                        item_positions[resolved._key()] = len(agg.items) - 1
                        position = len(agg.items) - 1
                    return AbaroBoundAttribute(position, agg.items[position][0], resolved.dataType)
                rebuilt = AbaroFunctionCall(node.name, [rewrite(arg) for arg in node.args],
                                            node.distinct, node.isStar)
                try:
                    return output_analyzer.resolve(rebuilt)
                except AbaroAnalysisError:
                    raise AbaroAnalysisError(
                        "cannot resolve '{}' against the aggregate output".format(node._sqlString())
                    ) from None
            if isinstance(node, AbaroUnresolvedAttribute):
                try:
                    return output_analyzer.resolve(node)
                except AbaroAnalysisError:
                    resolved = child_analyzer.resolve(node)
                    position = item_positions.get(resolved._key())
                    if position is not None:
                        return AbaroBoundAttribute(position, agg.items[position][0], resolved.dataType)
                    raise
            if isinstance(node, (AbaroBoundAttribute, AbaroBoundFunction, AbaroLiteral,
                                 AbaroBoundCast, AbaroUserFunction)):
                return node
            children = [rewrite(child) for child in node.children()]
            return _rebuild_node(node, children)

        return rewrite(expr)

    def _analyze_explode(self, plan: AbaroExplode) -> AbaroExplode:
        analyzer = self._analyzer_for(plan.child)
        resolved = analyzer.resolve(plan.column)
        if isinstance(resolved, _ExplodeMarker):
            resolved = resolved.child
        if not isinstance(resolved.dataType, (AbaroArrayType, AbaroMapType)):
            raise AbaroAnalysisError(
                "explode requires an array or map column, got {}".format(resolved.dataType._simpleString())
            )
        plan.column = resolved
        return plan


class AbaroJoinExpressionAnalyzer(AbaroExpressionAnalyzer):
    def __init__(self, schema, qualifiers, left_offset: int, case_sensitive: bool, udf_registry):
        super().__init__(schema, None, case_sensitive, udf_registry)
        self.qualifiers = list(qualifiers)
        self.leftOffset = left_offset

    def _bind_attribute(self, name, qualifier, path) -> AbaroBoundAttribute:
        matches = []
        for index, field in enumerate(self.schema.fields):
            if self._names_equal(field.name, name):
                field_qualifier = self.qualifiers[index] if index < len(self.qualifiers) else None
                if qualifier is None or self._names_equal(field_qualifier or "", qualifier):
                    matches.append((index, field, field_qualifier))
        if not matches:
            raise AbaroAnalysisError(
                "column '{}' cannot be resolved from join inputs {}".format(
                    self._qualified_display(name, qualifier), self.schema._simpleString()
                )
            )
        if len(matches) > 1:
            raise AbaroAnalysisError(
                "join column reference '{}' is ambiguous; qualify it with a table alias".format(name)
            )
        index, field, field_qualifier = matches[0]
        accessors = []
        current_type = field.type
        for part in path or []:
            if isinstance(current_type, AbaroStructType):
                field_index = _struct_find(current_type, part) if not self.caseSensitive else current_type.indexOf(part)
                if field_index < 0:
                    raise AbaroAnalysisError(
                        "struct field '{}' does not exist in {}".format(part, current_type._simpleString())
                    )
                accessors.append(("index", field_index))
                current_type = current_type.fields[field_index].type
            elif isinstance(current_type, AbaroMapType):
                accessors.append(("key", part))
                current_type = current_type.valueType
            else:
                raise AbaroAnalysisError(
                    "cannot access field '{}' on type {}".format(part, current_type._simpleString())
                )
        return AbaroBoundAttribute(index, field.name, current_type, field_qualifier, accessors)


def _unwrap_sort_source(plan: AbaroLogicalPlan) -> AbaroLogicalPlan:
    current = plan
    while isinstance(current, (AbaroProject, AbaroFilter, AbaroSubqueryAlias)):
        if isinstance(current, AbaroSubqueryAlias):
            current = current.child
            continue
        current = current.child
    return current


def _plan_qualifier(plan: AbaroLogicalPlan) -> str | None:
    if isinstance(plan, AbaroSubqueryAlias):
        return plan.alias
    return None


def _plan_field_qualifiers(plan: AbaroLogicalPlan) -> list:
    if isinstance(plan, AbaroSubqueryAlias):
        return [plan.alias] * len(plan.schema.fields)
    if isinstance(plan, AbaroJoin):
        if plan.kind in ("left_semi", "left_anti"):
            return _plan_field_qualifiers(plan.left)
        return _plan_field_qualifiers(plan.left) + _plan_field_qualifiers(plan.right)
    if isinstance(plan, (AbaroFilter, AbaroSort, AbaroLimit, AbaroOffset, AbaroDistinct, AbaroRepartition, AbaroCachedPlan)):
        return _plan_field_qualifiers(plan.child)
    return [None] * len(plan.schema.fields)


def _expression_display_name(expr: AbaroExpression, position: int) -> str:
    if isinstance(expr, AbaroAlias):
        return expr.name
    if isinstance(expr, AbaroBoundAttribute):
        return expr.name
    if isinstance(expr, (AbaroBoundFunction, AbaroFunctionCall)):
        if getattr(expr, "isStar", False) or (not expr.args and expr.name.lower() == "count"):
            return "count"
        return "{}({})".format(expr.name.lower(), ", ".join(
            arg._sqlString() for arg in expr.args))
    return "col{}".format(position)


def _collect_aggregates(expr: AbaroExpression) -> list:
    found = []

    def walk(node):
        if isinstance(node, AbaroBoundFunction) and node.category == "aggregate":
            found.append(node)
            return
        if isinstance(node, AbaroUserFunction):
            return
        for child in node.children():
            walk(child)

    walk(expr)
    return found


def _merged_schema(schemas: list) -> AbaroSchema:
    width = len(schemas[0].fields)
    fields = []
    for index in range(width):
        current = schemas[0].fields[index].type
        name = schemas[0].fields[index].name
        for schema in schemas[1:]:
            current = _merge_type(current, schema.fields[index].type)
        fields.append(AbaroField(name, current, True))
    return AbaroSchema(fields)


def _split_conjuncts(expr: AbaroExpression) -> list:
    if isinstance(expr, AbaroAnd):
        return _split_conjuncts(expr.left) + _split_conjuncts(expr.right)
    return [expr]


def _and_conjuncts(conjuncts: list) -> AbaroExpression:
    if not conjuncts:
        return AbaroLiteral(True)
    result = conjuncts[0]
    for conjunct in conjuncts[1:]:
        result = AbaroAnd(result, conjunct)
    return result


def _expr_references_side(expr: AbaroExpression, offset: int) -> str:
    bound = _collect_bound_attributes(expr)
    if not bound:
        return "none"
    indexes = [attribute.index for attribute in bound]
    if all(index < offset for index in indexes):
        return "left"
    if all(index >= offset for index in indexes):
        return "right"
    return "both"


def _collect_bound_attributes(expr: AbaroExpression) -> list:
    found = []

    def walk(node):
        if isinstance(node, AbaroBoundAttribute):
            found.append(node)
        for child in node.children():
            walk(child)

    walk(expr)
    return found


def _remap_expression(expr: AbaroExpression, index_map: dict) -> AbaroExpression:
    if isinstance(expr, AbaroBoundAttribute):
        new_index = index_map.get(expr.index, expr.index)
        return AbaroBoundAttribute(new_index, expr.name, expr.dataType, expr.qualifier, list(expr.path or []))
    if isinstance(expr, AbaroLiteral):
        return expr
    children = [_remap_expression(child, index_map) for child in expr.children()]
    return _rebuild_node(expr, children)


def _rebuild_node(expr: AbaroExpression, children: list) -> AbaroExpression:
    if isinstance(expr, AbaroAlias):
        rebuilt = AbaroAlias(children[0], expr.name)
    elif isinstance(expr, AbaroBinaryArithmetic):
        rebuilt = AbaroBinaryArithmetic(expr.op, children[0], children[1])
    elif isinstance(expr, AbaroUnaryMinus):
        rebuilt = AbaroUnaryMinus(children[0])
    elif isinstance(expr, AbaroComparison):
        rebuilt = AbaroComparison(expr.op, children[0], children[1])
    elif isinstance(expr, AbaroAnd):
        rebuilt = AbaroAnd(children[0], children[1])
    elif isinstance(expr, AbaroOr):
        rebuilt = AbaroOr(children[0], children[1])
    elif isinstance(expr, AbaroNot):
        rebuilt = AbaroNot(children[0])
    elif isinstance(expr, AbaroIsNull):
        rebuilt = AbaroIsNull(children[0])
    elif isinstance(expr, AbaroIsNotNull):
        rebuilt = AbaroIsNotNull(children[0])
    elif isinstance(expr, AbaroIn):
        rebuilt = AbaroIn(children[0], children[1:], expr.negated)
    elif isinstance(expr, AbaroBetween):
        rebuilt = AbaroBetween(children[0], children[1], children[2], expr.negated)
    elif isinstance(expr, AbaroLike):
        rebuilt = AbaroLike(children[0], expr.pattern, expr.negated, expr.escape)
    elif isinstance(expr, AbaroCaseWhen):
        branches = [(children[i * 2], children[i * 2 + 1]) for i in range(len(expr.branches))]
        else_value = children[-1] if expr.else_value is not None else None
        rebuilt = AbaroCaseWhen(branches, else_value)
    elif isinstance(expr, AbaroCoalesce):
        rebuilt = AbaroCoalesce(children)
    elif isinstance(expr, AbaroNullIf):
        rebuilt = AbaroNullIf(children[0], children[1])
    elif isinstance(expr, AbaroBoundCast):
        rebuilt = AbaroBoundCast(children[0], expr.sourceType, expr.dataType)
    elif isinstance(expr, AbaroCast):
        rebuilt = AbaroCast(children[0], expr.targetName, expr.precision, expr.scale)
    elif isinstance(expr, AbaroBoundFunction):
        rebuilt = AbaroBoundFunction(expr.name, children, expr.dataType, expr.implKey,
                                     expr.category, expr.distinct)
    elif isinstance(expr, AbaroUserFunction):
        rebuilt = AbaroUserFunction(expr.name, expr.function, children, expr.dataType)
    elif isinstance(expr, AbaroSortOrder):
        rebuilt = AbaroSortOrder(children[0], expr.ascending, expr.nullsFirst)
    else:
        return expr
    if not isinstance(rebuilt, (AbaroLiteral, AbaroBoundAttribute, AbaroBoundCast, AbaroBoundFunction,
                                AbaroUserFunction)):
        with contextlib.suppress(AttributeError):
            rebuilt.dataType = expr.dataType
    return rebuilt


def _fold_constant_expression(expr: AbaroExpression) -> AbaroExpression:
    children = [_fold_constant_expression(child) for child in expr.children()]
    rebuilt = _rebuild_node(expr, children)
    if isinstance(rebuilt, (AbaroBoundAttribute, AbaroUserFunction, AbaroSortOrder)):
        return rebuilt
    if isinstance(rebuilt, AbaroBoundFunction) and rebuilt.category != "scalar":
        return rebuilt
    if isinstance(rebuilt, (AbaroSubqueryValue,)):
        return rebuilt
    bound = _collect_bound_attributes(rebuilt)
    if bound:
        return rebuilt
    aggregates = _collect_aggregates(rebuilt)
    if aggregates:
        return rebuilt
    if isinstance(rebuilt, AbaroBoundFunction):
        if rebuilt.name.lower() in ("rand", "randn", "current_date", "current_timestamp"):
            return rebuilt
    try:
        compiled = compile_expression(rebuilt)
        value = compiled(())
        return AbaroLiteral(value)
    except Exception:
        return rebuilt


class AbaroPlanOptimizer:
    MAX_ITERATIONS = 10

    def optimize(self, plan: AbaroLogicalPlan) -> AbaroLogicalPlan:
        current = plan
        for _ in range(self.MAX_ITERATIONS):
            candidate = self._apply_rules(current)
            if candidate is current:
                return current
            current = candidate
        return current

    def _apply_rules(self, plan: AbaroLogicalPlan) -> AbaroLogicalPlan:
        plan = self._collapse_filters(plan)
        plan = self._simplify_filters(plan)
        plan = self._constant_fold(plan)
        plan = self._push_filter_into_scan(plan)
        plan = self._push_filter_through_project(plan)
        plan = self._push_filter_through_join(plan)
        plan = self._collapse_projects(plan)
        plan = self._combine_limits(plan)
        plan = self._prune_scan_columns(plan)
        return plan

    def _walk(self, plan, transformer):
        children = [self._walk(child, transformer) for child in plan.children()]
        if isinstance(plan, AbaroJoin):
            plan.left = children[0]
            plan.right = children[1]
        elif isinstance(plan, AbaroUnion):
            plan.plans = children
        elif children:
            plan.child = children[0]
        return transformer(plan)

    def _collapse_filters(self, plan):
        return self._walk(plan, self._collapse_filters_node)

    def _collapse_filters_node(self, plan):
        if isinstance(plan, AbaroFilter) and isinstance(plan.child, AbaroFilter):
            inner = plan.child
            combined = _and_conjuncts(_split_conjuncts(plan.condition) + _split_conjuncts(inner.condition))
            return AbaroFilter(combined, inner.child)
        return plan

    def _simplify_filters(self, plan):
        return self._walk(plan, self._simplify_filters_node)

    def _simplify_filters_node(self, plan):
        if not isinstance(plan, AbaroFilter):
            return plan
        condition = _fold_constant_expression(plan.condition)
        if isinstance(condition, AbaroLiteral):
            if condition.value is True:
                return plan.child
            empty = AbaroLocalRelation(plan.schema, [])
            return empty
        return AbaroFilter(condition, plan.child)

    def _constant_fold(self, plan):
        def fold_node(node):
            if isinstance(node, AbaroProject):
                node.items = [(name, _fold_constant_expression(expr)) for name, expr in node.items]
            elif isinstance(node, AbaroFilter):
                node.condition = _fold_constant_expression(node.condition)
            elif isinstance(node, AbaroJoin) and node.condition is not None:
                node.condition = _fold_constant_expression(node.condition)
            return node
        return self._walk(plan, fold_node)

    def _push_filter_into_scan(self, plan):
        return self._walk(plan, self._push_filter_into_scan_node)

    def _push_filter_into_scan_node(self, plan):
        if not isinstance(plan, AbaroFilter):
            return plan
        child = plan.child
        if isinstance(child, AbaroFileScan):
            if child.pushedFilter is None:
                child.pushedFilter = plan.condition
                return child
            return plan
        if isinstance(child, AbaroLocalRelation):
            try:
                predicate = compile_expression(plan.condition)
            except Exception:
                return plan
            rows = [row for row in child.rows if predicate(row) is True]
            if len(rows) == len(child.rows):
                return child
            return AbaroLocalRelation(child.schema, rows)
        return plan

    def _push_filter_through_project(self, plan):
        return self._walk(plan, self._push_filter_through_project_node)

    def _push_filter_through_project_node(self, plan):
        if not isinstance(plan, AbaroFilter) or not isinstance(plan.child, AbaroProject):
            return plan
        project = plan.child
        substitutions = {}
        for name, expr in project.items:
            if isinstance(expr, AbaroAlias):
                substitutions.setdefault(name.lower(), expr.child)
            elif isinstance(expr, AbaroBoundAttribute):
                substitutions.setdefault(name.lower(), expr)
        if not substitutions:
            return plan
        try:
            rewritten = _substitute_attributes(plan.condition, substitutions)
        except AbaroAnalysisError:
            return plan
        new_filter = AbaroFilter(rewritten, project.child)
        return AbaroProject(project.items, new_filter)

    def _push_filter_through_join(self, plan):
        return self._walk(plan, self._push_filter_through_join_node)

    def _push_filter_through_join_node(self, plan):
        if not isinstance(plan, AbaroFilter) or not isinstance(plan.child, AbaroJoin):
            return plan
        join = plan.child
        if join.condition is None and join.kind == "cross":
            return plan
        offset = len(join.left.schema.fields)
        conjuncts = _split_conjuncts(plan.condition)
        keep = []
        left_pushed = []
        right_pushed = []
        for conjunct in conjuncts:
            side = _expr_references_side(conjunct, offset)
            if side == "left":
                left_pushed.append(_remap_expression(conjunct, {index: index for index in range(offset)}))
            elif side == "right":
                right_pushed.append(_remap_expression(
                    conjunct, {index: index - offset for index in range(offset, offset + len(join.right.schema.fields))}
                ))
            else:
                keep.append(conjunct)
        if join.kind == "left":
            right_pushed = []
        elif join.kind == "right":
            left_pushed = []
        elif join.kind == "full":
            left_pushed = []
            right_pushed = []
        if not left_pushed and not right_pushed:
            return plan
        new_join = AbaroJoin(join.left, join.right, join.kind, join.condition)
        if left_pushed:
            new_join.left = AbaroFilter(_and_conjuncts(left_pushed), join.left)
        if right_pushed:
            new_join.right = AbaroFilter(_and_conjuncts(right_pushed), join.right)
        if keep:
            return AbaroFilter(_and_conjuncts(keep), new_join)
        return new_join

    def _collapse_projects(self, plan):
        return self._walk(plan, self._collapse_projects_node)

    def _collapse_projects_node(self, plan):
        if not isinstance(plan, AbaroProject) or not isinstance(plan.child, AbaroProject):
            return plan
        inner = plan.child
        substitutions = {}
        for index, (_, expr) in enumerate(inner.items):
            substitutions[index] = expr.child if isinstance(expr, AbaroAlias) else expr
        try:
            new_items = [(name, _substitute_aliases(expr, substitutions)) for name, expr in plan.items]
        except AbaroAnalysisError:
            return plan
        return AbaroProject(new_items, inner.child)

    def _combine_limits(self, plan):
        return self._walk(plan, self._combine_limits_node)

    def _combine_limits_node(self, plan):
        if isinstance(plan, AbaroLimit) and isinstance(plan.child, AbaroLimit):
            inner = plan.child
            return AbaroLimit(min(plan.count, inner.count), inner.child)
        if isinstance(plan, AbaroLimit) and isinstance(plan.child, AbaroOffset):
            offset = plan.child
            return AbaroLimit(plan.count, offset)
        return plan

    def _prune_scan_columns(self, plan):
        return self._walk(plan, self._prune_scan_columns_node)

    def _prune_scan_columns_node(self, plan):
        if not isinstance(plan, AbaroProject) or not isinstance(plan.child, AbaroFileScan):
            return plan
        scan = plan.child
        if scan.pushedColumns is not None:
            return plan
        referenced = set()
        for _, expr in plan.items:
            for attribute in _collect_bound_attributes(expr):
                referenced.add(attribute.index)
        if scan.pushedFilter is not None:
            for attribute in _collect_bound_attributes(scan.pushedFilter):
                referenced.add(attribute.index)
        if not referenced or len(referenced) >= len(scan.schema.fields):
            return plan
        keep = sorted(referenced)
        new_schema = AbaroSchema([scan.schema.fields[index] for index in keep])
        index_map = {old: new for new, old in enumerate(keep)}
        new_items = [(name, _remap_expression(expr, index_map)) for name, expr in plan.items]
        new_scan = AbaroFileScan(new_schema, scan.partitions, scan.format, scan.options, scan.paths)
        new_scan.pushedFilter = scan.pushedFilter
        new_scan.pushedColumns = keep
        if new_scan.pushedFilter is not None:
            new_scan.pushedFilter = _remap_expression(new_scan.pushedFilter, index_map)
        return AbaroProject(new_items, new_scan)


def _substitute_attributes(expr: AbaroExpression, substitutions: dict) -> AbaroExpression:
    if isinstance(expr, AbaroBoundAttribute):
        replacement = substitutions.get(expr.name.lower())
        if replacement is None:
            raise AbaroAnalysisError("column {} is not produced by the projection below".format(expr.name))
        if expr.path:
            raise AbaroAnalysisError("cannot substitute path-qualified attribute {}".format(expr.name))
        return replacement
    children = [_substitute_attributes(child, substitutions) for child in expr.children()]
    return _rebuild_node(expr, children)


def _substitute_aliases(expr: AbaroExpression, substitutions: dict) -> AbaroExpression:
    if isinstance(expr, AbaroBoundAttribute):
        if expr.index not in substitutions:
            raise AbaroAnalysisError("column {} is not produced by the projection below".format(expr.name))
        replacement = substitutions[expr.index]
        if expr.path:
            if isinstance(replacement, AbaroBoundAttribute):
                return AbaroBoundAttribute(
                    replacement.index,
                    replacement.name,
                    expr.dataType,
                    replacement.qualifier,
                    list(replacement.path or []) + list(expr.path),
                )
            raise AbaroAnalysisError("cannot substitute path-qualified attribute {}".format(expr.name))
        return replacement
    children = [_substitute_aliases(child, substitutions) for child in expr.children()]
    return _rebuild_node(expr, children)
class _SortKey:
    __slots__ = ("fields", "directions", "nullsFirst")

    def __init__(self, fields, directions, nulls_first):
        self.fields = fields
        self.directions = directions
        self.nullsFirst = nulls_first

    def __lt__(self, other) -> bool:
        for position, value in enumerate(self.fields):
            other_value = other.fields[position]
            ascending = self.directions[position]
            nulls_first = self.nullsFirst[position]
            if value is None and other_value is None:
                continue
            if value is None:
                return nulls_first
            if other_value is None:
                return not nulls_first
            if value == other_value:
                continue
            try:
                less = value < other_value
            except TypeError:
                raise AbaroTypeError(
                    "cannot compare {} with {} while sorting; sort keys must have compatible types".format(
                        _type_name(value), _type_name(other_value)
                    )
                ) from None
            return less if ascending else (not less)
        return False


class AbaroSortPartitioner(AbaroPartitioner):
    def __init__(self, num_partitions: int, boundaries: list, directions: list, nulls_first: list):
        super().__init__(num_partitions)
        self.boundaries = list(boundaries)
        self.directions = list(directions)
        self.nullsFirst = list(nulls_first)

    def partition(self, key) -> int:
        if not self.boundaries:
            return 0
        low, high = 0, len(self.boundaries)
        key_wrapper = _SortKey(key, self.directions, self.nullsFirst)
        while low < high:
            middle = (low + high) // 2
            boundary_wrapper = _SortKey(self.boundaries[middle], self.directions, self.nullsFirst)
            if key_wrapper < boundary_wrapper:
                high = middle
            else:
                low = middle + 1
        return min(low, self.numPartitions - 1)

    def _transport_spec(self) -> dict:
        return {
            "kind": "sort", "numPartitions": self.numPartitions, "boundaries": self.boundaries,
            "directions": self.directions, "nullsFirst": self.nullsFirst,
        }


_ORIGINAL_PARTITIONER_FROM_SPEC = AbaroPartitioner._from_transport_spec.__func__


def _partitioner_from_spec(cls, spec: dict):
    kind = spec.get("kind")
    if kind == "sort":
        return AbaroSortPartitioner(
            spec["numPartitions"], spec["boundaries"], spec["directions"], spec["nullsFirst"]
        )
    return _ORIGINAL_PARTITIONER_FROM_SPEC(cls, spec)


AbaroPartitioner._from_transport_spec = classmethod(_partitioner_from_spec)


class AbaroExecutedPlan:
    def __init__(self, rdd, schema: AbaroSchema):
        self.rdd = rdd
        self.schema = schema


def _final_variance(state, population: bool) -> float:
    count, _mean, m2 = state
    if population:
        if count == 0:
            return None
        return m2 / count
    if count < 2:
        return None
    return m2 / (count - 1)


_AGG_STATE_OPS = {
    "count": {
        "init": lambda: 0,
        "update": lambda state, value: state + 1 if value is not None else state,
        "merge": lambda a, b: a + b,
        "final": lambda state: state,
    },
    "sum": {
        "init": lambda: None,
        "update": lambda state, value: (state if state is not None else 0) + value if value is not None else state,
        "merge": lambda a, b: (a if a is not None else 0) + b if b is not None else a,
        "final": lambda state: state,
    },
    "avg": {
        "init": lambda: (0, 0),
        "update": lambda state, value: (state[0] + 1, state[1] + value) if value is not None else state,
        "merge": lambda a, b: (a[0] + b[0], a[1] + b[1]),
        "final": lambda state: (state[1] / state[0]) if state[0] else None,
    },
    "min": {
        "init": lambda: None,
        "update": lambda state, value: value if value is not None and (state is None or value < state) else state,
        "merge": lambda a, b: a if b is None else (b if a is None or b < a else a),
        "final": lambda state: state,
    },
    "max": {
        "init": lambda: None,
        "update": lambda state, value: value if value is not None and (state is None or value > state) else state,
        "merge": lambda a, b: a if b is None else (b if a is None or b > a else a),
        "final": lambda state: state,
    },
    "first": {
        "init": lambda: (False, None),
        "update": lambda state, value: (True, value) if not state[0] else state,
        "merge": lambda a, b: a if a[0] else b,
        "final": lambda state: state[1] if state[0] else None,
    },
    "first_ignore_nulls": {
        "init": lambda: (False, None),
        "update": lambda state, value: (True, value) if value is not None and not state[0] else state,
        "merge": lambda a, b: a if a[0] else b,
        "final": lambda state: state[1] if state[0] else None,
    },
    "last": {
        "init": lambda: (False, None),
        "update": lambda state, value: (True, value),
        "merge": lambda a, b: b if b[0] else a,
        "final": lambda state: state[1] if state[0] else None,
    },
    "last_ignore_nulls": {
        "init": lambda: (False, None),
        "update": lambda state, value: (True, value) if value is not None else state,
        "merge": lambda a, b: b if b[0] else a,
        "final": lambda state: state[1] if state[0] else None,
    },
    "collect_list": {
        "init": lambda: [],
        "update": lambda state, value: state + [value] if value is not None else state,
        "merge": lambda a, b: a + b,
        "final": lambda state: state,
    },
    "collect_set": {
        "init": lambda: [],
        "update": lambda state, value: state + [value] if value is not None else state,
        "merge": lambda a, b: a + b,
        "final": lambda state: _dedup_values(state),
    },
    "welford": {
        "init": lambda: (0, 0.0, 0.0),
        "update": lambda state, value: _welford_update(state, value),
        "merge": lambda a, b: _welford_merge(a, b),
        "final": lambda state: state,
    },
    "var_samp": {
        "init": lambda: (0, 0.0, 0.0),
        "update": lambda state, value: _welford_update(state, value),
        "merge": lambda a, b: _welford_merge(a, b),
        "final": lambda state: _final_variance(state, False),
    },
    "var_pop": {
        "init": lambda: (0, 0.0, 0.0),
        "update": lambda state, value: _welford_update(state, value),
        "merge": lambda a, b: _welford_merge(a, b),
        "final": lambda state: _final_variance(state, True),
    },
    "stddev_samp": {
        "init": lambda: (0, 0.0, 0.0),
        "update": lambda state, value: _welford_update(state, value),
        "merge": lambda a, b: _welford_merge(a, b),
        "final": lambda state: math.sqrt(_final_variance(state, False)) if _final_variance(state, False) is not None else None,
    },
    "stddev_pop": {
        "init": lambda: (0, 0.0, 0.0),
        "update": lambda state, value: _welford_update(state, value),
        "merge": lambda a, b: _welford_merge(a, b),
        "final": lambda state: math.sqrt(_final_variance(state, True)) if _final_variance(state, True) is not None else None,
    },
}


_AGG_KIND_ALIASES = {
    "count": "count", "sum": "sum", "avg": "avg", "mean": "avg",
    "min": "min", "max": "max", "first": "first", "last": "last",
    "collect_list": "collect_list", "collect_set": "collect_set",
    "variance": "var_samp", "var_samp": "var_samp", "var_pop": "var_pop",
    "stddev": "stddev_samp", "stddev_samp": "stddev_samp",
    "stddev_pop": "stddev_pop",
}


def _dedup_values(values: list) -> list:
    seen = set()
    result = []
    for value in values:
        try:
            if value in seen:
                continue
            seen.add(value)
        except TypeError:
            if value in result:
                continue
        result.append(value)
    return result


def _welford_update(state, value):
    count, mean, m2 = state
    if value is None:
        return state
    count += 1
    delta = value - mean
    mean += delta / count
    m2 += delta * (value - mean)
    return (count, mean, m2)


def _welford_merge(a, b):
    count_a, mean_a, m2_a = a
    count_b, mean_b, m2_b = b
    total = count_a + count_b
    if total == 0:
        return (0, 0.0, 0.0)
    delta = mean_b - mean_a
    mean = mean_a + delta * count_b / total
    m2 = m2_a + m2_b + delta * delta * count_a * count_b / total
    return (total, mean, m2)


class _AggregateSpec:
    def __init__(self, kind: str, input_fn, distinct: bool, display: str, data_type):
        self.kind = kind
        self.inputFn = input_fn
        self.distinct = distinct
        self.display = display
        self.dataType = data_type

    def state_ops(self):
        return _AGG_STATE_OPS[self.kind]


class AbaroQueryPlanner:
    def __init__(self, session):
        self.session = session
        self.context = session.sparkContext

    def execute(self, plan: AbaroLogicalPlan) -> AbaroExecutedPlan:
        if isinstance(plan, AbaroLocalRelation):
            rows = plan.rows
            partitions = max(1, min(len(rows), self.context.defaultParallelism)) if rows else 1
            return AbaroExecutedPlan(self.context.parallelize(rows, partitions), plan.schema)
        if isinstance(plan, AbaroRangeRelation):
            return AbaroExecutedPlan(self.context.range(plan.start, plan.stop, plan.step), plan.schema)
        if isinstance(plan, AbaroFileScan):
            return AbaroExecutedPlan(_execute_file_scan(plan, self.session), plan.schema)
        if isinstance(plan, AbaroRDDScan):
            return AbaroExecutedPlan(plan.rdd, plan.schema)
        if isinstance(plan, AbaroSubqueryAlias):
            return self.execute(plan.child)
        if isinstance(plan, AbaroProject):
            child = self.execute(plan.child)
            closures = [compile_expression(expr) for _, expr in plan.items]
            return AbaroExecutedPlan(child.rdd.map(lambda row: tuple(fn(row) for fn in closures)),
                                     plan.schema)
        if isinstance(plan, AbaroFilter):
            child = self.execute(plan.child)
            predicate = compile_expression(plan.condition)
            return AbaroExecutedPlan(child.rdd.filter(lambda row: predicate(row) is True), plan.schema)
        if isinstance(plan, AbaroAggregate):
            return self._execute_aggregate(plan)
        if isinstance(plan, AbaroSort):
            child = self.execute(plan.child)
            return AbaroExecutedPlan(self._sort_rdd(child.rdd, plan.orders, plan.globalSort), plan.schema)
        if isinstance(plan, AbaroLimit):
            child = self.execute(plan.child)
            rows = child.rdd.take(plan.count)
            return AbaroExecutedPlan(self.context.parallelize(rows, max(1, min(len(rows), 8))), plan.schema)
        if isinstance(plan, AbaroOffset):
            child = self.execute(plan.child)
            rows = child.rdd.collect()[plan.count:]
            return AbaroExecutedPlan(self.context.parallelize(rows, max(1, min(len(rows), 8))), plan.schema)
        if isinstance(plan, AbaroDistinct):
            child = self.execute(plan.child)
            return AbaroExecutedPlan(child.rdd.distinct(), plan.schema)
        if isinstance(plan, AbaroJoin):
            return self._execute_join(plan)
        if isinstance(plan, AbaroUnion):
            rdds = [self.execute(child).rdd for child in plan.plans]
            return AbaroExecutedPlan(self.context.union(rdds), plan.schema)
        if isinstance(plan, AbaroIntersect):
            return self._execute_set_operation(plan, "intersect")
        if isinstance(plan, AbaroExcept):
            return self._execute_set_operation(plan, "except")
        if isinstance(plan, AbaroRepartition):
            child = self.execute(plan.child)
            if plan.shuffle:
                return AbaroExecutedPlan(child.rdd.repartition(plan.numPartitions), plan.schema)
            return AbaroExecutedPlan(child.rdd.coalesce(plan.numPartitions), plan.schema)
        if isinstance(plan, AbaroSample):
            child = self.execute(plan.child)
            return AbaroExecutedPlan(
                child.rdd.sample(plan.withReplacement, plan.fraction, plan.seed), plan.schema
            )
        if isinstance(plan, AbaroExplode):
            child = self.execute(plan.child)
            column_fn = compile_expression(plan.column)
            outer = plan.outer
            is_map = isinstance(plan.column.dataType, AbaroMapType)
            return AbaroExecutedPlan(
                child.rdd.flatMap(_make_explode_fn(column_fn, outer, is_map)), plan.schema
            )
        if isinstance(plan, AbaroCachedPlan):
            return self._execute_cached(plan)
        raise AbaroPlanError("physical planner cannot execute node {}".format(_type_name(plan)))

    def _execute_cached(self, plan: AbaroCachedPlan) -> AbaroExecutedPlan:
        registry = self.session._plan_cache
        cached = registry.get(plan.cacheId)
        if cached is not None:
            return AbaroExecutedPlan(cached[0], cached[1])
        child = self.execute(plan.child)
        child.rdd.persist(plan.level)
        registry[plan.cacheId] = (child.rdd, child.schema)
        return AbaroExecutedPlan(child.rdd, child.schema)

    def _sort_rdd(self, rdd, orders, global_sort: bool):
        closures = [compile_expression(order.child) for order in orders]
        directions = [bool(order.ascending) for order in orders]
        nulls_first = [bool(order.nullsFirst) for order in orders]

        def key_of(row):
            return tuple(fn(row) for fn in closures)

        if not global_sort:
            def sort_partition(it):
                items = list(it)
                items.sort(key=lambda row: _SortKey(key_of(row), directions, nulls_first))
                return items

            return rdd.mapPartitions(sort_partition)
        keyed = rdd.map(lambda row: (key_of(row), row))
        samples = self.context.runJob(
            keyed, lambda it: [pair[0] for pair in itertools.islice(it, 100)]
        )
        flat = [sample for chunk in samples for sample in chunk]
        flat.sort(key=lambda fields: _SortKey(fields, directions, nulls_first))
        partitions = max(1, self.context._default_shuffle_partitions())
        boundaries = []
        for position in range(1, partitions):
            target = position * len(flat) // partitions
            if target >= len(flat):
                break
            candidate = flat[target]
            if not boundaries or _SortKey(boundaries[-1], directions, nulls_first) < \
                    _SortKey(candidate, directions, nulls_first):
                boundaries.append(candidate)
        partitioner = AbaroSortPartitioner(partitions, boundaries, directions, nulls_first)
        buffer_bytes = self.context._shuffle_buffer_bytes()
        dep = AbaroShuffleDependency(keyed, partitioner, None)

        def compute(ctx, idx):
            sorter = AbaroExternalSorter(
                ctx.spillDir, buffer_bytes,
                aux_fn=lambda record: record[0],
                key_fn=lambda aux: _SortKey(aux, directions, nulls_first),
            )
            return (record[1] for record in sorter.sorted(ctx.readInputBlocks()))

        return AbaroShuffledRDD(self.context, dep, compute, partitioner, "Sort")

    def _execute_aggregate(self, plan: AbaroAggregate):
        child = self.execute(plan.child)
        group_closures = [compile_expression(expr) for expr in plan.groupExprs]
        group_key_map = {expr._key(): position for position, expr in enumerate(plan.groupExprs)}
        group_width = len(group_closures)
        agg_specs: list = []
        agg_positions: dict = {}
        item_exprs: list = []
        for name, expr in plan.items:
            inner = expr.child if isinstance(expr, AbaroAlias) else expr
            aggregates = _collect_aggregates(inner)
            if aggregates:
                for aggregate in aggregates:
                    if id(aggregate) not in agg_positions:
                        agg_positions[id(aggregate)] = len(agg_specs)
                        agg_specs.append(self._build_aggregate_spec(aggregate))
                remapped = _replace_aggregate_nodes(inner, agg_positions, group_width)
                remapped = _remap_group_nodes(remapped, group_key_map)
                item_exprs.append((name, remapped))
            else:
                whole_position = group_key_map.get(inner._key())
                if whole_position is not None:
                    item_exprs.append((name, AbaroBoundAttribute(
                        whole_position, name, inner.dataType)))
                else:
                    remapped = _remap_group_nodes(inner, group_key_map)
                    item_exprs.append((name, remapped))
        has_distinct = any(spec.distinct for spec in agg_specs)
        if has_distinct:
            return self._execute_aggregate_with_distinct(
                plan, child.rdd, group_closures, group_width, agg_specs, item_exprs
            )
        return self._aggregate_pipeline(
            child.rdd, group_closures, group_width, agg_specs, item_exprs, plan.schema
        )

    def _build_aggregate_spec(self, aggregate: AbaroBoundFunction) -> _AggregateSpec:
        name = aggregate.name.lower()
        kind = _AGG_KIND_ALIASES.get(name)
        if kind is None:
            raise AbaroPlanError("unsupported aggregate function {}".format(aggregate.name))
        input_fn = None
        if aggregate.args:
            input_fn = compile_expression(aggregate.args[0])
        if name == "count" and not aggregate.args:
            input_fn = lambda row: True
        if name in ("first", "last") and len(aggregate.args) > 1:
            ignore_nulls = compile_expression(aggregate.args[1])(()) is True
            if ignore_nulls:
                kind = "{}_ignore_nulls".format(kind)
        display = "{}({})".format(name, aggregate.args[0]._sqlString() if aggregate.args else "*")
        return _AggregateSpec(kind, input_fn, aggregate.distinct, display, aggregate.dataType)

    def _aggregate_pipeline(self, rows_rdd, group_closures, group_width, agg_specs, item_exprs, schema):
        state_inits = [spec.state_ops()["init"] for spec in agg_specs]
        state_updates = [spec.state_ops()["update"] for spec in agg_specs]
        state_merges = [spec.state_ops()["merge"] for spec in agg_specs]
        state_finals = [spec.state_ops()["final"] for spec in agg_specs]
        input_fns = [spec.inputFn for spec in agg_specs]

        def make_states(row):
            states = []
            for position, update in enumerate(state_updates):
                value = input_fns[position](row) if input_fns[position] is not None else None
                states.append(update(state_inits[position](), value))
            return states

        def merge_states(left, right):
            return [state_merges[position](left[position], right[position])
                    for position in range(len(state_merges))]

        def merge_value(states, row):
            updated = list(states)
            for position, update in enumerate(state_updates):
                value = input_fns[position](row) if input_fns[position] is not None else None
                updated[position] = update(updated[position], value)
            return updated

        def key_of(row):
            return tuple(fn(row) for fn in group_closures)

        def partial(it):
            grouped = {}
            for row in it:
                key = key_of(row)
                if key in grouped:
                    grouped[key] = merge_value(grouped[key], row)
                else:
                    grouped[key] = make_states(row)
            return list(grouped.items())

        keyed = rows_rdd.mapPartitions(partial)
        if group_width == 0:
            def emit_global(it):
                items = list(it)
                if not items:
                    yield ((), [init() for init in state_inits])
                else:
                    yield from items

            reduced = keyed.reduceByKey(merge_states, numPartitions=1).mapPartitions(emit_global)
        else:
            reduced = keyed.reduceByKey(merge_states)
        item_closures = [compile_expression(expr) for _, expr in item_exprs]

        def build_row(pair):
            key, states = pair
            finals = [state_finals[position](states[position]) for position in range(len(states))]
            combined = tuple(key) + tuple(finals)
            return tuple(fn(combined) for fn in item_closures)

        return AbaroExecutedPlan(reduced.map(build_row), schema)

    def _execute_aggregate_with_distinct(self, plan, child_rdd, group_closures, group_width,
                                         agg_specs, item_exprs):
        distinct_positions = [position for position, spec in enumerate(agg_specs) if spec.distinct]
        normal_positions = [position for position, spec in enumerate(agg_specs) if not spec.distinct]
        distinct_specs = [agg_specs[position] for position in distinct_positions]
        normal_specs = [agg_specs[position] for position in normal_positions]
        distinct_count = len(distinct_specs)
        normal_count = len(normal_specs)

        def to_pair(row):
            return (tuple(row[:group_width]), row)

        combined_pair_rdd = None
        for local, spec in enumerate(distinct_specs):
            def dedup_key(row, spec=spec):
                group_part = tuple(fn(row) for fn in group_closures)
                return group_part + ((spec.inputFn(row),) if spec.inputFn is not None else (None,))

            key_rows = child_rdd.map(dedup_key).distinct()
            positional_group = [(lambda row, index=index: row[index]) for index in range(group_width)]
            positional_spec = _AggregateSpec(
                spec.kind,
                (lambda row: row[group_width]) if spec.inputFn is not None else None,
                False, spec.display, spec.dataType)
            identity = [
                ("g{}".format(position), AbaroBoundAttribute(position, "g{}".format(position),
                                                              plan.groupExprs[position].dataType))
                for position in range(group_width)
            ] + [
                ("a{}".format(local), AbaroBoundAttribute(group_width, "a{}".format(local), spec.dataType))
            ]
            pipeline = self._aggregate_pipeline(
                key_rows, positional_group, group_width, [positional_spec], identity, plan.schema,
            )
            pair_rdd = pipeline.rdd.map(to_pair)
            if combined_pair_rdd is None:
                combined_pair_rdd = pair_rdd
            else:
                combined_pair_rdd = combined_pair_rdd.join(pair_rdd).map(
                    lambda pair: tuple(pair[1][0]) + tuple(pair[1][1])[group_width:]
                ).map(to_pair)
        if combined_pair_rdd is None:
            combined_pair_rdd = child_rdd.map(lambda row: (tuple(fn(row) for fn in group_closures), row))
        if not normal_count:
            final_rows = combined_pair_rdd.map(lambda pair: pair[1])
            final_items = self._rebuild_final_items(item_exprs, group_width, distinct_positions,
                                                    normal_positions, distinct_count, 0)
            item_closures = [compile_expression(expr) for _, expr in final_items]
            return AbaroExecutedPlan(
                final_rows.map(lambda row: tuple(fn(row) for fn in item_closures)),
                plan.schema,
            )
        identity_normal = [
            ("g{}".format(position), AbaroBoundAttribute(position, "g{}".format(position),
                                                          plan.groupExprs[position].dataType))
            for position in range(group_width)
        ] + [
            ("a{}".format(position), AbaroBoundAttribute(group_width + position, "a{}".format(position),
                                                         spec.dataType))
            for position, spec in enumerate(normal_specs)
        ]
        normal_result = self._aggregate_pipeline(
            child_rdd, group_closures, group_width, normal_specs, identity_normal, plan.schema
        )

        joined = combined_pair_rdd.join(normal_result.rdd.map(to_pair))
        combined = joined.map(
            lambda pair: tuple(pair[1][0]) + tuple(pair[1][1])[group_width:]
        )
        final_items = self._rebuild_final_items(item_exprs, group_width, distinct_positions,
                                                normal_positions, distinct_count, normal_count)
        item_closures = [compile_expression(expr) for _, expr in final_items]
        return AbaroExecutedPlan(
            combined.map(lambda row: tuple(fn(row) for fn in item_closures)), plan.schema
        )

    def _rebuild_final_items(self, item_exprs, group_width, distinct_positions, normal_positions,
                             distinct_count, normal_count):
        position_map = {}
        for local, global_position in enumerate(distinct_positions):
            position_map[global_position] = group_width + local
        for local, global_position in enumerate(normal_positions):
            position_map[global_position] = group_width + distinct_count + local
        rebuilt = []
        for name, expr in item_exprs:
            rebuilt.append((name, _remap_aggregate_placeholders(expr, position_map, group_width)))
        return rebuilt

    def _execute_set_operation(self, plan, operation: str):
        context = self.context
        left = self.execute(plan.left)
        right = self.execute(plan.right)
        partitioner = AbaroHashPartitioner(max(2, context._default_shuffle_partitions()))
        buffer_bytes = context._shuffle_buffer_bytes()
        if operation == "intersect":
            if plan.isAll:
                left_pairs = left.rdd.map(lambda row: (row, None))
                right_pairs = right.rdd.map(lambda row: (row, None))

                def compute_all(ctx, idx):
                    for key, (lefts, rights) in _cogroup_compute(ctx, idx, buffer_bytes):
                        for _ in range(min(len(lefts), len(rights))):
                            yield key

                return AbaroExecutedPlan(
                    AbaroCoGroupedRDD(context, left_pairs, right_pairs, partitioner, compute_all,
                                      "IntersectAll"), plan.schema)
            left_pairs = left.rdd.distinct().map(lambda row: (row, None))
            right_pairs = right.rdd.distinct().map(lambda row: (row, None))

            def compute(ctx, idx):
                for key, (lefts, rights) in _cogroup_compute(ctx, idx, buffer_bytes):
                    if lefts and rights:
                        yield key

            return AbaroExecutedPlan(
                AbaroCoGroupedRDD(context, left_pairs, right_pairs, partitioner, compute, "Intersect"),
                plan.schema)
        if plan.isAll:
            left_pairs = left.rdd.map(lambda row: (row, None))
            right_pairs = right.rdd.map(lambda row: (row, None))

            def compute_except_all(ctx, idx):
                for key, (lefts, rights) in _cogroup_compute(ctx, idx, buffer_bytes):
                    for _ in range(max(0, len(lefts) - len(rights))):
                        yield key

            return AbaroExecutedPlan(
                AbaroCoGroupedRDD(context, left_pairs, right_pairs, partitioner, compute_except_all,
                                  "ExceptAll"), plan.schema)
        left_pairs = left.rdd.distinct().map(lambda row: (row, None))
        right_pairs = right.rdd.distinct().map(lambda row: (row, None))

        def compute(ctx, idx):
            for key, (lefts, rights) in _cogroup_compute(ctx, idx, buffer_bytes):
                if not rights:
                    yield key

        return AbaroExecutedPlan(
            AbaroCoGroupedRDD(context, left_pairs, right_pairs, partitioner, compute, "Except"),
            plan.schema)

    def _execute_join(self, plan: AbaroJoin):
        left = self.execute(plan.left)
        right = self.execute(plan.right)
        left_width = len(left.schema.fields)
        right_width = len(right.schema.fields)
        condition = plan.condition
        kind = plan.kind
        if condition is None:
            if kind == "cross":
                combined = left.rdd.cartesian(right.rdd).map(lambda pair: tuple(pair[0]) + tuple(pair[1]))
                return AbaroExecutedPlan(combined, plan.schema)
            raise AbaroAnalysisError("{} join requires an ON condition".format(kind.upper()))
        if kind == "cross":
            kind = "inner"
        equi_pairs, residual = _extract_equi_keys(condition, left_width)
        residual_fn = compile_expression(residual) if residual is not None else None

        def left_key(row):
            return tuple(row[index] for index in [pair[0] for pair in equi_pairs])

        def right_key(row):
            return tuple(row[index - left_width] for index in [pair[1] for pair in equi_pairs])

        if not equi_pairs:
            return self._nested_loop_join(plan, left, right, condition)
        left_rows_estimate = _estimate_rows(plan.left)
        right_rows_estimate = _estimate_rows(plan.right)
        threshold_rows = int(
            self.session.conf.getFloat("abaro.sql.autoBroadcastJoinThresholdMB") * 1024.0 * 1024.0 / 64.0
        )
        broadcast_side = None
        if kind in ("inner", "left", "left_semi", "left_anti") and right_rows_estimate <= threshold_rows:
            broadcast_side = "right"
        elif kind == "inner" and left_rows_estimate <= threshold_rows:
            broadcast_side = "left"
        elif kind == "right" and left_rows_estimate <= threshold_rows:
            broadcast_side = "left"
        if broadcast_side == "right":
            return self._broadcast_join(plan, left, right, left_key, right_key, residual_fn,
                                        left_width, right_width, kind)
        if broadcast_side == "left":
            return self._broadcast_join_left(plan, left, right, left_key, right_key, residual_fn,
                                             left_width, right_width, kind)
        return self._shuffle_join(plan, left, right, left_key, right_key, residual_fn,
                                  left_width, right_width, kind)

    def _broadcast_join(self, plan, left, right, left_key, right_key, residual_fn,
                        left_width, right_width, kind):
        table = {}
        for row in right.rdd.collect():
            key = right_key(row)
            if _key_contains_null(key):
                continue
            table.setdefault(key, []).append(tuple(row))
        context = self.context
        null_right = tuple([None] * right_width)
        if not table:
            if kind in ("inner", "left_semi"):
                return AbaroExecutedPlan(context.parallelize([], 1), plan.schema)
            if kind == "left_anti":
                return AbaroExecutedPlan(left.rdd, plan.schema)
            if kind == "left":
                return AbaroExecutedPlan(left.rdd.map(lambda row: tuple(row) + null_right), plan.schema)

        def probe(row):
            key = left_key(row)
            matches = [] if _key_contains_null(key) else table.get(key, [])
            output = []
            matched = False
            for small_row in matches:
                combined = tuple(row) + small_row
                if residual_fn is not None and residual_fn(combined) is not True:
                    continue
                matched = True
                output.append(combined)
            if kind == "inner":
                return output
            if kind == "left":
                return output if matched else [tuple(row) + null_right]
            if kind == "left_semi":
                return [row] if matched else []
            if kind == "left_anti":
                return [] if matched else [row]
            return output

        return AbaroExecutedPlan(left.rdd.flatMap(probe), plan.schema)

    def _broadcast_join_left(self, plan, left, right, left_key, right_key, residual_fn,
                             left_width, right_width, kind):
        table = {}
        for row in left.rdd.collect():
            key = left_key(row)
            if _key_contains_null(key):
                continue
            table.setdefault(key, []).append(tuple(row))
        context = self.context
        null_left = tuple([None] * left_width)
        if not table:
            if kind == "inner":
                return AbaroExecutedPlan(context.parallelize([], 1), plan.schema)
            if kind == "right":
                return AbaroExecutedPlan(right.rdd.map(lambda row: null_left + tuple(row)), plan.schema)

        def probe(row):
            key = right_key(row)
            matches = [] if _key_contains_null(key) else table.get(key, [])
            output = []
            matched = False
            for small_row in matches:
                combined = small_row + tuple(row)
                if residual_fn is not None and residual_fn(combined) is not True:
                    continue
                matched = True
                output.append(combined)
            if kind == "inner":
                return output
            if kind == "right":
                return output if matched else [null_left + tuple(row)]
            return output

        return AbaroExecutedPlan(right.rdd.flatMap(probe), plan.schema)

    def _shuffle_join(self, plan, left, right, left_key, right_key, residual_fn,
                      left_width, right_width, kind):
        context = self.context
        left_pairs = left.rdd.map(lambda row: (left_key(row), row))
        right_pairs = right.rdd.map(lambda row: (right_key(row), row))
        partitions = max(2, context._default_shuffle_partitions())
        partitioner = AbaroHashPartitioner(partitions)
        buffer_bytes = context._shuffle_buffer_bytes()
        null_left = tuple([None] * left_width)
        null_right = tuple([None] * right_width)

        def compute(ctx, idx):
            for key, (lefts, rights) in _cogroup_compute(ctx, idx, buffer_bytes):
                key_null = _key_contains_null(key)
                if kind in ("inner", "left", "full", "left_semi", "left_anti"):
                    matched_left = [False] * len(lefts)
                    matched_right = [False] * len(rights)
                    for left_position, left_row in enumerate(lefts):
                        for right_position, right_row in enumerate(rights):
                            if key_null:
                                break
                            combined = tuple(left_row) + tuple(right_row)
                            if residual_fn is not None and residual_fn(combined) is not True:
                                continue
                            matched_left[left_position] = True
                            matched_right[right_position] = True
                            if kind in ("inner", "left", "full"):
                                yield combined
                    if kind == "left_semi":
                        for left_position, left_row in enumerate(lefts):
                            if matched_left[left_position]:
                                yield left_row
                    elif kind == "left_anti":
                        for left_position, left_row in enumerate(lefts):
                            if not matched_left[left_position]:
                                yield left_row
                    elif kind == "left":
                        for left_position, left_row in enumerate(lefts):
                            if not matched_left[left_position]:
                                yield tuple(left_row) + null_right
                    elif kind == "full":
                        for left_position, left_row in enumerate(lefts):
                            if not matched_left[left_position]:
                                yield tuple(left_row) + null_right
                        for right_position, right_row in enumerate(rights):
                            if not matched_right[right_position]:
                                yield null_left + tuple(right_row)
                elif kind == "right":
                    matched_right = [False] * len(rights)
                    for right_position, right_row in enumerate(rights):
                        for left_row in lefts:
                            if key_null:
                                break
                            combined = tuple(left_row) + tuple(right_row)
                            if residual_fn is not None and residual_fn(combined) is not True:
                                continue
                            matched_right[right_position] = True
                            yield combined
                    for right_position, right_row in enumerate(rights):
                        if not matched_right[right_position]:
                            yield null_left + tuple(right_row)

        result = AbaroCoGroupedRDD(context, left_pairs, right_pairs, partitioner, compute,
                                   "Join[{}]/shuffle".format(kind))
        return AbaroExecutedPlan(result, plan.schema)

    def _nested_loop_join(self, plan, left, right, condition):
        predicate = compile_expression(condition)
        if plan.kind in ("inner", "cross"):
            combined = left.rdd.cartesian(right.rdd).map(lambda pair: tuple(pair[0]) + tuple(pair[1]))
            return AbaroExecutedPlan(combined.filter(lambda row: predicate(row) is True), plan.schema)
        if plan.kind == "left":
            right_width = len(right.schema.fields)
            right_rows = right.rdd.collect()

            def left_emit(left_row):
                output = [tuple(left_row) + tuple(right_row) for right_row in right_rows
                          if predicate(tuple(left_row) + tuple(right_row)) is True]
                if not output:
                    output = [tuple(left_row) + tuple([None] * right_width)]
                return output

            return AbaroExecutedPlan(left.rdd.flatMap(left_emit), plan.schema)
        raise AbaroUnsupportedError(
            "join type {} without equi-join keys is not supported; add an equality condition "
            "on join keys".format(plan.kind)
        )


def _make_explode_fn(column_fn, outer: bool, is_map: bool):
    def explode(row):
        value = column_fn(row)
        if is_map:
            if not value:
                if outer:
                    yield tuple(row) + ((None, None),)
                return
            for key, item in value.items():
                yield tuple(row) + ((key, item),)
            return
        if not value:
            if outer:
                yield tuple(row) + (None,)
            return
        for item in value:
            yield tuple(row) + (item,)
    return explode


def _extract_equi_keys(condition, left_width):
    conjuncts = _split_conjuncts(condition)
    pairs = []
    residual = []
    for conjunct in conjuncts:
        matched = False
        if isinstance(conjunct, AbaroComparison) and conjunct.op == "=":
            left_expr, right_expr = conjunct.left, conjunct.right
            if isinstance(left_expr, AbaroBoundAttribute) and not left_expr.path and \
                    isinstance(right_expr, AbaroBoundAttribute) and not right_expr.path:
                if left_expr.index < left_width <= right_expr.index:
                    pairs.append((left_expr.index, right_expr.index))
                    matched = True
                elif right_expr.index < left_width <= left_expr.index:
                    pairs.append((right_expr.index, left_expr.index))
                    matched = True
        if not matched:
            residual.append(conjunct)
    if not pairs:
        return [], condition
    return pairs, (_and_conjuncts(residual) if residual else None)


def _key_contains_null(key) -> bool:
    return any(value is None for value in key)


def _replace_aggregate_nodes(expr: AbaroExpression, agg_positions: dict, group_width: int):
    def walk(node):
        if isinstance(node, AbaroBoundFunction) and node.category == "aggregate":
            position = agg_positions.get(id(node))
            if position is not None:
                return AbaroBoundAttribute(group_width + position, "agg{}".format(position), node.dataType)
            return node
        children = [walk(child) for child in node.children()]
        return _rebuild_node(node, children)
    return walk(expr)


def _remap_group_nodes(expr: AbaroExpression, group_key_map: dict):
    def walk(node):
        if isinstance(node, AbaroBoundAttribute) and node.index >= 0:
            position = group_key_map.get(node._key())
            if position is not None:
                return AbaroBoundAttribute(position, node.name, node.dataType, node.qualifier,
                                            list(node.path or []))
            return node
        children = [walk(child) for child in node.children()]
        return _rebuild_node(node, children)
    return walk(expr)


def _remap_aggregate_placeholders(expr: AbaroExpression, position_map: dict, group_width: int):
    def walk(node):
        if isinstance(node, AbaroBoundAttribute) and node.index >= group_width:
            old_position = node.index - group_width
            new_index = position_map.get(old_position)
            if new_index is not None:
                return AbaroBoundAttribute(new_index, node.name, node.dataType, node.qualifier,
                                           list(node.path or []))
            return node
        children = [walk(child) for child in node.children()]
        return _rebuild_node(node, children)
    return walk(expr)


def _estimate_rows(plan: AbaroLogicalPlan) -> int:
    if isinstance(plan, AbaroLocalRelation):
        return max(1, len(plan.rows))
    if isinstance(plan, AbaroRangeRelation):
        return max(1, abs(plan.stop - plan.start) // max(1, abs(plan.step)))
    if isinstance(plan, AbaroFileScan):
        return plan._estimated_rows()
    if isinstance(plan, AbaroRDDScan):
        return max(1, plan.rdd.getNumPartitions() * 1000)
    if isinstance(plan, AbaroFilter):
        return max(1, int(_estimate_rows(plan.child) * 0.25))
    if isinstance(plan, AbaroAggregate):
        return max(1, _estimate_rows(plan.child) // 10)
    if isinstance(plan, AbaroJoin):
        left = _estimate_rows(plan.left)
        right = _estimate_rows(plan.right)
        return max(1, (left * right) // max(1, min(left, right)))
    if isinstance(plan, AbaroProject):
        return _estimate_rows(plan.child)
    if isinstance(plan, AbaroLimit):
        return min(plan.count, _estimate_rows(plan.child))
    return 1000
def _plan_whole_file_partitions(file_specs: list, target_bytes: int = 64 * 1024 * 1024) -> list:
    partitions: list = []
    current: list = []
    current_bytes = 0
    for path, size, is_gz in file_specs:
        if is_gz:
            if current:
                partitions.append(current)
                current = []
                current_bytes = 0
            partitions.append([(path, 0, max(size, 1), True)])
            continue
        if current and current_bytes + size > target_bytes:
            partitions.append(current)
            current = []
            current_bytes = 0
        current.append((path, 0, max(size, 1), False))
        current_bytes += size
    if current:
        partitions.append(current)
    return partitions if partitions else [[]]


def _file_lines(partition_spec, encoding: str):
    for path, start, end, is_gz in partition_spec:
        if is_gz:
            for line in _read_text_gzip(path, encoding):
                yield line
        else:
            for line in _read_text_range(path, start, end, encoding):
                yield line


def _parse_csv_value(raw, field: AbaroField, options: dict):
    null_value = options.get("nullValue", "")
    if raw is None:
        return None
    if raw == null_value:
        return None
    if isinstance(field.type, AbaroStringType):
        return raw
    if raw == "" and null_value == "":
        return None
    value = _cast_value(raw, field.type, AbaroStringType())
    return value


def _csv_rows(partition_spec, schema: AbaroSchema, options: dict, skip_header: bool,
              strict: bool, encoding: str, pushed_columns=None):
    delimiter = options.get("sep", options.get("delimiter", ","))
    quote_char = options.get("quote", '"')
    escape_char = options.get("escape", "\\")
    mode = options.get("mode", "PERMISSIVE").upper()
    null_value = options.get("nullValue", "")
    width = len(schema.fields)
    required_width = (max(pushed_columns) + 1) if pushed_columns else width
    for path, start, end, is_gz in partition_spec:
        lines = _file_lines([(path, start, end, is_gz)], encoding)
        reader = csv.reader(lines, delimiter=delimiter, quotechar=quote_char, escapechar=escape_char)
        if skip_header:
            try:
                next(reader)
            except StopIteration:
                continue
        for record in reader:
            if not record:
                continue
            if len(record) < required_width:
                if mode == "DROPMALFORMED":
                    continue
                record = record + [null_value] * (required_width - len(record))
            elif pushed_columns is None and len(record) > width:
                if mode == "DROPMALFORMED":
                    continue
                record = record[:width]
            row = []
            valid = True
            for position, field in enumerate(schema.fields):
                col_index = pushed_columns[position] if pushed_columns is not None else position
                value = _parse_csv_value(record[col_index], field, options)
                if value is None and not field.nullable and mode == "FAILFAST":
                    valid = False
                    break
                row.append(value)
            if not valid:
                raise AbaroTypeError(
                    "CSV record {} violates the schema (column {} is not nullable)".format(record, field.name)
                )
            yield tuple(row)


def _jsonl_rows(lines, schema: AbaroSchema, options: dict):
    mode = options.get("mode", "PERMISSIVE").upper()
    field_names = schema.fieldNames()
    for line in lines:
        stripped = line.strip()
        if not stripped:
            continue
        row = []
        try:
            parsed = json.loads(stripped)
            if not isinstance(parsed, dict):
                raise ValueError("JSON line is not an object")
            for name in field_names:
                row.append(parsed.get(name))
            yield tuple(row)
        except ValueError as exc:
            if mode == "FAILFAST":
                raise AbaroTypeError("malformed JSON line: {}".format(exc)) from None
            if mode == "DROPMALFORMED":
                continue
            yield tuple([None] * len(field_names))


def _multiline_json_rows(partition_spec, schema: AbaroSchema, options: dict, encoding: str):
    mode = options.get("mode", "PERMISSIVE").upper()
    field_names = schema.fieldNames()
    for path, _start, _end, _is_gz in partition_spec:
        try:
            with open(path, "r", encoding=encoding) as handle:
                document = json.load(handle)
        except (OSError, ValueError) as exc:
            if mode == "FAILFAST":
                raise AbaroTypeError("malformed JSON document {}: {}".format(path, exc)) from None
            continue
        if isinstance(document, list):
            records = document
        else:
            records = [document]
        for record in records:
            if not isinstance(record, dict):
                if mode == "DROPMALFORMED":
                    continue
                yield tuple([None] * len(field_names))
                continue
            yield tuple(record.get(name) for name in field_names)


def _text_rows(lines, schema: AbaroSchema, options: dict):
    for line in lines:
        yield (line,)


def _coerced_rows(raw_rows, schema: AbaroSchema, strict: bool):
    fields = schema.fields
    coercers = [(field, _needs_coercion(field)) for field in fields]
    needs = any(flag for _, flag in coercers)
    if not needs:
        for row in raw_rows:
            yield tuple(row)
        return
    for row in raw_rows:
        yield tuple(
            _coerce_value(value, field.type, field.name, strict) if flag else value
            for (field, flag), value in zip(coercers, row)
        )


def _needs_coercion(field: AbaroField) -> bool:
    return not isinstance(field.type, (AbaroStringType, AbaroNullType))


def _execute_file_scan(plan: AbaroFileScan, session):
    context = session.sparkContext
    partitions_spec = plan.partitions
    schema = plan.schema
    options = plan.options
    encoding = options.get("encoding", "utf-8")
    source_format = plan.format
    pushed_filter = None
    if plan.pushedFilter is not None:
        pushed_filter = compile_expression(plan.pushedFilter)
    strict = session.conf.getBool("abaro.sql.strictTyping")
    header = options.get("header", False)
    pushed_columns = plan.pushedColumns
    spec_partitions = partitions_spec

    def compute(ctx, idx):
        partition = spec_partitions[idx]
        if source_format == "text":
            raw_rows = _text_rows(_file_lines(partition, encoding), schema, options)
        elif source_format == "csv":
            skip_header = bool(header)
            raw_rows = _csv_rows(partition, schema, options, skip_header, strict, encoding,
                                 pushed_columns=pushed_columns)
        elif source_format == "jsonl":
            raw_rows = _jsonl_rows(_file_lines(partition, encoding), schema, options)
        elif source_format == "json":
            raw_rows = _multiline_json_rows(partition, schema, options, encoding)
        else:
            raise AbaroPlanError("unsupported file scan format {}".format(source_format))
        for row in _coerced_rows(raw_rows, schema, strict):
            if pushed_filter is not None and pushed_filter(row) is not True:
                continue
            yield row

    rdd = AbaroRDD(context, [], compute, max(1, len(spec_partitions)), None,
                   "FileScan[{}]".format(source_format))
    return rdd


def _sample_csv_rows(files: list, options: dict, limit: int):
    encoding = options.get("encoding", "utf-8")
    delimiter = options.get("sep", options.get("delimiter", ","))
    quote_char = options.get("quote", '"')
    escape_char = options.get("escape", "\\")
    rows = []
    consumed = 0
    skip_header = bool(options.get("header", False))
    for path in files:
        if consumed >= limit:
            break
        lines = _read_text_range(path, 0, min(os.path.getsize(path), 16 * 1024 * 1024), encoding)
        reader = csv.reader(lines, delimiter=delimiter, quotechar=quote_char, escapechar=escape_char)
        try:
            if skip_header:
                next(reader)
            for record in reader:
                rows.append(record)
                consumed += 1
                if consumed >= limit:
                    break
        except StopIteration:
            continue
        except (csv.Error, OSError):
            continue
    return rows


def _sample_jsonl_rows(files: list, options: dict, limit: int):
    encoding = options.get("encoding", "utf-8")
    rows = []
    consumed = 0
    for path in files:
        if consumed >= limit:
            break
        lines = _read_text_range(path, 0, min(os.path.getsize(path), 16 * 1024 * 1024), encoding)
        for line in lines:
            stripped = line.strip()
            if not stripped:
                continue
            try:
                parsed = json.loads(stripped)
            except ValueError:
                continue
            if isinstance(parsed, dict):
                rows.append(parsed)
                consumed += 1
                if consumed >= limit:
                    break
    return rows


def _csv_header_names(first_line: str, options: dict) -> list:
    delimiter = options.get("sep", options.get("delimiter", ","))
    quote = options.get("quote", '"')
    escape = options.get("escape", "\\")
    try:
        parsed = next(csv.reader(
            [first_line], delimiter=delimiter, quotechar=quote, escapechar=escape
        ), [])
    except csv.Error:
        parsed = first_line.split(delimiter)
    names = []
    for position, name in enumerate(parsed):
        cleaned = name.strip()
        names.append(cleaned if cleaned else "_c{}".format(position))
    return names


def _infer_csv_schema(files: list, options: dict, limit: int, infer_dates: bool) -> AbaroSchema:
    rows = _sample_csv_rows(files, options, limit)
    header = options.get("header", False)
    if header:
        first_file = files[0]
        first_line = next(_read_text_range(
            first_file, 0, min(os.path.getsize(first_file), 1024 * 1024),
            options.get("encoding", "utf-8")
        ), "")
        names = _csv_header_names(first_line, options)
    else:
        width = max((len(row) for row in rows), default=1)
        names = ["_c{}".format(index) for index in range(width)]
    if not rows:
        width = len(names)
        return AbaroSchema([AbaroField(name, AbaroStringType(), True) for name in names])
    width = max(len(names), max(len(row) for row in rows))
    while len(names) < width:
        names.append("_c{}".format(len(names)))
    columns = [AbaroNullType() for _ in range(width)]
    for row in rows:
        for index in range(width):
            raw = row[index] if index < len(row) else None
            if raw is None or raw == "":
                continue
            current = columns[index]
            inferred = _infer_json_value_type(raw, infer_dates)
            columns[index] = _merge_type(current, inferred)
    fields = []
    for index, name in enumerate(names):
        column_type = columns[index]
        if isinstance(column_type, AbaroNullType):
            column_type = AbaroStringType()
        fields.append(AbaroField(name, column_type, True))
    return AbaroSchema(fields)


def _infer_jsonl_schema(files: list, options: dict, limit: int, infer_dates: bool) -> AbaroSchema:
    rows = _sample_jsonl_rows(files, options, limit)
    if not rows:
        raise AbaroSchemaError(
            "cannot infer the JSON schema because no valid records were found; provide a schema explicitly"
        )
    keys: list = []
    for row in rows:
        for key in row:
            if key not in keys:
                keys.append(key)
    types = {key: AbaroNullType() for key in keys}
    for row in rows:
        for key in keys:
            value = row.get(key)
            if value is None:
                continue
            types[key] = _merge_type(types[key], _infer_type(value, infer_dates))
    return AbaroSchema([AbaroField(key, types[key], True) for key in keys])


def _is_int_literal(raw: str) -> bool:
    try:
        int(raw)
        return True
    except ValueError:
        return False


def _is_float_literal(raw: str) -> bool:
    try:
        float(raw)
        return True
    except ValueError:
        return False


def _infer_json_value_type(raw: str, infer_dates: bool) -> AbaroType:
    if raw == "":
        return AbaroNullType()
    if raw.lower() in ("true", "false"):
        return AbaroBooleanType()
    if _is_int_literal(raw):
        return AbaroLongType()
    if _is_float_literal(raw):
        return AbaroDoubleType()
    if infer_dates:
        if _parse_iso_date(raw) is not None:
            return AbaroDateType()
        if _parse_iso_datetime(raw) is not None:
            return AbaroTimestampType()
    return AbaroStringType()


class AbaroReader:
    def __init__(self, session):
        self._session = session
        self._options: dict = {}
        self._schema = None

    def option(self, key, value) -> "AbaroReader":
        self._options[str(key)] = value
        return self

    def options(self, values: dict) -> "AbaroReader":
        for key, value in values.items():
            self._options[str(key)] = value
        return self

    def schema(self, schema) -> "AbaroReader":
        self._schema = schema
        return self

    def _merge_options(self, kwargs: dict) -> dict:
        merged = dict(self._options)
        for key, value in kwargs.items():
            merged[key] = value
        return merged

    def csv(self, path, **kwargs) -> "AbaroDataFrame":
        options = self._merge_options(kwargs)
        files = _resolve_input_files(path)
        if not files:
            raise AbaroError("no CSV files found for {!r}".format(path))
        schema = self._schema
        if schema is None:
            if options.get("inferSchema", options.get("infer_schema", False)):
                schema = _infer_csv_schema(
                    files, options, self._session.conf.getInt("abaro.read.inferLimitRows"),
                    self._session.conf.getBool("abaro.read.inferDates"),
                )
            else:
                header = options.get("header", False)
                if header:
                    first = _read_text_range(files[0], 0, min(os.path.getsize(files[0]), 1024 * 1024),
                                             options.get("encoding", "utf-8"))
                    names = _csv_header_names(next(iter(first), ""), options)
                    fields = [AbaroField(name, AbaroStringType(), True) for name in names]
                else:
                    sample = _sample_csv_rows(files, options, 1)
                    width = len(sample[0]) if sample else 1
                    fields = [AbaroField("_c{}".format(index), AbaroStringType(), True) for index in range(width)]
                schema = AbaroSchema(fields)
        if isinstance(schema, str):
            schema = AbaroSchema.fromJson(schema)
        if isinstance(schema, AbaroStructType) and not isinstance(schema, AbaroSchema):
            schema = AbaroSchema(schema.fields)
        file_specs = [(path, os.path.getsize(path), path.endswith(".gz")) for path in files]
        partitions = _plan_whole_file_partitions(file_specs)
        plan = AbaroFileScan(schema, partitions, "csv", options, files)
        return AbaroDataFrame(self._session, plan)

    def json(self, path, multiLine: bool = False, **kwargs) -> "AbaroDataFrame":
        options = self._merge_options(kwargs)
        if multiLine:
            options["multiLine"] = True
            return self._read_json_document(path, options)
        return self.jsonLines(path, **kwargs)

    def jsonLines(self, path, **kwargs) -> "AbaroDataFrame":
        options = self._merge_options(kwargs)
        files = _resolve_input_files(path)
        if not files:
            raise AbaroError("no JSON files found for {!r}".format(path))
        schema = self._schema
        if schema is None:
            schema = _infer_jsonl_schema(
                files, options, self._session.conf.getInt("abaro.read.inferLimitRows"),
                self._session.conf.getBool("abaro.read.inferDates"),
            )
        if isinstance(schema, str):
            schema = AbaroSchema.fromJson(schema)
        if isinstance(schema, AbaroStructType) and not isinstance(schema, AbaroSchema):
            schema = AbaroSchema(schema.fields)
        file_specs = [(path, os.path.getsize(path), path.endswith(".gz")) for path in files]
        partitions = _plan_whole_file_partitions(file_specs)
        plan = AbaroFileScan(schema, partitions, "jsonl", options, files)
        return AbaroDataFrame(self._session, plan)

    def _read_json_document(self, path, options: dict) -> "AbaroDataFrame":
        files = _resolve_input_files(path)
        if not files:
            raise AbaroError("no JSON files found for {!r}".format(path))
        schema = self._schema
        if schema is None:
            records = []
            for file_path in files[:4]:
                try:
                    with open(file_path, "r", encoding=options.get("encoding", "utf-8")) as handle:
                        document = json.load(handle)
                    if isinstance(document, list):
                        records.extend(document[:1000])
                    elif isinstance(document, dict):
                        records.append(document)
                except (OSError, ValueError):
                    continue
            if not records:
                raise AbaroSchemaError(
                    "cannot infer the JSON schema; provide a schema explicitly or use JSON lines"
                )
            keys: list = []
            for record in records:
                for key in record:
                    if key not in keys:
                        keys.append(key)
            types = {key: AbaroNullType() for key in keys}
            for record in records:
                for key in keys:
                    value = record.get(key)
                    if value is None:
                        continue
                    types[key] = _merge_type(types[key], _infer_type(value))
            schema = AbaroSchema([AbaroField(key, types[key], True) for key in keys])
        if isinstance(schema, str):
            schema = AbaroSchema.fromJson(schema)
        file_specs = [(file_path, os.path.getsize(file_path), file_path.endswith(".gz")) for file_path in files]
        partitions = _plan_whole_file_partitions(file_specs)
        plan = AbaroFileScan(schema, partitions, "json", options, files)
        return AbaroDataFrame(self._session, plan)

    def text(self, path, **kwargs) -> "AbaroDataFrame":
        options = self._merge_options(kwargs)
        files = _resolve_input_files(path)
        if not files:
            raise AbaroError("no text files found for {!r}".format(path))
        file_specs = [(file_path, os.path.getsize(file_path), file_path.endswith(".gz")) for file_path in files]
        partitions = _plan_text_partitions(file_specs, None)
        schema = AbaroSchema([AbaroField("value", AbaroStringType(), True)])
        plan = AbaroFileScan(schema, partitions, "text", options, files)
        return AbaroDataFrame(self._session, plan)


class AbaroWriter:
    def __init__(self, dataframe):
        self._df = dataframe
        self._mode = "error"
        self._options: dict = {}

    def mode(self, save_mode) -> "AbaroWriter":
        self._mode = str(save_mode).lower()
        if self._mode in ("errorifexists", "errorifexists!".lower()):
            self._mode = "error"
        if self._mode not in ("error", "overwrite", "append", "ignore"):
            raise AbaroError(
                "unsupported write mode {}; available: error, overwrite, append, ignore".format(save_mode)
            )
        return self

    def option(self, key, value) -> "AbaroWriter":
        self._options[str(key)] = value
        return self

    def options(self, values: dict) -> "AbaroWriter":
        for key, value in values.items():
            self._options[str(key)] = value
        return self

    def _prepare_path(self, path: str, mode: str | None = None) -> None:
        effective_mode = mode or self._mode
        if os.path.exists(path):
            if effective_mode == "error":
                raise AbaroError("path {} already exists; use mode('overwrite') or mode('append')".format(path))
            if effective_mode == "overwrite":
                if os.path.isdir(path):
                    shutil.rmtree(path)
                else:
                    os.unlink(path)
            elif effective_mode == "ignore":
                raise _WriteIgnored(path)
        os.makedirs(path, exist_ok=True)

    def _write_partitions(self, path: str, extension: str, write_partition_fn, options=None,
                          required_schema=None):
        write_options = dict(self._options)
        if options:
            write_options.update(options)
        effective_mode = str(write_options.pop("mode", self._mode)).lower()
        if effective_mode in ("errorifexists", "default"):
            effective_mode = "error"
        try:
            self._prepare_path(path, effective_mode)
        except _WriteIgnored:
            return 0
        session = self._df._session
        executed = self._df._execute()
        rdd = executed.rdd
        schema = required_schema or executed.schema
        if session.conf.getBool("abaro.write.driverCollect"):
            rows = rdd.collect()
            file_name = "part-00000-{}.{}".format(_uuid_hex()[:8], extension)
            full_path = os.path.join(path, file_name)
            write_partition_fn(rows, full_path, schema, write_options)
            return len(rows)
        tag = _uuid_hex()[:8]

        def writer_transform(idx, it, path=path, extension=extension, schema=schema,
                             options=write_options, tag=tag, write_fn=write_partition_fn):
            rows = list(it)
            file_name = "part-{:05d}-{}.{}".format(idx, tag, extension)
            full_path = os.path.join(path, file_name)
            write_fn(rows, full_path, schema, options)
            return [len(rows)]

        counts = rdd.mapPartitionsWithIndex(writer_transform).collect()
        return sum(counts)

    def csv(self, path, **kwargs) -> int:
        options = dict(self._options)
        options.update(kwargs)
        return self._write_partitions(path, "csv", _write_csv_partition, options=options)

    def json(self, path, **kwargs) -> int:
        options = dict(self._options)
        options.update(kwargs)
        return self._write_partitions(path, "json", _write_json_partition, options=options)

    def jsonLines(self, path, **kwargs) -> int:
        options = dict(self._options)
        options.update(kwargs)
        return self._write_partitions(path, "json", _write_json_partition, options=options)

    def text(self, path, **kwargs) -> int:
        options = dict(self._options)
        options.update(kwargs)
        executed = self._df._execute()
        if len(executed.schema.fields) != 1 or not isinstance(executed.schema.fields[0].type, AbaroStringType):
            raise AbaroSchemaError(
                "text write requires exactly one string column, got {}".format(executed.schema._simpleString())
            )
        return self._write_partitions(path, "txt", _write_text_partition, options=options,
                                      required_schema=executed.schema)

class _WriteIgnored(Exception):
    def __init__(self, path):
        super().__init__(path)
        self.path = path


def _write_csv_partition(rows, full_path: str, schema: AbaroSchema, options: dict):
    delimiter = options.get("sep", options.get("delimiter", ","))
    quote_mode = options.get("quote", '"')
    null_value = options.get("nullValue", "")
    header = options.get("header", False)
    with open(full_path, "w", encoding=options.get("encoding", "utf-8"), newline="") as handle:
        writer = csv.writer(handle, delimiter=delimiter, quotechar=quote_mode)
        if header and schema is not None:
            writer.writerow(schema.fieldNames())
        for row in rows:
            writer.writerow([
                null_value if value is None else _value_to_string(value) for value in row
            ])


def _write_json_partition(rows, full_path: str, schema: AbaroSchema, options: dict):
    field_names = schema.fieldNames() if schema is not None else None
    with open(full_path, "w", encoding=options.get("encoding", "utf-8")) as handle:
        for row in rows:
            if field_names:
                record = {name: _jsonable(value) for name, value in zip(field_names, row)}
            else:
                record = _jsonable(row)
            handle.write(json.dumps(record, separators=(",", ":"), default=str))
            handle.write("\n")


def _write_text_partition(rows, full_path: str, schema: AbaroSchema, options: dict):
    with open(full_path, "w", encoding=options.get("encoding", "utf-8")) as handle:
        for row in rows:
            handle.write(row[0] if row[0] is not None else "")
            handle.write("\n")
def _normalize_schema(schema, width: int | None = None) -> AbaroSchema:
    if schema is None:
        return None
    if isinstance(schema, AbaroSchema):
        return schema
    if isinstance(schema, AbaroStructType):
        return AbaroSchema(schema.fields)
    if isinstance(schema, str):
        text = schema.strip()
        if text.startswith("{"):
            return AbaroSchema.fromJson(text)
        return _parse_ddl_schema(text)
    if isinstance(schema, AbaroField):
        return AbaroSchema([schema])
    if isinstance(schema, (list, tuple)):
        if not schema:
            return AbaroSchema([])
        if all(isinstance(item, str) for item in schema):
            return AbaroSchema([AbaroField(name, AbaroNullType(), True) for name in schema])
        fields = []
        for item in schema:
            if isinstance(item, AbaroField):
                fields.append(item)
            elif isinstance(item, str):
                fields.append(AbaroField(item, AbaroStringType(), True))
            elif isinstance(item, (list, tuple)) and len(item) >= 2:
                field_type = item[1]
                if isinstance(field_type, str):
                    field_type = _type_from_sql_name(field_type)
                fields.append(AbaroField(item[0], field_type, True))
            else:
                raise AbaroSchemaError("invalid schema entry {!r}".format(item))
        return AbaroSchema(fields)
    raise AbaroSchemaError("unsupported schema specification of type {}".format(_type_name(schema)))


def _row_to_tuple(row, schema: AbaroSchema | None) -> tuple:
    if isinstance(row, AbaroRow):
        return tuple(row)
    if isinstance(row, dict):
        if schema is None:
            raise AbaroSchemaError("rows given as dictionaries require an explicit schema")
        return tuple(row.get(name) for name in schema.fieldNames())
    if isinstance(row, (list, tuple)):
        return tuple(row)
    if row is None or isinstance(row, (bool, int, float, str, bytes, datetime.date,
                                        datetime.datetime, decimal.Decimal)):
        return (row,)
    raise AbaroTypeError("unsupported row type {}; expected tuple, list, dict or AbaroRow".format(
        _type_name(row)))


def _create_dataframe(session, data, schema=None):
    if isinstance(data, AbaroRDD):
        normalized = _normalize_schema(schema)
        if normalized is None:
            rows = data.take(session.conf.getInt("abaro.read.inferLimitRows"))
            normalized = _infer_rows_schema(rows)
        elif all(isinstance(field.type, AbaroNullType) for field in normalized.fields):
            normalized = _fill_schema_types(
                normalized, data.take(session.conf.getInt("abaro.read.inferLimitRows")))
        coerced = _rdd_with_coercion(data, normalized)
        plan = AbaroRDDScan(normalized, coerced)
        return AbaroDataFrame(session, plan)
    if isinstance(data, AbaroDataFrame):
        return data
    if hasattr(data, "__iter__") and not isinstance(data, (str, bytes)):
        rows = list(data)
        normalized = _normalize_schema(schema)
        if normalized is None:
            normalized = _infer_rows_schema([row for row in rows])
        elif all(isinstance(field.type, AbaroNullType) for field in normalized.fields):
            normalized = _fill_schema_types(normalized, rows)
        width = len(normalized.fields)
        strict = session.conf.getBool("abaro.sql.strictTyping")
        coerced_rows = []
        for position, row in enumerate(rows):
            values = _row_to_tuple(row, normalized)
            if len(values) != width:
                raise AbaroTypeError(
                    "row {} has {} values but the schema has {} columns".format(position, len(values), width)
                )
            coerced_rows.append(tuple(
                _coerce_value(value, field.type, field.name, strict)
                for value, field in zip(values, normalized.fields)
            ))
        plan = AbaroLocalRelation(normalized, coerced_rows)
        return AbaroDataFrame(session, plan)
    raise AbaroTypeError("createDataFrame expects an RDD, a list of rows or a DataFrame, got {}".format(
        _type_name(data)))


def _fill_schema_types(schema: AbaroSchema, rows: list) -> AbaroSchema:
    width = len(schema.fields)
    types = [AbaroNullType() for _ in range(width)]
    for row in rows:
        values = _row_to_tuple(row, schema)
        for index in range(min(len(values), width)):
            value = values[index]
            if value is None:
                continue
            types[index] = _merge_type(types[index], _infer_type(value))
    fields = []
    for index, field in enumerate(schema.fields):
        column_type = types[index]
        if isinstance(column_type, AbaroNullType):
            column_type = AbaroStringType()
        fields.append(AbaroField(field.name, column_type, True))
    return AbaroSchema(fields)


def _infer_rows_schema(rows: list) -> AbaroSchema:
    if not rows:
        raise AbaroSchemaError(
            "cannot infer the schema of an empty dataset; provide a schema explicitly"
        )
    first = rows[0]
    if isinstance(first, dict):
        names = list(first.keys())
        width = len(names)
    else:
        width = len(tuple(first))
        names = ["_{}".format(index + 1) for index in range(width)]
    types = [AbaroNullType() for _ in range(width)]
    for row in rows:
        values = _row_to_tuple(row, None) if not isinstance(row, dict) else \
            tuple(row.get(name) for name in names)
        for index, value in enumerate(values):
            if value is None:
                continue
            types[index] = _merge_type(types[index], _infer_type(value))
    fields = []
    for index, name in enumerate(names):
        column_type = types[index]
        if isinstance(column_type, AbaroNullType):
            column_type = AbaroStringType()
        fields.append(AbaroField(name, column_type, True))
    return AbaroSchema(fields)


def _rdd_with_coercion(rdd: AbaroRDD, schema: AbaroSchema) -> AbaroRDD:
    fields = list(schema.fields)

    def coerce(row):
        return tuple(_coerce_value(value, field.type, field.name, True)
                     for value, field in zip(_row_to_tuple(row, schema), fields))

    return rdd.map(coerce)


class AbaroDataFrame:
    _IDENTITY_PRESERVING = (AbaroFilter, AbaroLimit, AbaroOffset, AbaroDistinct, AbaroSort,
                             AbaroRepartition, AbaroSubqueryAlias, AbaroCachedPlan, AbaroSample)

    def __init__(self, session, plan: AbaroLogicalPlan):
        self._session = session
        self._plan = plan
        self._analyzed = None
        self._optimized = None
        child = getattr(plan, "child", None)
        if isinstance(plan, AbaroDataFrame._IDENTITY_PRESERVING) and \
                getattr(child, "_df_source_id", None) is not None:
            self._source_id = child._df_source_id
        else:
            self._source_id = id(self)
        plan._df_source_id = self._source_id

    @property
    def session(self):
        return self._session

    @property
    def schema(self) -> AbaroSchema:
        return self._analyzed_plan().schema

    @property
    def columns(self) -> list:
        return self.schema.fieldNames()

    @property
    def dtypes(self) -> list:
        return [(field.name, field.type._simpleString()) for field in self.schema.fields]

    def _analyzed_plan(self) -> AbaroLogicalPlan:
        if self._analyzed is None:
            analyzer = AbaroPlanAnalyzer(self._session)
            self._analyzed = analyzer.analyze(_copy_logical_plan(self._plan))
        return self._analyzed

    def _optimized_plan(self) -> AbaroLogicalPlan:
        if self._optimized is None:
            analyzer = AbaroPlanAnalyzer(self._session)
            analyzed = analyzer.analyze(_copy_logical_plan(self._plan))
            optimizer = AbaroPlanOptimizer()
            self._optimized = optimizer.optimize(analyzed)
        return self._optimized

    def _execute(self) -> AbaroExecutedPlan:
        planner = AbaroQueryPlanner(self._session)
        return planner.execute(self._optimized_plan())

    @property
    def rdd(self) -> AbaroRDD:
        return self._execute().rdd

    @property
    def write(self) -> AbaroWriter:
        return AbaroWriter(self)

    @property
    def na(self) -> "AbaroDataFrameNaFunctions":
        return AbaroDataFrameNaFunctions(self)

    def dropna(self, how: str = "any", subset=None) -> "AbaroDataFrame":
        return self.na.drop(how, subset)

    def fillna(self, value, subset=None) -> "AbaroDataFrame":
        return self.na.fill(value, subset)

    def _column_expr(self, item):
        if isinstance(item, AbaroColumn):
            return item.expr
        if isinstance(item, AbaroExpression):
            return item
        if isinstance(item, int):
            fields = self.schema.fields
            if not 0 <= item < len(fields):
                raise AbaroAnalysisError("column index {} is out of range".format(item))
            return AbaroUnresolvedAttribute(fields[item].name)
        if isinstance(item, str):
            return AbaroUnresolvedAttribute(item)
        raise AbaroTypeError("expected a column name, AbaroColumn or expression, got {}".format(
            _type_name(item)))

    def _item_name(self, expr, position: int) -> str:
        if isinstance(expr, AbaroAlias):
            return expr.name
        if isinstance(expr, AbaroUnresolvedAttribute):
            return expr.name
        return None

    def select(self, *cols) -> "AbaroDataFrame":
        if not cols:
            raise AbaroError("select requires at least one column")
        if len(cols) == 1 and isinstance(cols[0], (list, tuple)):
            cols = tuple(cols[0])
        items = []
        explode_columns = []
        for position, col in enumerate(cols):
            expr = self._column_expr(col)
            alias_name = None
            if isinstance(expr, AbaroAlias) and isinstance(expr.child, _ExplodeMarker):
                alias_name = expr.name
                expr = expr.child
            if isinstance(expr, _ExplodeMarker):
                explode_columns.append((position, expr, alias_name))
            name = self._item_name(expr, position)
            if name is None and alias_name is not None:
                name = alias_name
            items.append((name, expr))
        plan = self._plan
        if explode_columns:
            analyzer = AbaroPlanAnalyzer(self._session)
            for position, explode_expr, alias_name in explode_columns:
                temp_project = AbaroProject([(None, explode_expr.child)], plan)
                analyzed = analyzer.analyze(temp_project)
                resolved_column = analyzed.items[0][1]
                if isinstance(resolved_column, _ExplodeMarker):
                    resolved_column = resolved_column.child
                display_name = alias_name or "col"
                existing_names = {f.name.lower() for f in plan.schema.fields}
                explode_output_name = (
                    "__abaro_explode_{}_{}".format(position, _uuid_hex()[:6])
                    if display_name.lower() in existing_names else display_name
                )
                explode_node = AbaroExplode(
                    plan, resolved_column,
                    isinstance(explode_expr, _ExplodeOuterExpression),
                    output_name=explode_output_name,
                )
                new_items = []
                for name, expr in items:
                    if expr is explode_expr:
                        new_items.append((display_name, AbaroUnresolvedAttribute(explode_output_name)))
                    else:
                        new_items.append((name, expr))
                items = new_items
                plan = explode_node
        return AbaroDataFrame(self._session, AbaroProject(items, plan))

    def selectExpr(self, *exprs) -> "AbaroDataFrame":
        if len(exprs) == 1 and isinstance(exprs[0], (list, tuple)):
            exprs = tuple(exprs[0])
        columns = []
        for text in exprs:
            parsed = _parse_sql_expression(str(text))
            columns.append(AbaroColumn(parsed))
        return self.select(*columns)

    def withColumn(self, name: str, column) -> "AbaroDataFrame":
        expr = self._column_expr(column)
        items = []
        replaced = False
        for field in self.schema.fields:
            if field.name == name:
                items.append((name, expr))
                replaced = True
            else:
                items.append((field.name, AbaroUnresolvedAttribute(field.name)))
        if not replaced:
            items.append((name, expr))
        return AbaroDataFrame(self._session, AbaroProject(items, self._plan))

    def withColumns(self, columns: dict) -> "AbaroDataFrame":
        result = self
        for name, column in columns.items():
            result = result.withColumn(name, column)
        return result

    def withColumnRenamed(self, existing: str, new: str) -> "AbaroDataFrame":
        items = []
        found = False
        for field in self.schema.fields:
            if field.name == existing:
                items.append((new, AbaroUnresolvedAttribute(existing)))
                found = True
            else:
                items.append((field.name, AbaroUnresolvedAttribute(field.name)))
        if not found:
            raise AbaroAnalysisError("column {} does not exist in {}".format(existing, self.columns))
        return AbaroDataFrame(self._session, AbaroProject(items, self._plan))

    def toDF(self, *names) -> "AbaroDataFrame":
        if len(names) == 1 and isinstance(names[0], (list, tuple)):
            names = tuple(names[0])
        schema = self.schema
        if len(names) != len(schema.fields):
            raise AbaroAnalysisError(
                "toDF expects {} names for {} columns".format(len(names), len(schema.fields))
            )
        items = []
        for field, name in zip(schema.fields, names):
            items.append((name, AbaroUnresolvedAttribute(field.name)))
        return AbaroDataFrame(self._session, AbaroProject(items, self._plan))

    def drop(self, *cols) -> "AbaroDataFrame":
        if len(cols) == 1 and isinstance(cols[0], (list, tuple)):
            cols = tuple(cols[0])
        drop_names = set()
        for col in cols:
            if isinstance(col, str):
                drop_names.add(col)
            elif isinstance(col, AbaroColumn):
                drop_names.add(col.expr.name if isinstance(col.expr, AbaroUnresolvedAttribute)
                               else str(col))
            else:
                raise AbaroTypeError("drop expects column names or AbaroColumn, got {}".format(_type_name(col)))
        items = []
        for field in self.schema.fields:
            if field.name in drop_names:
                continue
            items.append((field.name, AbaroUnresolvedAttribute(field.name)))
        if not items:
            raise AbaroAnalysisError("dropping all columns leaves an empty projection")
        return AbaroDataFrame(self._session, AbaroProject(items, self._plan))

    def drop_duplicates(self, subset=None) -> "AbaroDataFrame":
        return self.dropDuplicates(subset)

    def alias(self, name: str) -> "AbaroDataFrame":
        return AbaroDataFrame(self._session, AbaroSubqueryAlias(self._plan, name))

    def filter(self, condition) -> "AbaroDataFrame":
        expr = self._condition_expr(condition)
        return AbaroDataFrame(self._session, AbaroFilter(expr, self._plan))

    def where(self, condition) -> "AbaroDataFrame":
        return self.filter(condition)

    def _condition_expr(self, condition):
        if isinstance(condition, str):
            return _parse_sql_expression(condition)
        if isinstance(condition, AbaroColumn):
            return condition.expr
        if isinstance(condition, AbaroExpression):
            return condition
        raise AbaroTypeError("condition must be a string or AbaroColumn, got {}".format(_type_name(condition)))

    def limit(self, n: int) -> "AbaroDataFrame":
        if n < 0:
            raise AbaroError("limit must be non-negative, got {}".format(n))
        return AbaroDataFrame(self._session, AbaroLimit(n, self._plan))

    def offset(self, n: int) -> "AbaroDataFrame":
        if n < 0:
            raise AbaroError("offset must be non-negative, got {}".format(n))
        return AbaroDataFrame(self._session, AbaroOffset(n, self._plan))

    def distinct(self) -> "AbaroDataFrame":
        return AbaroDataFrame(self._session, AbaroDistinct(self._plan))

    def dropDuplicates(self, subset=None) -> "AbaroDataFrame":
        if subset is None:
            return self.distinct()
        if isinstance(subset, str):
            subset = [subset]
        subset = list(subset)
        schema = self.schema
        for name in subset:
            if name not in schema.fieldNames():
                raise AbaroAnalysisError("dropDuplicates subset column {} does not exist".format(name))
        items = [(name, AbaroUnresolvedAttribute(name)) for name in subset]
        distinct = AbaroProject(items, AbaroDistinct(AbaroProject(items, self._plan)))
        return AbaroDataFrame(self._session, distinct)

    deduplicate = dropDuplicates

    def orderBy(self, *cols, **kwargs) -> "AbaroDataFrame":
        return self.sort(*cols, **kwargs)

    def sort(self, *cols, ascending=None) -> "AbaroDataFrame":
        orders = self._build_orders(cols, ascending)
        return AbaroDataFrame(self._session, AbaroSort(orders, self._plan, True))

    def sortWithinPartitions(self, *cols, ascending=None) -> "AbaroDataFrame":
        orders = self._build_orders(cols, ascending)
        return AbaroDataFrame(self._session, AbaroSort(orders, self._plan, False))

    def _build_orders(self, cols, ascending) -> list:
        if len(cols) == 1 and isinstance(cols[0], (list, tuple)):
            cols = tuple(cols[0])
        orders = []
        for position, col in enumerate(cols):
            if isinstance(col, AbaroSortOrder):
                orders.append(col)
                continue
            expr = self._column_expr(col)
            direction = True
            if isinstance(ascending, (list, tuple)):
                direction = bool(ascending[position])
            elif ascending is not None:
                direction = bool(ascending)
            if isinstance(expr, AbaroSortOrder):
                orders.append(expr)
            else:
                orders.append(AbaroSortOrder(expr, direction))
        return orders

    def groupBy(self, *cols) -> "AbaroGroupedData":
        if len(cols) == 1 and isinstance(cols[0], (list, tuple)):
            cols = tuple(cols[0])
        exprs = [self._column_expr(col) for col in cols]
        return AbaroGroupedData(self, exprs)

    def groupby(self, *cols) -> "AbaroGroupedData":
        return self.groupBy(*cols)

    def agg(self, *exprs) -> "AbaroDataFrame":
        return AbaroGroupedData(self, []).agg(*exprs)

    def join(self, other, on=None, how: str = "inner") -> "AbaroDataFrame":
        if not isinstance(other, AbaroDataFrame):
            raise AbaroTypeError("join expects another AbaroDataFrame, got {}".format(_type_name(other)))
        normalized = _normalize_join_kind(how)
        if on is None:
            condition = None
        elif isinstance(on, str):
            return self._join_by_names(other, [on], normalized)
        elif isinstance(on, (list, tuple)) and all(isinstance(item, str) for item in on):
            return self._join_by_names(other, list(on), normalized)
        elif isinstance(on, AbaroColumn):
            condition = on.expr
        elif isinstance(on, (list, tuple)) and all(isinstance(item, AbaroColumn) for item in on):
            condition = on[0].expr
            for item in on[1:]:
                condition = AbaroAnd(condition, item.expr)
        else:
            raise AbaroTypeError("unsupported join 'on' specification {}".format(_type_name(on)))
        if condition is None and normalized != "cross":
            raise AbaroAnalysisError("join requires an 'on' condition unless how='cross'")
        if isinstance(self._plan, AbaroSubqueryAlias):
            left_plan = self._plan
            left_alias = self._plan.alias
        else:
            left_alias = "__abaro_left_{}".format(_uuid_hex()[:6])
            left_plan = AbaroSubqueryAlias(self._plan, left_alias)
        if isinstance(other._plan, AbaroSubqueryAlias):
            right_plan = other._plan
            right_alias = other._plan.alias
        else:
            right_alias = "__abaro_right_{}".format(_uuid_hex()[:6])
            right_plan = AbaroSubqueryAlias(other._plan, right_alias)
        _qualify_join_condition(condition, self._source_id, other._source_id, left_alias, right_alias)
        plan = AbaroJoin(left_plan, right_plan, normalized, condition)
        return AbaroDataFrame(self._session, plan)

    def _join_by_names(self, other, names: list, kind: str) -> "AbaroDataFrame":
        for name in names:
            if name not in self.schema.fieldNames():
                raise AbaroAnalysisError("join column {} is missing on the left side".format(name))
            if name not in other.schema.fieldNames():
                raise AbaroAnalysisError("join column {} is missing on the right side".format(name))
        left_alias = "__abaro_left_{}".format(_uuid_hex()[:6])
        right_alias = "__abaro_right_{}".format(_uuid_hex()[:6])
        condition = None
        for name in names:
            equality = AbaroComparison(
                "=", AbaroUnresolvedAttribute(name, qualifier=left_alias),
                AbaroUnresolvedAttribute(name, qualifier=right_alias),
            )
            condition = equality if condition is None else AbaroAnd(condition, equality)
        left_plan = AbaroSubqueryAlias(self._plan, left_alias)
        right_plan = AbaroSubqueryAlias(other._plan, right_alias)
        join = AbaroJoin(left_plan, right_plan, kind, condition)
        if kind in ("left_semi", "left_anti"):
            return AbaroDataFrame(self._session, join)
        using = set(names)
        join_items = []
        for field in self.schema.fields:
            if field.name in using:
                join_items.append((field.name, AbaroCoalesce([
                    AbaroUnresolvedAttribute(field.name, qualifier=left_alias),
                    AbaroUnresolvedAttribute(field.name, qualifier=right_alias),
                ])))
            else:
                join_items.append((field.name, AbaroUnresolvedAttribute(field.name, qualifier=left_alias)))
        join_items.extend(
            (field.name, AbaroUnresolvedAttribute(field.name, qualifier=right_alias))
            for field in other.schema.fields if field.name not in using
        )
        return AbaroDataFrame(self._session, AbaroProject(join_items, join))

    def crossJoin(self, other) -> "AbaroDataFrame":
        plan = AbaroJoin(self._plan, other._plan, "cross", None)
        return AbaroDataFrame(self._session, plan)

    def union(self, other) -> "AbaroDataFrame":
        return AbaroDataFrame(self._session, AbaroUnion([self._plan, other._plan]))

    def unionAll(self, other) -> "AbaroDataFrame":
        return self.union(other)

    def unionByName(self, other) -> "AbaroDataFrame":
        left_names = self.schema.fieldNames()
        right_names = other.schema.fieldNames()
        if set(left_names) != set(right_names):
            raise AbaroAnalysisError(
                "unionByName requires the same column names, got {} and {}".format(left_names, right_names)
            )
        right_items = [(name, AbaroUnresolvedAttribute(name)) for name in left_names]
        reordered = AbaroDataFrame(self._session, AbaroProject(right_items, other._plan))
        return self.union(reordered)

    def intersect(self, other) -> "AbaroDataFrame":
        return AbaroDataFrame(self._session, AbaroIntersect(self._plan, other._plan, False))

    def intersectAll(self, other) -> "AbaroDataFrame":
        return AbaroDataFrame(self._session, AbaroIntersect(self._plan, other._plan, True))

    def subtract(self, other) -> "AbaroDataFrame":
        return AbaroDataFrame(self._session, AbaroExcept(self._plan, other._plan, False))

    def exceptAll(self, other) -> "AbaroDataFrame":
        return AbaroDataFrame(self._session, AbaroExcept(self._plan, other._plan, True))

    def except_ (self, other) -> "AbaroDataFrame":
        return self.subtract(other)

    def repartition(self, numPartitions, *cols) -> "AbaroDataFrame":
        if isinstance(numPartitions, AbaroColumn) or isinstance(numPartitions, str):
            cols = (numPartitions,) + cols
            numPartitions = self._session.sparkContext._default_shuffle_partitions()
        return AbaroDataFrame(self._session, AbaroRepartition(int(numPartitions), self._plan, True))

    def coalesce(self, numPartitions: int) -> "AbaroDataFrame":
        return AbaroDataFrame(self._session, AbaroRepartition(int(numPartitions), self._plan, False))

    def sample(self, withReplacement=None, fraction=None, seed=None) -> "AbaroDataFrame":
        if fraction is None:
            if withReplacement is None:
                raise AbaroError("sample requires a fraction")
            fraction = withReplacement
            withReplacement = False
        return AbaroDataFrame(
            self._session, AbaroSample(float(fraction), bool(withReplacement), seed, self._plan)
        )

    def randomSplit(self, weights, seed=None) -> list:
        executed = self._execute()
        rdds = executed.rdd.randomSplit(weights, seed)
        return [AbaroDataFrame(self._session, AbaroRDDScan(executed.schema, rdd)) for rdd in rdds]

    def cache(self) -> "AbaroDataFrame":
        return self.persist(AbaroStorageLevel.MEMORY_AND_DISK)

    def persist(self, level=None) -> "AbaroDataFrame":
        target = level if level is not None else AbaroStorageLevel.MEMORY_AND_DISK
        if not isinstance(target, AbaroStorageLevel):
            target = AbaroStorageLevel.parse(str(level))
        cache_id = self._session._next_cache_id()
        plan = AbaroCachedPlan(self._plan, cache_id, target)
        result = AbaroDataFrame(self._session, plan)
        result._cache_id = cache_id
        return result

    def unpersist(self, blocking: bool = False) -> "AbaroDataFrame":
        cache_id = getattr(self, "_cache_id", None)
        if cache_id is not None:
            self._session._remove_cached_plan(cache_id)
            self._cache_id = None
        return self

    def createOrReplaceTempView(self, name: str) -> None:
        self._session.catalog.createOrReplaceTempView(name, self)

    def count(self) -> int:
        return self._execute().rdd.count()

    def collect(self) -> list:
        executed = self._execute()
        schema = executed.schema
        return [AbaroRow(row, schema=schema) for row in executed.rdd.collect()]

    def collectAsList(self) -> list:
        return self.collect()

    def toLocalIterator(self):
        executed = self._execute()
        schema = executed.schema
        for row in executed.rdd.toLocalIterator():
            yield AbaroRow(row, schema=schema)

    def take(self, n: int) -> list:
        if n <= 0:
            return []
        executed = self._execute()
        schema = executed.schema
        return [AbaroRow(row, schema=schema) for row in executed.rdd.take(n)]

    def head(self, n: int | None = None):
        if n is None:
            return self.first()
        return self.take(n)

    def first(self):
        rows = self.take(1)
        if not rows:
            return None
        return rows[0]

    def isEmpty(self) -> bool:
        return self._execute().rdd.isEmpty()

    def foreach(self, f) -> None:
        self._execute().rdd.foreach(f)

    def foreachPartition(self, f) -> None:
        self._execute().rdd.foreachPartition(f)

    def toJSON(self):
        schema = self.schema
        names = schema.fieldNames()
        return self._execute().rdd.map(
            lambda row: json.dumps({name: _jsonable(value) for name, value in zip(names, row)},
                                   separators=(",", ":"), default=str)
        )

    def printSchema(self) -> None:
        print(self.schema.treeString())

    def show(self, n: int = 20, truncate: bool = True, vertical: bool = False) -> None:
        rows = self.take(n + 1)
        has_more = len(rows) > n
        rows = rows[:n]
        schema = self.schema
        headers = schema.fieldNames()
        if vertical:
            if not rows:
                print("(empty)")
                return
            for index, row in enumerate(rows):
                print("-RECORD {}".format(index))
                for position, name in enumerate(headers):
                    print(" {:<20} | {}".format(name, _format_cell(row[position], truncate)))
            if has_more:
                print("only showing top {} rows".format(n))
            return
        widths = [max(len(name), 3) for name in headers]
        formatted = []
        for row in rows:
            formatted.append([_format_cell(value, truncate) for value in row])
        for line in formatted:
            for position, cell in enumerate(line):
                widths[position] = min(40, max(widths[position], len(cell)))
        separator = "+" + "+".join("-" * (width + 2) for width in widths) + "+"
        print(separator)
        print("|" + "|".join(" {}{} ".format(header, " " * (width - len(header)))
                             for header, width in zip(headers, widths)) + "|")
        print(separator)
        for line in formatted:
            print("|" + "|".join(" {}{} ".format(cell, " " * (width - len(cell)))
                                 for cell, width in zip(line, widths)) + "|")
        print(separator)
        if has_more:
            print("only showing top {} rows".format(n))

    def describe(self, *cols) -> "AbaroDataFrame":
        names = list(cols) if cols else self.columns
        if not names:
            raise AbaroError("describe requires at least one column")
        fns = AbaroFunctions
        expressions = []
        for name in names:
            expressions.extend([
                fns.count(fns.col(name)).alias("{}:count".format(name)),
                fns.mean(fns.col(name)).alias("{}:mean".format(name)),
                fns.stddev_samp(fns.col(name)).alias("{}:stddev".format(name)),
                fns.min(fns.col(name)).alias("{}:min".format(name)),
                fns.max(fns.col(name)).alias("{}:max".format(name)),
            ])
        summary = AbaroGroupedData(self, []).agg(*expressions).collect()
        record = summary[0] if summary else None
        fields = [AbaroField("summary", AbaroStringType(), True)] + [
            AbaroField(name, AbaroStringType(), True) for name in names
        ]
        schema = AbaroSchema(fields)
        if record is None:
            return AbaroDataFrame(self._session, AbaroLocalRelation(schema, []))
        values = record.asDict()
        rows = []
        for metric in ("count", "mean", "stddev", "min", "max"):
            row = [metric]
            for name in names:
                row.append(_describe_value(values.get("{}:{}".format(name, metric))))
            rows.append(tuple(row))
        return AbaroDataFrame(self._session, AbaroLocalRelation(schema, rows))

    def explain(self, extended: bool = False) -> None:
        print("== Physical execution lineage ==")
        executed = self._execute()
        for line in executed.rdd._describe():
            print(line)
        print("== Optimized logical plan ==")
        print(self._optimized_plan().treeString())
        if extended:
            print("== Analyzed logical plan ==")
            print(self._analyzed_plan().treeString())

    def __repr__(self) -> str:
        try:
            return "AbaroDataFrame[{}]".format(
                ", ".join("{}: {}".format(field.name, field.type._simpleString()) for field in self.schema.fields)
            )
        except AbaroError:
            return "AbaroDataFrame[unresolved]"

    def __getitem__(self, item):
        if isinstance(item, str):
            attribute = AbaroUnresolvedAttribute(item)
            attribute.sourceId = self._source_id
            return AbaroColumn(attribute)
        if isinstance(item, int):
            attribute = AbaroUnresolvedAttribute(self.columns[item])
            attribute.sourceId = self._source_id
            return AbaroColumn(attribute)
        raise AbaroTypeError("DataFrame subscript supports column names and indexes")

    def __getattr__(self, name: str):
        if name.startswith("_"):
            raise AttributeError(name)
        try:
            schema = object.__getattribute__(self, "_analyzed_plan")().schema
        except AbaroError:
            raise AttributeError(name)
        if name in schema.fieldNames():
            attribute = AbaroUnresolvedAttribute(name)
            attribute.sourceId = self._source_id
            return AbaroColumn(attribute)
        raise AttributeError("AbaroDataFrame has no column {}; available: {}".format(
            name, schema.fieldNames()))


def _copy_logical_plan(plan: AbaroLogicalPlan) -> AbaroLogicalPlan:
    clone = copy.copy(plan)
    if isinstance(plan, AbaroJoin):
        clone.left = _copy_logical_plan(plan.left)
        clone.right = _copy_logical_plan(plan.right)
        return clone
    if isinstance(plan, AbaroUnion):
        clone.plans = [_copy_logical_plan(child) for child in plan.plans]
        return clone
    children = plan.children()
    if children:
        clone.child = _copy_logical_plan(children[0])
    return clone


def _format_cell(value, truncate: bool) -> str:
    if value is None:
        return "NULL"
    text = _value_to_string(value) if not isinstance(value, str) else value
    if truncate and len(text) > 40:
        return text[:37] + "..."
    return text


def _normalize_join_kind(how: str) -> str:
    mapping = {
        "inner": "inner", "inner_join": "inner",
        "left": "left", "left_outer": "left", "leftouter": "left",
        "right": "right", "right_outer": "right", "rightouter": "right",
        "full": "full", "full_outer": "full", "fullouter": "full", "outer": "full",
        "cross": "cross",
        "left_semi": "left_semi", "semi": "left_semi", "leftsemi": "left_semi",
        "left_anti": "left_anti", "anti": "left_anti", "leftanti": "left_anti",
    }
    key = str(how).strip().lower().replace(" ", "_")
    if key not in mapping:
        raise AbaroAnalysisError(
            "unsupported join type {}; supported: {}".format(how, ", ".join(sorted(set(mapping.values()))))
        )
    return mapping[key]


class AbaroGroupedData:
    def __init__(self, dataframe: AbaroDataFrame, group_exprs: list):
        self._df = dataframe
        self._groupExprs = list(group_exprs)

    def agg(self, *exprs) -> AbaroDataFrame:
        if len(exprs) == 1 and isinstance(exprs[0], dict):
            spec = exprs[0]
            columns = []
            for name, function in spec.items():
                columns.append(AbaroColumn(AbaroFunctionCall(str(function), [
                    AbaroUnresolvedAttribute(name)
                ])))
            exprs = tuple(columns)
        if not exprs:
            raise AbaroError("agg requires at least one aggregate expression")
        items = []
        for position, expr in enumerate(self._groupExprs):
            name = expr.name if isinstance(expr, AbaroUnresolvedAttribute) else "k{}".format(position)
            items.append((name, expr))
        for position, col in enumerate(exprs):
            if isinstance(col, AbaroColumn):
                expr = col.expr
            elif isinstance(col, AbaroExpression):
                expr = col
            else:
                raise AbaroTypeError("agg expects AbaroColumn expressions, got {}".format(_type_name(col)))
            name = None
            if isinstance(expr, AbaroAlias):
                name = expr.name
                expr = expr.child
            items.append((name, expr))
        plan = AbaroAggregate(self._groupExprs, items, self._df._plan)
        return AbaroDataFrame(self._df._session, plan)

    def count(self) -> AbaroDataFrame:
        return self.agg(AbaroColumn(AbaroFunctionCall("count", [], is_star=True)))

    def sum(self, *cols) -> AbaroDataFrame:
        return self._simple_agg("sum", cols)

    def avg(self, *cols) -> AbaroDataFrame:
        return self._simple_agg("avg", cols)

    def mean(self, *cols) -> AbaroDataFrame:
        return self._simple_agg("avg", cols)

    def min(self, *cols) -> AbaroDataFrame:
        return self._simple_agg("min", cols)

    def max(self, *cols) -> AbaroDataFrame:
        return self._simple_agg("max", cols)

    def _simple_agg(self, function: str, cols) -> AbaroDataFrame:
        names = list(cols) if cols else self._df.columns
        expressions = [
            AbaroColumn(AbaroFunctionCall(function, [AbaroUnresolvedAttribute(name)]))
            for name in names
        ]
        return self.agg(*expressions)


class AbaroDataFrameNaFunctions:
    def __init__(self, dataframe: AbaroDataFrame):
        self._df = dataframe

    def drop(self, how: str = "any", subset=None) -> AbaroDataFrame:
        if isinstance(subset, str):
            subset = [subset]
        names = list(subset) if subset is not None else None
        if isinstance(how, int):
            how = "any" if how == 0 else "all"
        if names is None:
            names = self._df.columns
        conditions = []
        for name in names:
            conditions.append(AbaroColumn(AbaroIsNotNull(AbaroUnresolvedAttribute(name))))
        if how == "any":
            condition = conditions[0]
            for extra in conditions[1:]:
                condition = condition & extra
        elif how == "all":
            condition = conditions[0]
            for extra in conditions[1:]:
                condition = condition | extra
        else:
            raise AbaroError("drop expects 'any' or 'all', got {!r}".format(how))
        return self._df.filter(condition)

    def fill(self, value, subset=None) -> AbaroDataFrame:
        if isinstance(subset, str):
            subset = [subset]
        names = list(subset) if subset is not None else None
        schema = self._df.schema
        replacements = {}
        value_map = value if isinstance(value, dict) else None
        if value_map is not None and names is not None:
            value_map = {name: value_map[name] for name in names if name in value_map}
            names = [name for name in names if name in value_map]
        for field in schema.fields:
            if names is not None and field.name not in names:
                continue
            if value_map is not None:
                if field.name not in value_map:
                    continue
                field_value = value_map[field.name]
            else:
                field_value = value
            if field_value is None:
                continue
            if isinstance(field_value, str) and isinstance(field.type, AbaroStringType):
                replacements[field.name] = field_value
            elif isinstance(field_value, bool) and isinstance(field.type, AbaroBooleanType):
                replacements[field.name] = field_value
            elif isinstance(field_value, (int, float)) and not isinstance(field_value, bool) \
                    and _is_numeric_type(field.type):
                replacements[field.name] = field_value
        if not replacements:
            return self._df
        branches = []
        for name, replacement in replacements.items():
            branches.append((
                AbaroIsNull(AbaroUnresolvedAttribute(name)), AbaroLiteral(replacement)
            ))
        items = []
        for field in schema.fields:
            if field.name in replacements:
                items.append((field.name, AbaroCaseWhen(
                    [(AbaroIsNull(AbaroUnresolvedAttribute(field.name)),
                      AbaroLiteral(replacements[field.name]))],
                    AbaroUnresolvedAttribute(field.name),
                )))
            else:
                items.append((field.name, AbaroUnresolvedAttribute(field.name)))
        return AbaroDataFrame(self._df._session, AbaroProject(items, self._df._plan))

    def fillna(self, value, subset=None) -> AbaroDataFrame:
        return self.fill(value, subset)

    def dropna(self, how: str = "any", subset=None) -> AbaroDataFrame:
        return self.drop(how, subset)


class AbaroCatalog:
    def __init__(self, session):
        self._session = session
        self._views: dict = {}

    def createOrReplaceTempView(self, name: str, dataframe) -> None:
        if not isinstance(dataframe, AbaroDataFrame):
            raise AbaroTypeError("createOrReplaceTempView expects an AbaroDataFrame")
        self._views[name] = dataframe

    def dropTempView(self, name: str) -> bool:
        return self._views.pop(name, None) is not None

    def tableExists(self, name: str) -> bool:
        return name in self._views

    def listTables(self) -> list:
        return [{"tableName": name, "isTemporary": True} for name in sorted(self._views)]

    def table(self, name: str) -> AbaroDataFrame:
        dataframe = self._views.get(name)
        if dataframe is None:
            raise AbaroAnalysisError("table or view '{}' is not registered in the catalog".format(name))
        return AbaroDataFrame(
            self._session, AbaroSubqueryAlias(dataframe._plan, name)
        )

    def clear(self) -> None:
        self._views.clear()


class AbaroUDFRegistration:
    def __init__(self, session):
        self._session = session
        self._functions: dict = {}

    def register(self, name: str, function, returnType=None):
        if not callable(function):
            raise AbaroTypeError("register expects a callable for user defined function {}".format(name))
        resolved_type = returnType
        if isinstance(resolved_type, str):
            resolved_type = _type_from_sql_name(resolved_type)
        self._functions[name.lower()] = {
            "function": function, "returnType": resolved_type, "argCount": None,
        }

        def udf_column(*columns):
            args = [column.expr if isinstance(column, AbaroColumn) else AbaroLiteral(column)
                    for column in columns]
            data_type = self._probe_return_type(name, args)
            return AbaroColumn(AbaroUserFunction(name.lower(), function, args, data_type))

        return udf_column

    def _probe_return_type(self, name: str, args: list) -> AbaroType:
        entry = self._functions.get(name.lower())
        if entry is None:
            return AbaroNullType()
        declared = entry.get("returnType")
        if declared is not None:
            return declared
        try:
            probe = entry["function"](*([None] * len(args)))
            return _literal_type(probe)
        except Exception:
            return AbaroNullType()

    def listFunctions(self) -> list:
        return sorted(self._functions.keys())

    def clear(self) -> None:
        self._functions.clear()


class AbaroSQLContext:
    def __init__(self, session=None):
        if session is None:
            session = AbaroSession.getActiveSession()
            if session is None:
                raise AbaroSessionError("AbaroSQLContext requires an active AbaroSession")
        self._session = session

    @classmethod
    def getOrCreate(cls, session=None) -> "AbaroSQLContext":
        return cls(session)

    def sql(self, sqlText: str) -> AbaroDataFrame:
        return _execute_sql(self._session, sqlText)

    def createDataFrame(self, data, schema=None) -> AbaroDataFrame:
        return self._session.createDataFrame(data, schema)

    def range(self, start, end=None, step: int = 1, numPartitions=None) -> AbaroDataFrame:
        return self._session.range(start, end, step, numPartitions)

    def table(self, name: str) -> AbaroDataFrame:
        return self._session.table(name)

    def read(self) -> AbaroReader:
        return self._session.read

    @property
    def catalogs(self):
        return self._session.catalog


def _describe_value(value) -> str:
    if value is None:
        return None
    if isinstance(value, float):
        return repr(round(value, 12))
    return str(value)

def _qualify_join_condition(expr, left_df_id: int, right_df_id: int, left_alias: str,
                            right_alias: str) -> None:
    if expr is None:
        return
    stack = [expr]
    while stack:
        node = stack.pop()
        if isinstance(node, AbaroUnresolvedAttribute):
            source = getattr(node, "sourceId", None)
            if source == left_df_id and node.qualifier is None:
                node.qualifier = left_alias
            elif source == right_df_id and node.qualifier is None:
                node.qualifier = right_alias
            continue
        stack.extend(node.children())
_SQL_KEYWORDS = {
    "SELECT", "FROM", "WHERE", "GROUP", "BY", "HAVING", "ORDER", "LIMIT", "OFFSET", "AS",
    "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "OUTER", "CROSS", "SEMI", "ANTI", "ON", "USING",
    "AND", "OR", "NOT", "IN", "BETWEEN", "LIKE", "ILIKE", "RLIKE", "IS", "NULL", "TRUE", "FALSE",
    "DISTINCT", "ALL", "CASE", "WHEN", "THEN", "ELSE", "END", "CAST", "ASC", "DESC", "NULLS",
    "FIRST", "LAST", "UNION", "INTERSECT", "EXCEPT", "CREATE", "REPLACE", "TEMP", "TEMPORARY",
    "VIEW", "DROP", "SHOW", "TABLES", "TABLE", "DESCRIBE", "EXPLAIN", "ESCAPE", "EXISTS",
    "DIV", "IF", "OVER", "PARTITION", "VALUES",
}

_SQL_OPERATORS = ("<=>", "<>", "!=", "<=", ">=", "||", "=", "<", ">", "+", "-", "*", "/", "%",
                  "(", ")", ",", ".", ";")

_TOKEN_IDENT = "IDENT"
_TOKEN_KEYWORD = "KEYWORD"
_TOKEN_STRING = "STRING"
_TOKEN_INT = "INT"
_TOKEN_FLOAT = "FLOAT"
_TOKEN_OP = "OP"
_TOKEN_EOF = "EOF"


class _SqlToken:
    __slots__ = ("kind", "value", "position")

    def __init__(self, kind, value, position: int):
        self.kind = kind
        self.value = value
        self.position = position

    def __repr__(self) -> str:
        return "Token({}={!r})".format(self.kind, self.value)


class _SqlLexer:
    def __init__(self, text: str):
        self._text = text
        self._pos = 0
        self._length = len(text)

    def tokens(self) -> list:
        result = []
        while True:
            token = self._next_token()
            result.append(token)
            if token.kind == _TOKEN_EOF:
                return result

    def _next_token(self) -> _SqlToken:
        self._skip_whitespace_and_comments()
        if self._pos >= self._length:
            return _SqlToken(_TOKEN_EOF, None, self._pos)
        char = self._text[self._pos]
        if char == "'":
            return self._read_string()
        if char == '"' or char == "`":
            return self._read_quoted_identifier(char)
        if char.isdigit() or (char == "." and self._pos + 1 < self._length and
                              self._text[self._pos + 1].isdigit()):
            return self._read_number()
        if char.isalpha() or char == "_":
            return self._read_identifier()
        for operator in _SQL_OPERATORS:
            if self._text.startswith(operator, self._pos):
                self._pos += len(operator)
                return _SqlToken(_TOKEN_OP, operator, self._pos - len(operator))
        raise AbaroParseError(
            "unexpected character {!r} at position {} in SQL text".format(char, self._pos)
        )

    def _skip_whitespace_and_comments(self) -> None:
        while self._pos < self._length:
            char = self._text[self._pos]
            if char in " \t\r\n":
                self._pos += 1
                continue
            if self._text.startswith("--", self._pos):
                while self._pos < self._length and self._text[self._pos] != "\n":
                    self._pos += 1
                continue
            if self._text.startswith("/*", self._pos):
                closing = self._text.find("*/", self._pos + 2)
                if closing < 0:
                    raise AbaroParseError("unterminated block comment in SQL text")
                self._pos = closing + 2
                continue
            return

    def _read_string(self) -> _SqlToken:
        start = self._pos
        self._pos += 1
        chunks = []
        while True:
            if self._pos >= self._length:
                raise AbaroParseError("unterminated string literal starting at {}".format(start))
            char = self._text[self._pos]
            if char == "'":
                if self._pos + 1 < self._length and self._text[self._pos + 1] == "'":
                    chunks.append("'")
                    self._pos += 2
                    continue
                self._pos += 1
                return _SqlToken(_TOKEN_STRING, "".join(chunks), start)
            chunks.append(char)
            self._pos += 1

    def _read_quoted_identifier(self, quote: str) -> _SqlToken:
        start = self._pos
        self._pos += 1
        chunks = []
        while True:
            if self._pos >= self._length:
                raise AbaroParseError(
                    "unterminated quoted identifier starting at {}".format(start)
                )
            char = self._text[self._pos]
            if char == quote:
                self._pos += 1
                return _SqlToken(_TOKEN_IDENT, "".join(chunks), start)
            chunks.append(char)
            self._pos += 1

    def _read_number(self) -> _SqlToken:
        start = self._pos
        seen_dot = False
        seen_exponent = False
        while self._pos < self._length:
            char = self._text[self._pos]
            if char.isdigit():
                self._pos += 1
                continue
            if char == "." and not seen_dot and not seen_exponent:
                seen_dot = True
                self._pos += 1
                continue
            if char in "eE" and not seen_exponent and self._pos > start:
                if self._pos + 1 < self._length and (self._text[self._pos + 1].isdigit() or
                                                     (self._text[self._pos + 1] in "+-" and
                                                      self._pos + 2 < self._length and
                                                      self._text[self._pos + 2].isdigit())):
                    seen_exponent = True
                    self._pos += 2 if self._text[self._pos + 1] in "+-" else 1
                    continue
                break
            break
        raw = self._text[start:self._pos]
        if seen_dot or seen_exponent:
            return _SqlToken(_TOKEN_FLOAT, float(raw), start)
        return _SqlToken(_TOKEN_INT, int(raw), start)

    def _read_identifier(self) -> _SqlToken:
        start = self._pos
        while self._pos < self._length:
            char = self._text[self._pos]
            if char.isalnum() or char == "_":
                self._pos += 1
                continue
            break
        raw = self._text[start:self._pos]
        upper = raw.upper()
        if upper in _SQL_KEYWORDS:
            return _SqlToken(_TOKEN_KEYWORD, upper, start)
        return _SqlToken(_TOKEN_IDENT, raw, start)


def _tokenize_sql(text: str) -> list:
    return _SqlLexer(text).tokens()
class _SqlParser:
    def __init__(self, text: str):
        self._tokens = _tokenize_sql(text)
        self._pos = 0
        self._text = text

    def _peek(self, offset: int = 0) -> _SqlToken:
        index = min(self._pos + offset, len(self._tokens) - 1)
        return self._tokens[index]

    def _next(self) -> _SqlToken:
        token = self._peek()
        if self._pos < len(self._tokens) - 1:
            self._pos += 1
        return token

    def _at_keyword(self, *keywords: str) -> bool:
        token = self._peek()
        return token.kind == _TOKEN_KEYWORD and token.value in keywords

    def _at_op(self, *ops: str) -> bool:
        token = self._peek()
        return token.kind == _TOKEN_OP and token.value in ops

    def _eat_keyword(self, keyword: str) -> bool:
        if self._at_keyword(keyword):
            self._next()
            return True
        return False

    def _expect_keyword(self, keyword: str) -> None:
        if not self._eat_keyword(keyword):
            raise AbaroParseError(
                "expected keyword {} at position {} in {}".format(
                    keyword, self._peek().position, self._describe_context()
                )
            )

    def _eat_op(self, op: str) -> bool:
        if self._at_op(op):
            self._next()
            return True
        return False

    def _expect_op(self, op: str) -> None:
        if not self._eat_op(op):
            raise AbaroParseError(
                "expected {!r} at position {} in {}".format(
                    op, self._peek().position, self._describe_context()
                )
            )

    def _describe_context(self) -> str:
        token = self._peek()
        return "SQL statement near {!r}".format(
            self._text[max(0, token.position - 20):token.position + 20]
        )

    def _expect_identifier(self) -> str:
        token = self._peek()
        if token.kind != _TOKEN_IDENT:
            raise AbaroParseError(
                "expected an identifier at position {}; got {}".format(
                    token.position, token.value if token.value is not None else "end of input"
                )
            )
        self._next()
        return token.value

    def _expect_int(self) -> int:
        token = self._peek()
        if token.kind != _TOKEN_INT:
            raise AbaroParseError(
                "expected an integer literal at position {}".format(token.position)
            )
        self._next()
        return token.value

    def parse_statement(self) -> dict:
        statement = self._parse_statement_inner()
        self._eat_op(";")
        if self._peek().kind != _TOKEN_EOF:
            raise AbaroParseError(
                "unexpected trailing input at position {} in {}".format(
                    self._peek().position, self._describe_context()
                )
            )
        return statement

    def _parse_statement_inner(self) -> dict:
        if self._at_keyword("SELECT", "WITH"):
            return self._parse_set_operation()
        if self._at_keyword("CREATE"):
            return self._parse_create_view()
        if self._at_keyword("DROP"):
            return self._parse_drop_view()
        if self._at_keyword("SHOW"):
            return self._parse_show()
        if self._at_keyword("DESCRIBE", "DESC"):
            return self._parse_describe()
        if self._at_keyword("EXPLAIN"):
            return self._parse_explain()
        raise AbaroParseError(
            "expected SELECT, CREATE, DROP, SHOW, DESCRIBE or EXPLAIN at position {}".format(
                self._peek().position
            )
        )

    def _parse_set_operation(self) -> dict:
        left = self._parse_set_term()
        while self._at_keyword("UNION", "EXCEPT"):
            operator = self._next().value
            is_all = self._eat_keyword("ALL")
            if operator == "UNION" and self._at_keyword("DISTINCT"):
                self._next()
                is_all = False
            right = self._parse_set_term()
            if operator == "UNION":
                operation = "union_all" if is_all else "union"
            else:
                operation = "except_all" if is_all else "except"
            left = {"type": "setop", "op": operation, "left": left, "right": right,
                    "orderBy": [], "limit": None, "offset": None}
        if self._at_keyword("ORDER"):
            self._next()
            self._expect_keyword("BY")
            left["orderBy"] = [self._parse_order_item()]
            while self._eat_op(","):
                left["orderBy"].append(self._parse_order_item())
        if self._eat_keyword("LIMIT"):
            left["limit"] = self._expect_int()
        if self._eat_keyword("OFFSET"):
            left["offset"] = self._expect_int()
        return left

    def _parse_set_term(self) -> dict:
        left = self._parse_select_primary()
        while self._at_keyword("INTERSECT"):
            self._next()
            is_all = self._eat_keyword("ALL")
            right = self._parse_select_primary()
            left = {"type": "setop", "op": "intersect_all" if is_all else "intersect",
                    "left": left, "right": right,
                    "orderBy": [], "limit": None, "offset": None}
        return left

    def _parse_select_primary(self) -> dict:
        self._expect_keyword("SELECT")
        distinct = False
        if self._eat_keyword("DISTINCT"):
            distinct = True
        elif self._eat_keyword("ALL"):
            distinct = False
        items = [self._parse_select_item()]
        while self._eat_op(","):
            items.append(self._parse_select_item())
        from_item = None
        if self._eat_keyword("FROM"):
            from_item = self._parse_from_item()
        where = None
        if self._eat_keyword("WHERE"):
            where = self._parse_expression()
        group_by = []
        if self._at_keyword("GROUP"):
            self._next()
            self._expect_keyword("BY")
            group_by.append(self._parse_expression())
            while self._eat_op(","):
                group_by.append(self._parse_expression())
        having = None
        if self._eat_keyword("HAVING"):
            having = self._parse_expression()
        order_by = []
        return {
            "type": "select", "distinct": distinct, "items": items, "from": from_item,
            "where": where, "groupBy": group_by, "having": having, "orderBy": order_by,
            "limit": None, "offset": None,
        }

    def _parse_select_item(self) -> tuple:
        if self._at_op("*"):
            self._next()
            return (None, AbaroStar())
        if self._peek().kind == _TOKEN_IDENT and self._peek(1).kind == _TOKEN_OP and \
                self._peek(1).value == "." and self._peek(2).kind == _TOKEN_OP and \
                self._peek(2).value == "*":
            qualifier = self._next().value
            self._next()
            self._next()
            return (None, AbaroStar(qualifier))
        expr = self._parse_expression()
        alias = None
        if self._eat_keyword("AS"):
            token = self._peek()
            if token.kind == _TOKEN_IDENT:
                alias = self._expect_identifier()
            elif token.kind == _TOKEN_STRING:
                alias = self._next().value
            else:
                raise AbaroParseError("expected alias name after AS at position {}".format(token.position))
        elif self._peek().kind == _TOKEN_IDENT:
            alias = self._next().value
        return (alias, expr)

    def _parse_from_item(self) -> dict:
        item = self._parse_from_primary()
        while True:
            if self._eat_op(","):
                right = self._parse_from_primary()
                item = {"type": "join", "kind": "cross", "left": item, "right": right, "on": None,
                        "using": None}
                continue
            join_kind = self._parse_join_kind()
            if join_kind is None:
                return item
            self._expect_keyword("JOIN")
            right = self._parse_from_primary()
            on = None
            using = None
            if self._eat_keyword("ON"):
                on = self._parse_expression()
            elif self._eat_keyword("USING"):
                self._expect_op("(")
                using = [self._expect_identifier()]
                while self._eat_op(","):
                    using.append(self._expect_identifier())
                self._expect_op(")")
            item = {"type": "join", "kind": join_kind, "left": item, "right": right,
                    "on": on, "using": using}

    def _parse_join_kind(self) -> str | None:
        if self._at_keyword("JOIN"):
            return "inner"
        if self._at_keyword("INNER"):
            self._next()
            return "inner"
        if self._at_keyword("CROSS"):
            self._next()
            return "cross"
        if self._at_keyword("LEFT"):
            self._next()
            if self._at_keyword("SEMI"):
                self._next()
                return "left_semi"
            if self._at_keyword("ANTI"):
                self._next()
                return "left_anti"
            self._eat_keyword("OUTER")
            return "left"
        if self._at_keyword("RIGHT"):
            self._next()
            self._eat_keyword("OUTER")
            return "right"
        if self._at_keyword("FULL"):
            self._next()
            self._eat_keyword("OUTER")
            return "full"
        return None

    def _parse_from_primary(self) -> dict:
        if self._at_op("("):
            self._next()
            if self._at_keyword("SELECT"):
                inner = self._parse_set_operation()
                self._expect_op(")")
                alias = self._parse_alias_optional()
                return {"type": "subquery", "select": inner, "alias": alias}
            inner = self._parse_from_item()
            self._expect_op(")")
            return inner
        name = self._expect_identifier()
        parts = [name]
        while self._at_op(".") and self._peek(1).kind == _TOKEN_IDENT:
            self._next()
            parts.append(self._expect_identifier())
        alias = self._parse_alias_optional()
        return {"type": "table", "name": ".".join(parts), "alias": alias}

    def _parse_alias_optional(self) -> str | None:
        if self._eat_keyword("AS"):
            return self._expect_identifier()
        if self._peek().kind == _TOKEN_IDENT and not self._at_keyword("ON", "WHERE", "GROUP",
                                                                      "ORDER", "LIMIT", "JOIN",
                                                                      "UNION", "HAVING", "OFFSET",
                                                                      "INTERSECT", "EXCEPT"):
            return self._next().value
        return None

    def _parse_order_item(self) -> AbaroSortOrder:
        expr = self._parse_expression()
        ascending = True
        if self._eat_keyword("ASC"):
            ascending = True
        elif self._eat_keyword("DESC"):
            ascending = False
        nulls_first = None
        if self._at_keyword("NULLS"):
            self._next()
            if self._eat_keyword("FIRST"):
                nulls_first = True
            elif self._eat_keyword("LAST"):
                nulls_first = False
            else:
                raise AbaroParseError("expected FIRST or LAST after NULLS")
        return AbaroSortOrder(expr, ascending, nulls_first)

    def _parse_create_view(self) -> dict:
        self._expect_keyword("CREATE")
        or_replace = False
        if self._at_keyword("OR"):
            self._next()
            self._expect_keyword("REPLACE")
            or_replace = True
        if self._at_keyword("TEMP", "TEMPORARY"):
            self._next()
        self._expect_keyword("VIEW")
        if_not_exists = False
        if self._at_keyword("IF"):
            self._next()
            self._expect_keyword("NOT")
            self._expect_keyword("EXISTS")
            if_not_exists = True
        name = self._expect_identifier()
        self._expect_keyword("AS")
        select = self._parse_set_operation()
        return {"type": "create_view", "name": name, "orReplace": or_replace,
                "ifNotExists": if_not_exists, "select": select}

    def _parse_drop_view(self) -> dict:
        self._expect_keyword("DROP")
        self._eat_keyword("TEMP")
        self._expect_keyword("VIEW")
        if_exists = False
        if self._at_keyword("IF"):
            self._next()
            self._expect_keyword("EXISTS")
            if_exists = True
        name = self._expect_identifier()
        return {"type": "drop_view", "name": name, "ifExists": if_exists}

    def _parse_show(self) -> dict:
        self._expect_keyword("SHOW")
        if self._eat_keyword("TABLES"):
            return {"type": "show_tables"}
        if self._eat_keyword("VIEWS"):
            return {"type": "show_tables"}
        raise AbaroParseError("expected TABLES or VIEWS after SHOW")

    def _parse_describe(self) -> dict:
        self._expect_keyword("DESCRIBE")
        self._eat_keyword("TABLE")
        name = self._expect_identifier()
        return {"type": "describe", "name": name}

    def _parse_explain(self) -> dict:
        self._expect_keyword("EXPLAIN")
        select = self._parse_statement_inner()
        return {"type": "explain", "select": select}

    def parse_expression_only(self) -> AbaroExpression:
        expr = self._parse_expression()
        if self._eat_keyword("AS"):
            token = self._peek()
            if token.kind == _TOKEN_IDENT:
                expr = AbaroAlias(expr, self._expect_identifier())
            elif token.kind == _TOKEN_STRING:
                self._next()
                expr = AbaroAlias(expr, token.value)
            else:
                raise AbaroParseError("expected alias name after AS at position {}".format(token.position))
        if self._peek().kind != _TOKEN_EOF:
            raise AbaroParseError(
                "unexpected token after expression at position {}".format(self._peek().position)
            )
        return expr

    def _parse_expression(self) -> AbaroExpression:
        return self._parse_or()

    def _parse_or(self) -> AbaroExpression:
        left = self._parse_and()
        while self._at_keyword("OR"):
            self._next()
            right = self._parse_and()
            left = AbaroOr(left, right)
        return left

    def _parse_and(self) -> AbaroExpression:
        left = self._parse_not()
        while self._at_keyword("AND"):
            self._next()
            right = self._parse_not()
            left = AbaroAnd(left, right)
        return left

    def _parse_not(self) -> AbaroExpression:
        if self._at_keyword("NOT"):
            self._next()
            return AbaroNot(self._parse_not())
        return self._parse_predicate()

    def _parse_predicate(self) -> AbaroExpression:
        left = self._parse_additive()
        while True:
            if self._at_op("=", "<>", "!=", "<", "<=", ">", ">=", "<=>"):
                operator = self._next().value
                right = self._parse_additive()
                left = AbaroComparison(operator, left, right)
                continue
            if self._at_keyword("IS"):
                self._next()
                negated = self._eat_keyword("NOT")
                if self._eat_keyword("NULL"):
                    left = AbaroIsNull(left) if not negated else AbaroIsNotNull(left)
                    continue
                if self._eat_keyword("TRUE"):
                    left = AbaroComparison("=" if not negated else "<>", left, AbaroLiteral(True))
                    continue
                if self._eat_keyword("FALSE"):
                    left = AbaroComparison("=" if not negated else "<>", left, AbaroLiteral(False))
                    continue
                if self._eat_keyword("DISTINCT"):
                    self._expect_keyword("FROM")
                    right = self._parse_additive()
                    left = AbaroComparison("<=>" if not negated else "<>", left, right)
                    continue
                raise AbaroParseError("expected NULL, TRUE, FALSE or DISTINCT FROM after IS")
            if self._at_keyword("NOT"):
                lookahead = self._peek(1)
                if lookahead.kind == _TOKEN_KEYWORD and lookahead.value in (
                        "IN", "BETWEEN", "LIKE", "RLIKE", "ILIKE"):
                    self._next()
                    left = self._parse_postfix_predicate(left, True)
                    continue
                break
            if self._at_keyword("IN", "BETWEEN", "LIKE", "RLIKE", "ILIKE"):
                left = self._parse_postfix_predicate(left, False)
                continue
            return left
        return left

    def _parse_postfix_predicate(self, left: AbaroExpression, negated: bool) -> AbaroExpression:
        keyword = self._next().value
        if keyword == "IN":
            self._expect_op("(")
            if self._at_keyword("SELECT"):
                subquery = self._parse_set_operation()
                self._expect_op(")")
                return AbaroSubqueryValue(subquery, "in" if not negated else "not_in", False, left)
            values = [self._parse_expression()]
            while self._eat_op(","):
                values.append(self._parse_expression())
            self._expect_op(")")
            return AbaroIn(left, values, negated)
        if keyword == "BETWEEN":
            low = self._parse_additive()
            self._expect_keyword("AND")
            high = self._parse_additive()
            return AbaroBetween(left, low, high, negated)
        if keyword in ("LIKE", "ILIKE"):
            token = self._peek()
            if token.kind != _TOKEN_STRING:
                raise AbaroParseError(
                    "LIKE pattern must be a string literal at position {}".format(token.position)
                )
            self._next()
            pattern = token.value
            if keyword == "ILIKE":
                pattern = pattern.lower()
                left = AbaroFunctionCall("lower", [left])
            escape = None
            if self._eat_keyword("ESCAPE"):
                escape_token = self._peek()
                if escape_token.kind != _TOKEN_STRING:
                    raise AbaroParseError("ESCAPE requires a single character literal")
                self._next()
                escape = escape_token.value[:1] or "\\"
            return AbaroLike(left, pattern, negated, escape)
        if keyword == "RLIKE":
            token = self._peek()
            if token.kind != _TOKEN_STRING:
                raise AbaroParseError("RLIKE pattern must be a string literal")
            self._next()
            return AbaroFunctionCall("rlike", [left, AbaroLiteral(token.value)])
        raise AbaroParseError("unsupported predicate keyword {}".format(keyword))

    def _parse_additive(self) -> AbaroExpression:
        left = self._parse_multiplicative()
        while self._at_op("+", "-", "||"):
            operator = self._next().value
            right = self._parse_multiplicative()
            if operator == "||":
                left = AbaroFunctionCall("concat", [left, right])
            else:
                left = AbaroBinaryArithmetic(operator, left, right)
        return left

    def _parse_multiplicative(self) -> AbaroExpression:
        left = self._parse_unary()
        while self._at_op("*", "/", "%") or self._at_keyword("DIV"):
            if self._at_keyword("DIV"):
                self._next()
                right = self._parse_unary()
                left = AbaroBinaryArithmetic("div", left, right)
                continue
            operator = self._next().value
            right = self._parse_unary()
            left = AbaroBinaryArithmetic(operator, left, right)
        return left

    def _parse_unary(self) -> AbaroExpression:
        if self._at_op("-"):
            self._next()
            return AbaroUnaryMinus(self._parse_unary())
        if self._at_op("+"):
            self._next()
            return self._parse_unary()
        return self._parse_primary()

    def _parse_primary(self) -> AbaroExpression:
        token = self._peek()
        if token.kind == _TOKEN_STRING:
            self._next()
            return AbaroLiteral(token.value)
        if token.kind == _TOKEN_INT:
            self._next()
            return AbaroLiteral(token.value)
        if token.kind == _TOKEN_FLOAT:
            self._next()
            return AbaroLiteral(token.value)
        if self._at_keyword("NULL"):
            self._next()
            return AbaroLiteral(None)
        if self._at_keyword("TRUE"):
            self._next()
            return AbaroLiteral(True)
        if self._at_keyword("FALSE"):
            self._next()
            return AbaroLiteral(False)
        if self._at_keyword("CASE"):
            return self._parse_case()
        if self._at_keyword("CAST"):
            return self._parse_cast()
        if self._at_keyword("EXISTS"):
            self._next()
            self._expect_op("(")
            subquery = self._parse_set_operation()
            self._expect_op(")")
            return AbaroSubqueryValue(subquery, "exists")
        if self._at_op("("):
            self._next()
            if self._at_keyword("SELECT"):
                subquery = self._parse_set_operation()
                self._expect_op(")")
                return AbaroSubqueryValue(subquery, "scalar")
            expr = self._parse_expression()
            self._expect_op(")")
            return expr
        if token.kind == _TOKEN_IDENT:
            return self._parse_identifier_expression()
        if token.kind == _TOKEN_KEYWORD and self._peek(1).kind == _TOKEN_OP and \
                self._peek(1).value == "(":
            self._next()
            return self._parse_function_call(token.value)
        raise AbaroParseError(
            "unexpected token {} at position {}".format(
                token.value if token.value is not None else token.kind, token.position
            )
        )

    def _parse_case(self) -> AbaroExpression:
        self._expect_keyword("CASE")
        operand = None
        if not self._at_keyword("WHEN"):
            operand = self._parse_expression()
        branches = []
        while self._eat_keyword("WHEN"):
            condition = self._parse_expression()
            self._expect_keyword("THEN")
            result = self._parse_expression()
            if operand is not None:
                condition = AbaroComparison("=", operand, condition)
            branches.append((condition, result))
        if not branches:
            raise AbaroParseError("CASE requires at least one WHEN branch")
        else_value = None
        if self._eat_keyword("ELSE"):
            else_value = self._parse_expression()
        self._expect_keyword("END")
        return AbaroCaseWhen(branches, else_value)

    def _parse_cast(self) -> AbaroExpression:
        self._expect_keyword("CAST")
        self._expect_op("(")
        expr = self._parse_expression()
        self._expect_keyword("AS")
        type_name = self._expect_identifier().lower()
        precision = scale = None
        if self._eat_op("("):
            precision = self._expect_int()
            if self._eat_op(","):
                scale = self._expect_int()
            self._expect_op(")")
        self._expect_op(")")
        return AbaroCast(expr, type_name, precision, scale)

    def _parse_identifier_expression(self) -> AbaroExpression:
        name = self._expect_identifier()
        if self._at_op("(") and not self._at_op(")") and self._pos < len(self._tokens):
            return self._parse_function_call(name)
        parts = [name]
        while self._at_op(".") and self._peek(1).kind == _TOKEN_IDENT:
            self._next()
            parts.append(self._expect_identifier())
        if len(parts) == 1:
            return AbaroUnresolvedAttribute(name)
        if len(parts) == 2:
            return AbaroUnresolvedAttribute(parts[1], qualifier=parts[0])
        return AbaroUnresolvedAttribute(parts[-1], qualifier=parts[0], path=parts[1:-1])

    def _parse_function_call(self, name: str) -> AbaroExpression:
        self._expect_op("(")
        if name.upper() == "COUNT" and self._at_op("*"):
            self._next()
            self._expect_op(")")
            return AbaroFunctionCall("count", [], is_star=True)
        distinct = False
        if self._eat_keyword("DISTINCT"):
            distinct = True
        args = []
        if not self._at_op(")"):
            args.append(self._parse_expression())
            while self._eat_op(","):
                args.append(self._parse_expression())
        self._expect_op(")")
        lowered = name.lower()
        return AbaroFunctionCall(lowered, args, distinct=distinct)


def _parse_sql_statement(text: str) -> dict:
    return _SqlParser(text).parse_statement()


def _parse_sql_expression(text: str) -> AbaroExpression:
    return _SqlParser(text).parse_expression_only()
def _execute_sql(session, sqlText: str):
    if not isinstance(sqlText, str) or not sqlText.strip():
        raise AbaroSQLError("sql() expects a non-empty SQL string")
    statement = _parse_sql_statement(sqlText)
    kind = statement["type"]
    if kind in ("select", "setop"):
        plan = _plan_query(session, statement, 0)
        return AbaroDataFrame(session, plan)
    if kind == "create_view":
        view_plan = _plan_query(session, statement["select"], 0)
        dataframe = AbaroDataFrame(session, view_plan)
        catalog = session.catalog
        name = statement["name"]
        if statement["ifNotExists"] and catalog.tableExists(name):
            return _empty_result(session)
        catalog.createOrReplaceTempView(name, dataframe)
        return _empty_result(session)
    if kind == "drop_view":
        dropped = session.catalog.dropTempView(statement["name"])
        if not dropped and not statement["ifExists"]:
            raise AbaroAnalysisError(
                "view {} does not exist in the catalog; registered views: {}".format(
                    statement["name"], session.catalog.listTables()
                )
            )
        return _empty_result(session)
    if kind == "show_tables":
        rows = [(entry["tableName"], entry["isTemporary"]) for entry in session.catalog.listTables()]
        schema = AbaroSchema([AbaroField("tableName", AbaroStringType(), True),
                              AbaroField("isTemporary", AbaroBooleanType(), True)])
        return AbaroDataFrame(session, AbaroLocalRelation(schema, rows))
    if kind == "describe":
        name = statement["name"]
        if not session.catalog.tableExists(name):
            raise AbaroAnalysisError(
                "table or view {} does not exist; registered: {}".format(
                    name, [entry["tableName"] for entry in session.catalog.listTables()]
                )
            )
        schema = session.catalog.table(name).schema
        rows = [(field.name, field.type._simpleString(), "") for field in schema.fields]
        result_schema = AbaroSchema([
            AbaroField("col_name", AbaroStringType(), True),
            AbaroField("data_type", AbaroStringType(), True),
            AbaroField("comment", AbaroStringType(), True),
        ])
        return AbaroDataFrame(session, AbaroLocalRelation(result_schema, rows))
    if kind == "explain":
        inner = statement["select"]
        if inner["type"] not in ("select", "setop"):
            raise AbaroSQLError("EXPLAIN supports SELECT statements only")
        dataframe = AbaroDataFrame(session, _plan_query(session, inner, 0))
        analyzed = dataframe._optimized_plan()
        text = analyzed.treeString()
        result_schema = AbaroSchema([AbaroField("plan", AbaroStringType(), True)])
        return AbaroDataFrame(session, AbaroLocalRelation(result_schema, [(text,)]))
    raise AbaroSQLError("unsupported SQL statement type {}".format(kind))


def _empty_result(session) -> AbaroDataFrame:
    schema = AbaroSchema([])
    return AbaroDataFrame(session, AbaroLocalRelation(schema, []))


def _plan_query(session, statement: dict, depth: int) -> AbaroLogicalPlan:
    if depth > 16:
        raise AbaroSQLError("SQL query nesting exceeds the supported depth of 16")
    if statement["type"] == "setop":
        left = _plan_query(session, statement["left"], depth + 1)
        right = _plan_query(session, statement["right"], depth + 1)
        operation = statement["op"]
        if operation == "union":
            plan = AbaroDistinct(AbaroUnion([left, right]))
        elif operation == "union_all":
            plan = AbaroUnion([left, right])
        elif operation == "intersect":
            plan = AbaroIntersect(left, right, False)
        elif operation == "intersect_all":
            plan = AbaroIntersect(left, right, True)
        elif operation == "except":
            plan = AbaroExcept(left, right, False)
        elif operation == "except_all":
            plan = AbaroExcept(left, right, True)
        else:
            raise AbaroSQLError("unsupported set operation {}".format(operation))
        if statement.get("orderBy"):
            plan = AbaroSort(statement["orderBy"], plan, True)
        if statement.get("offset") is not None:
            plan = AbaroOffset(statement["offset"], plan)
        if statement.get("limit") is not None:
            plan = AbaroLimit(statement["limit"], plan)
        return plan
    return _plan_select(session, statement, depth)


def _plan_select(session, statement: dict, depth: int) -> AbaroLogicalPlan:
    from_item = statement["from"]
    if from_item is None:
        child = AbaroLocalRelation(AbaroSchema([]), [()])
    else:
        child = _plan_from_item(session, from_item, depth)
    where = statement["where"]
    if where is not None:
        where = _resolve_subquery_values(where, session, depth)
        child = AbaroFilter(where, child)
    items = [(alias, _resolve_subquery_values(expr, session, depth))
             for alias, expr in statement["items"]]
    group_by = [_resolve_subquery_values(expr, session, depth) for expr in statement["groupBy"]]
    having = statement["having"]
    if having is not None:
        having = _resolve_subquery_values(having, session, depth)
    aggregates_present = group_by or any(_contains_aggregate_call(expr) for _, expr in items)
    if aggregates_present:
        resolved_items = items
        plan = AbaroAggregate(group_by, resolved_items, child)
        if having is not None:
            plan = AbaroFilter(having, plan)
    else:
        if having is not None:
            raise AbaroAnalysisError("HAVING requires GROUP BY or aggregate expressions")
        plan = AbaroProject(items, child)
    if statement["distinct"]:
        plan = AbaroDistinct(plan)
    if statement["orderBy"]:
        order_by = [_resolve_subquery_values(order, session, depth) for order in statement["orderBy"]]
        plan = AbaroSort(order_by, plan, True)
    if statement["offset"] is not None:
        plan = AbaroOffset(statement["offset"], plan)
    if statement["limit"] is not None:
        plan = AbaroLimit(statement["limit"], plan)
    return plan


def _plan_from_item(session, from_item: dict, depth: int) -> AbaroLogicalPlan:
    kind = from_item["type"]
    if kind == "table":
        name = from_item["name"]
        catalog = session.catalog
        if not catalog.tableExists(name):
            available = [entry["tableName"] for entry in catalog.listTables()]
            raise AbaroAnalysisError(
                "table or view '{}' is not registered in the catalog; available: {}".format(name, available)
            )
        dataframe = catalog.table(name)
        alias = from_item["alias"]
        if alias and alias != name:
            return AbaroSubqueryAlias(dataframe._plan, alias)
        return dataframe._plan
    if kind == "subquery":
        inner = _plan_query(session, from_item["select"], depth + 1)
        alias = from_item["alias"] or "subquery_{}".format(depth)
        return AbaroSubqueryAlias(inner, alias)
    if kind == "join":
        left = _plan_from_item(session, from_item["left"], depth)
        right = _plan_from_item(session, from_item["right"], depth)
        join_kind = from_item["kind"]
        if from_item["using"]:
            left_qualifier = _plan_qualifier(left)
            right_qualifier = _plan_qualifier(right)
            if left_qualifier is None:
                left_qualifier = "__abaro_left_{}".format(_uuid_hex()[:6])
                left = AbaroSubqueryAlias(left, left_qualifier)
            if right_qualifier is None:
                right_qualifier = "__abaro_right_{}".format(_uuid_hex()[:6])
                right = AbaroSubqueryAlias(right, right_qualifier)
            condition = None
            for column in from_item["using"]:
                equality = AbaroComparison(
                    "=", AbaroUnresolvedAttribute(column, qualifier=left_qualifier),
                    AbaroUnresolvedAttribute(column, qualifier=right_qualifier)
                )
                condition = equality if condition is None else AbaroAnd(condition, equality)
            return _plan_using_join(left, right, join_kind, condition, from_item["using"])
        condition = from_item["on"]
        if condition is not None:
            condition = _resolve_subquery_values(condition, session, depth)
        return AbaroJoin(left, right, join_kind, condition)
    raise AbaroSQLError("unsupported FROM item type {}".format(kind))


def _plan_using_join(left, right, join_kind: str, condition, using_columns: list) -> AbaroLogicalPlan:
    if join_kind in ("left_semi", "left_anti"):
        return AbaroJoin(left, right, join_kind, condition)
    left_schema = _plan_schema(left)
    right_schema = _plan_schema(right)
    using = list(using_columns)
    keep_right = [name for name in right_schema.fieldNames() if name not in using]
    join = AbaroJoin(left, right, join_kind, condition)
    left_qualifier = _plan_qualifier(left)
    right_qualifier = _plan_qualifier(right)
    items = []
    for name in left_schema.fieldNames():
        if name in using:
            items.append((name, AbaroCoalesce([
                AbaroUnresolvedAttribute(name, qualifier=left_qualifier),
                AbaroUnresolvedAttribute(name, qualifier=right_qualifier),
            ])))
        else:
            items.append((name, AbaroUnresolvedAttribute(name, qualifier=left_qualifier)))
    items.extend((name, AbaroUnresolvedAttribute(name, qualifier=right_qualifier))
                 for name in keep_right)
    return AbaroProject(items, join)


def _plan_schema(plan: AbaroLogicalPlan) -> AbaroSchema:
    return plan.schema


def _contains_aggregate_call(expr: AbaroExpression) -> bool:
    if isinstance(expr, AbaroFunctionCall):
        spec = _lookup_builtin(expr.name.lower())
        if spec is not None and spec["category"] == "aggregate":
            return True
    for child in expr.children():
        if _contains_aggregate_call(child):
            return True
    return False


def _resolve_subquery_values(expr: AbaroExpression, session, depth: int) -> AbaroExpression:
    if isinstance(expr, AbaroSubqueryValue):
        return _materialize_subquery(expr, session, depth)
    children = expr.children()
    if not children:
        return expr
    new_children = [_resolve_subquery_values(child, session, depth) for child in children]
    if isinstance(expr, AbaroFunctionCall):
        return AbaroFunctionCall(expr.name, new_children, expr.distinct, expr.isStar)
    return _rebuild_node(expr, new_children)


def _materialize_subquery(subquery: AbaroSubqueryValue, session, depth: int) -> AbaroExpression:
    plan = _plan_query(session, subquery.plan, depth + 1)
    dataframe = AbaroDataFrame(session, plan)
    kind = subquery.kind
    if kind == "exists":
        exists = dataframe.limit(1).count() > 0
        if subquery.negated:
            exists = not exists
        return AbaroLiteral(exists)
    if kind == "scalar":
        rows = dataframe.limit(2).collect()
        if len(rows) > 1:
            raise AbaroSQLError(
                "scalar subquery returned more than one row; scalar subqueries must yield a single value"
            )
        if not rows:
            return AbaroLiteral(None)
        if len(rows[0]) != 1:
            raise AbaroSQLError(
                "scalar subquery must select exactly one column, got {}".format(len(rows[0]))
            )
        return AbaroLiteral(rows[0][0])
    rows = dataframe.collect()
    values = [AbaroLiteral(row[0] if len(row) == 1 else tuple(row)) for row in rows]
    negated = kind == "not_in"
    if not values:
        return AbaroLiteral(bool(negated))
    return AbaroIn(subquery.operand, values, negated)
class AbaroStreamingQueryManager:
    def __init__(self, session):
        self._session = session
        self._queries: list = []
        self._default_context: "AbaroStreamingContext | None" = None
        self._lock = threading.Lock()

    def streamingContext(self, batchInterval=None) -> "AbaroStreamingContext":
        with self._lock:
            if self._default_context is None or self._default_context._stopped:
                interval = batchInterval or self._session.conf.getFloat("abaro.streaming.batchIntervalSeconds")
                self._default_context = AbaroStreamingContext(self._session, interval)
            return self._default_context

    @property
    def active(self) -> list:
        with self._lock:
            return [query for query in self._queries if query.isActive]

    def awaitAnyTermination(self, timeout: float | None = None) -> None:
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            with self._lock:
                queries = list(self._queries)
            if all(not query.isActive for query in queries):
                return
            if deadline is not None and time.monotonic() >= deadline:
                return
            time.sleep(0.1)

    def stop_all(self) -> None:
        with self._lock:
            queries = list(self._queries)
            context = self._default_context
            self._default_context = None
        for query in queries:
            query.stop(True)
        if context is not None:
            context.stop(True)

    def reset(self) -> None:
        with self._lock:
            self._queries.clear()
            self._default_context = None


class AbaroStreamingContext:
    def __init__(self, session, batchInterval):
        self._session = session
        self._interval = float(batchInterval)
        if self._interval <= 0:
            raise AbaroStreamingError("batch interval must be positive, got {}".format(batchInterval))
        self._sources: list = []
        self._sinks: list = []
        self._batch_cache: dict = {}
        self._stream_states: dict = {}
        self._state_batches: dict = {}
        self._state_fns: dict = {}
        self._query: AbaroStreamingQuery | None = None
        self._checkpoint_dir = self._session.conf.get("abaro.streaming.checkpointDir")
        self._checkpoint_interval = self._session.conf.getInt("abaro.streaming.checkpointIntervalBatches")
        self._next_batch_id = 0
        self._current_batch_id = 0
        self._dstream_counter = itertools.count(1)
        self._stopped = False
        self._started = False
        self._last_error: BaseException | None = None
        if self._checkpoint_dir:
            self._restore_checkpoint()

    @property
    def session(self):
        return self._session

    @property
    def batchInterval(self) -> float:
        return self._interval

    @property
    def state(self) -> str:
        if self._stopped:
            return "TERMINATED"
        if self._started:
            return "RUNNING" if self._query is not None and self._query.isActive else "TERMINATED"
        return "NOT_STARTED"

    def checkpoint(self, directory: str) -> None:
        if self._started:
            raise AbaroStreamingError("checkpoint() must be called before start()")
        self._checkpoint_dir = directory
        if directory and os.path.isdir(directory) and not getattr(self, "_restored_stateful", None):
            self._restore_checkpoint()

    def _next_dstream_id(self) -> int:
        return next(self._dstream_counter)

    def socketTextStream(self, host: str, port: int) -> "AbaroDStream":
        source = AbaroDStream(self, source=_SocketSource(host, port))
        self._sources.append(source)
        return source

    def textFileStream(self, directory: str) -> "AbaroDStream":
        source = AbaroDStream(self, source=_TextFileSource(directory))
        self._sources.append(source)
        return source

    def queueStream(self, batches, oneAtATime: bool = True) -> "AbaroDStream":
        source = AbaroDStream(self, source=_QueueSource(list(batches), oneAtATime))
        self._sources.append(source)
        return source

    def rateStream(self, rowsPerSecond: float) -> "AbaroDStream":
        source = AbaroDStream(self, source=_RateSource(float(rowsPerSecond)))
        self._sources.append(source)
        return source

    def start(self) -> "AbaroStreamingQuery":
        if self._started:
            raise AbaroStreamingError("streaming context has already been started")
        if not self._sinks:
            raise AbaroStreamingError(
                "no output operations registered; call foreachRDD or saveAsTextFiles on a DStream before start()"
            )
        self._started = True
        query = AbaroStreamingQuery(self)
        self._query = query
        manager = self._session._streams
        with manager._lock:
            manager._queries.append(query)
        query.start()
        return query

    def stop(self, stopGracefully: bool = True) -> None:
        if self._stopped:
            return
        self._stopped = True
        if self._query is not None:
            self._query.stop(stopGracefully)
        self._batch_cache.clear()
        self._stream_states.clear()

    def awaitTermination(self, timeout: float | None = None) -> None:
        if self._query is not None:
            self._query.awaitTermination(timeout)

    def awaitTerminationOrTimeout(self, timeout: float) -> None:
        self.awaitTermination(timeout)

    def _run_batch(self, batch_id: int) -> dict:
        started = _mono_ms()
        now = datetime.datetime.now()
        records = 0
        for source in self._sources:
            rdd = source._source.generate_batch(batch_id, now, self)
            self._batch_cache[(source._id, batch_id)] = rdd
            records += rdd.count()
        for sink_dstream, sink_fn in self._sinks:
            rdd = sink_dstream.compute(batch_id)
            if rdd is not None:
                result = sink_fn(rdd)
                if isinstance(result, AbaroDataFrame):
                    result.count()
                elif result is not None and not isinstance(result, AbaroRDD):
                    records += 0
        duration = _mono_ms() - started
        progress = {
            "batchId": batch_id, "batchTime": now.isoformat(), "durationMs": duration,
            "records": records, "sinks": len(self._sinks), "sources": len(self._sources),
        }
        self._prune_batch_cache(batch_id)
        if self._checkpoint_dir and batch_id % max(1, self._checkpoint_interval) == 0:
            self._write_checkpoint(batch_id)
        return progress

    def _prune_batch_cache(self, batch_id: int) -> None:
        max_remember = 0
        for dstream in [sink[0] for sink in self._sinks]:
            max_remember = max(max_remember, dstream._max_remembered_batches())
        keep_from = batch_id - max_remember - 1
        for key in [key for key in self._batch_cache if key[1] < keep_from]:
            rdd = self._batch_cache.pop(key)
            with contextlib.suppress(Exception):
                rdd.unpersist()

    def _write_checkpoint(self, batch_id: int) -> None:
        if not self._checkpoint_dir:
            return
        os.makedirs(self._checkpoint_dir, exist_ok=True)
        stateful_states = {}
        for dstream_id, state_rdd in self._stream_states.items():
            stateful_states[str(dstream_id)] = state_rdd.collect()
        source_states = {}
        for source in self._sources:
            state = source._source.checkpoint_state()
            if state is not None:
                source_states[str(source._id)] = state
        payload = {
            "version": __version__, "nextBatchId": batch_id + 1,
            "interval": self._interval, "stateful": stateful_states, "sources": source_states,
        }
        path = os.path.join(self._checkpoint_dir, "checkpoint-{:08d}.awck".format(batch_id))
        _atomic_write_bytes(path, zlib.compress(_WIRE.dumps(payload), 1))
        history = sorted(
            name for name in os.listdir(self._checkpoint_dir) if name.startswith("checkpoint-")
        )
        for stale in history[:-5]:
            with contextlib.suppress(OSError):
                os.unlink(os.path.join(self._checkpoint_dir, stale))

    def _restore_checkpoint(self) -> None:
        if not self._checkpoint_dir or not os.path.isdir(self._checkpoint_dir):
            return
        history = sorted(
            name for name in os.listdir(self._checkpoint_dir) if name.startswith("checkpoint-")
        )
        if not history:
            return
        path = os.path.join(self._checkpoint_dir, history[-1])
        try:
            payload = _WIRE.loads(zlib.decompress(_read_file_bytes(path)))
        except (OSError, zlib.error, AbaroSerializationError) as exc:
            raise AbaroStreamingError(
                "cannot restore checkpoint {}: {}".format(path, exc)
            ) from None
        self._next_batch_id = payload.get("nextBatchId", 0)
        self._restored_stateful = payload.get("stateful") or {}
        self._restored_sources = payload.get("sources") or {}

    def _apply_restored_state(self) -> None:
        restored_stateful = getattr(self, "_restored_stateful", None) or {}
        restored_sources = getattr(self, "_restored_sources", None) or {}
        for dstream_id, values in restored_stateful.items():
            self._stream_states[int(dstream_id)] = self._session.sparkContext.parallelize(values, 1)
        for source in self._sources:
            state = restored_sources.get(str(source._id))
            if state is not None:
                source._source.restore_state(state)


class _SourceBase:
    def generate_batch(self, batch_id: int, now, ssc) -> AbaroRDD:
        raise AbaroStreamingError("streaming source must implement generate_batch")

    def checkpoint_state(self):
        return None

    def restore_state(self, state) -> None:
        return


class _QueueSource(_SourceBase):
    def __init__(self, batches: list, one_at_a_time: bool):
        self._batches = batches
        self._one_at_a_time = one_at_a_time

    def generate_batch(self, batch_id: int, now, ssc) -> AbaroRDD:
        if not self._batches:
            return ssc._session.sparkContext.parallelize([], 1)
        if self._one_at_a_time:
            items = self._batches.pop(0)
            if isinstance(items, AbaroRDD):
                return items
            return ssc._session.sparkContext.parallelize(items, 1)
        items = []
        rdds = []
        for batch in self._batches:
            if isinstance(batch, AbaroRDD):
                rdds.append(batch)
            else:
                items.extend(batch)
        self._batches = []
        if rdds:
            if items:
                rdds.append(ssc._session.sparkContext.parallelize(items, 1))
            return ssc._session.sparkContext.union(rdds)
        return ssc._session.sparkContext.parallelize(items, 1)


class _RateSource(_SourceBase):
    def __init__(self, rows_per_second: float):
        self._rows_per_second = rows_per_second
        self._emitted = 0
        self._carry = 0.0

    def generate_batch(self, batch_id: int, now, ssc) -> AbaroRDD:
        target = self._rows_per_second * ssc._interval + self._carry
        count = int(target)
        self._carry = target - count
        rows = []
        for _ in range(count):
            rows.append((self._emitted, now))
            self._emitted += 1
        return ssc._session.sparkContext.parallelize(rows, 1)

    def checkpoint_state(self):
        return {"emitted": self._emitted}

    def restore_state(self, state) -> None:
        self._emitted = int(state.get("emitted", 0))


class _SocketSource(_SourceBase):
    def __init__(self, host: str, port: int):
        self._host = host
        self._port = port
        self._buffer = b""

    def generate_batch(self, batch_id: int, now, ssc) -> AbaroRDD:
        lines = self._drain()
        return ssc._session.sparkContext.parallelize(lines, 1)

    def _drain(self) -> list:
        lines = []
        try:
            sock = socket.create_connection((self._host, self._port), timeout=1.0)
        except OSError:
            if self._buffer:
                lines.extend(self._flush_buffer())
            return lines
        try:
            sock.settimeout(0.5)
            deadline = time.monotonic() + 0.8
            chunk = b""
            while time.monotonic() < deadline:
                try:
                    chunk = sock.recv(65536)
                except socket.timeout:
                    break
                except OSError:
                    break
                if not chunk:
                    break
                self._buffer += chunk
            lines.extend(self._flush_buffer())
        finally:
            with contextlib.suppress(OSError):
                sock.close()
        return lines

    def _flush_buffer(self) -> list:
        data = self._buffer
        self._buffer = b""
        if not data:
            return []
        text = data.decode("utf-8", "replace")
        if not text.endswith("\n"):
            cut = text.rfind("\n")
            if cut >= 0:
                self._buffer = text[cut + 1:].encode("utf-8", "replace")
                text = text[:cut + 1]
            else:
                self._buffer = data
                return []
        return [line for line in text.split("\n") if line != ""]


class _TextFileSource(_SourceBase):
    def __init__(self, directory: str):
        self._directory = directory
        self._processed: set = set()

    def generate_batch(self, batch_id: int, now, ssc) -> AbaroRDD:
        files = []
        if os.path.isdir(self._directory):
            for name in sorted(os.listdir(self._directory)):
                if name.startswith(".") or name.startswith("_"):
                    continue
                full = os.path.join(self._directory, name)
                if os.path.isfile(full) and full not in self._processed:
                    files.append(full)
                    self._processed.add(full)
        if not files:
            return ssc._session.sparkContext.parallelize([], 1)
        rdds = [ssc._session.sparkContext.textFile(path) for path in files]
        if len(rdds) == 1:
            return rdds[0]
        return ssc._session.sparkContext.union(rdds)

    def checkpoint_state(self):
        return {"processed": sorted(self._processed)}

    def restore_state(self, state) -> None:
        self._processed = set(state.get("processed", []))


class AbaroDStream:
    def __init__(self, ssc: AbaroStreamingContext, source=None, parent=None, transform=None,
                 name="DStream"):
        self._ssc = ssc
        self._id = ssc._next_dstream_id()
        self._source = source
        self._parent = parent
        self._transform = transform
        self._name = name
        self._remember = 0

    def compute(self, batch_id: int) -> AbaroRDD:
        if self._source is not None:
            cached = self._ssc._batch_cache.get((self._id, batch_id))
            if cached is None:
                return self._ssc._session.sparkContext.parallelize([], 1)
            return cached
        parent_rdd = self._parent.compute(batch_id)
        if parent_rdd is None:
            return self._ssc._session.sparkContext.parallelize([], 1)
        if self._transform is not None:
            return self._transform(parent_rdd, batch_id)
        return parent_rdd

    def _max_remembered_batches(self) -> int:
        parent_remember = self._parent._max_remembered_batches() if self._parent else 0
        return max(self._remember, parent_remember)

    def _derive(self, transform, name) -> "AbaroDStream":
        return AbaroDStream(self._ssc, parent=self, transform=transform, name=name)

    def map(self, f) -> "AbaroDStream":
        return self._derive(lambda rdd, batch_id: rdd.map(f), "Map")

    def flatMap(self, f) -> "AbaroDStream":
        return self._derive(lambda rdd, batch_id: rdd.flatMap(f), "FlatMap")

    def filter(self, f) -> "AbaroDStream":
        return self._derive(lambda rdd, batch_id: rdd.filter(f), "Filter")

    def mapPartitions(self, f) -> "AbaroDStream":
        return self._derive(lambda rdd, batch_id: rdd.mapPartitions(f), "MapPartitions")

    def mapValues(self, f) -> "AbaroDStream":
        return self._derive(lambda rdd, batch_id: rdd.mapValues(f), "MapValues")

    def flatMapValues(self, f) -> "AbaroDStream":
        return self._derive(lambda rdd, batch_id: rdd.flatMapValues(f), "FlatMapValues")

    def reduceByKey(self, op) -> "AbaroDStream":
        return self._derive(lambda rdd, batch_id: rdd.reduceByKey(op), "ReduceByKey")

    def groupByKey(self) -> "AbaroDStream":
        return self._derive(lambda rdd, batch_id: rdd.groupByKey(), "GroupByKey")

    def countByValue(self) -> "AbaroDStream":
        return self._derive(
            lambda rdd, batch_id: rdd.map(lambda x: (x, 1)).reduceByKey(lambda a, b: a + b),
            "CountByValue",
        )

    def count(self) -> "AbaroDStream":
        return self._derive(
            lambda rdd, batch_id: rdd.context.parallelize(
                [("count", rdd.count())], 1), "Count")

    def transform(self, rdd_fn) -> "AbaroDStream":
        return self._derive(lambda rdd, batch_id: rdd_fn(rdd), "Transform")

    def join(self, other: "AbaroDStream") -> "AbaroDStream":
        if other._ssc is not self._ssc:
            raise AbaroStreamingError("join requires DStreams from the same streaming context")

        def join_fn(rdd, batch_id):
            other_rdd = other.compute(batch_id)
            return rdd.join(other_rdd)

        return self._derive(join_fn, "Join")

    def window(self, windowDuration: float, slideDuration: float | None = None) -> "AbaroDStream":
        slide = slideDuration or self._ssc._interval
        window_batches = max(1, int(round(windowDuration / self._ssc._interval)))
        slide_batches = max(1, int(round(slide / self._ssc._interval)))
        if abs(window_batches * self._ssc._interval - windowDuration) > 1e-6:
            raise AbaroStreamingError(
                "window duration {} must be a multiple of the batch interval {}".format(
                    windowDuration, self._ssc._interval
                )
            )
        parent = self
        self._remember = max(self._remember, window_batches)
        context = self._ssc

        def window_fn(rdd, batch_id):
            if slide_batches > 1 and batch_id % slide_batches != 0:
                return context._session.sparkContext.parallelize([], 1)
            rdds = []
            for offset in range(window_batches):
                candidate = parent.compute(batch_id - offset)
                if candidate is not None:
                    rdds.append(candidate)
            if not rdds:
                return context._session.sparkContext.parallelize([], 1)
            if len(rdds) == 1:
                return rdds[0]
            return context._session.sparkContext.union(rdds)

        return self._derive(window_fn, "Window({}s)".format(windowDuration))

    def reduceByWindow(self, op, windowDuration: float, slideDuration: float | None = None) -> "AbaroDStream":
        context = self._ssc
        windowed = self.window(windowDuration, slideDuration)

        def reduce_window(rdd, batch_id):
            values = []
            for item in rdd.collect():
                values.append(item)
            if not values:
                return context._session.sparkContext.parallelize([], 1)
            result = values[0]
            for value in values[1:]:
                result = op(result, value)
            return context._session.sparkContext.parallelize([result], 1)

        return windowed._derive(reduce_window, "ReduceByWindow")

    def countByWindow(self, windowDuration: float, slideDuration: float | None = None) -> "AbaroDStream":
        return self.window(windowDuration, slideDuration).count()

    def updateStateByKey(self, update_fn, initial=None) -> "AbaroDStream":
        context = self._ssc
        dstream_id = self._next_state_id()

        def state_fn(rdd, batch_id):
            state_rdd = context._stream_states.get(dstream_id)
            if context._state_batches.get(dstream_id) == batch_id and state_rdd is not None:
                return state_rdd
            prev_state_rdd = state_rdd
            if state_rdd is None:
                if initial is not None:
                    state_rdd = context._session.sparkContext.parallelize(list(initial), 1)
                else:
                    state_rdd = context._session.sparkContext.parallelize([], 1)
            tagged = rdd.map(lambda kv: (kv[0], (1, kv[1]))).union(
                state_rdd.map(lambda kv: (kv[0], (0, kv[1])))
            )
            updated = tagged.groupByKey().map(
                lambda pair: (pair[0], _apply_state_update(update_fn, pair[1]))
            ).filter(lambda pair: pair[1] is not None)
            updated.persist()
            updated.count()
            if prev_state_rdd is not None:
                with contextlib.suppress(Exception):
                    prev_state_rdd.unpersist(blocking=False)
            context._stream_states[dstream_id] = updated
            context._state_batches[dstream_id] = batch_id
            return updated

        return self._derive(state_fn, "UpdateStateByKey")

    def _next_state_id(self) -> int:
        return next(self._ssc._dstream_counter)

    def toDF(self, schema=None) -> "AbaroDStream":
        session = self._ssc._session
        return self._derive(lambda rdd, batch_id: session.createDataFrame(rdd, schema), "ToDF")

    def foreachRDD(self, func) -> None:
        self._ssc._sinks.append((self, func))

    def saveAsTextFiles(self, prefix: str, suffix: str = "txt") -> None:
        context = self._ssc

        def save(rdd, batch_id=None):
            path = "{}-{:08d}.{}".format(prefix, batch_id if batch_id is not None else 0, suffix)
            os.makedirs(path, exist_ok=True)
            tag = _uuid_hex()[:8]

            def writer(idx, it):
                file_name = "part-{:05d}-{}.txt".format(idx, tag)
                full_path = os.path.join(path, file_name)
                with open(full_path, "w", encoding="utf-8") as handle:
                    for row in it:
                        handle.write(str(row))
                        handle.write("\n")
                return [1]

            rdd.mapPartitionsWithIndex(writer).count()
            return None

        def sink_fn(rdd):
            batch_id = context._current_batch_id
            save(rdd, batch_id)
            return None

        self._ssc._sinks.append((self, sink_fn))

    def pprint(self, num: int = 10) -> None:
        def show(rdd):
            for row in rdd.take(num):
                print(row)
            return None

        self.foreachRDD(show)


def _apply_state_update(update_fn, tagged_values):
    new_values = [value for side, value in tagged_values if side == 1]
    old_state = None
    has_old = False
    for side, value in tagged_values:
        if side == 0:
            old_state = value
            has_old = True
    try:
        return update_fn(new_values, old_state if has_old else None)
    except TypeError:
        return update_fn(new_values)


class AbaroStreamingQuery:
    def __init__(self, ssc: AbaroStreamingContext):
        self._ssc = ssc
        self._id = "query-{}".format(_uuid_hex()[:8])
        self._thread: threading.Thread | None = None
        self._stop_event = threading.Event()
        self._state = "NOT_STARTED"
        self._exception: BaseException | None = None
        self._progress: list = []
        self._failures = 0
        self._started_at = _now_ms()
        self._current_batch_id = 0

    @property
    def id(self) -> str:
        return self._id

    @property
    def name(self) -> str:
        return self._id

    @property
    def isActive(self) -> bool:
        return self._state == "RUNNING"

    @property
    def status(self) -> dict:
        return {
            "id": self._id, "state": self._state,
            "message": str(self._exception) if self._exception else "",
            "batches": len(self._progress),
            "startedAt": self._started_at,
        }

    @property
    def lastProgress(self) -> dict | None:
        return self._progress[-1] if self._progress else None

    @property
    def recentProgress(self) -> list:
        return list(self._progress[-20:])

    @property
    def exception(self) -> BaseException | None:
        return self._exception

    def start(self) -> None:
        if self._state != "NOT_STARTED":
            raise AbaroStreamingError("query has already been started")
        self._ssc._apply_restored_state()
        self._state = "RUNNING"
        self._thread = threading.Thread(target=self._run, name="abaro-streaming-{}".format(self._id),
                                         daemon=True)
        self._thread.start()

    def stop(self, graceful: bool = True) -> None:
        if self._state in ("TERMINATED", "NOT_STARTED"):
            if self._state == "NOT_STARTED":
                self._state = "TERMINATED"
            return
        self._stop_event.set()
        if self._thread is not None:
            if graceful:
                self._thread.join(self._ssc._session.conf.getFloat(
                    "abaro.streaming.gracefulStopTimeoutSeconds"))
            else:
                self._thread.join(2.0)
        self._state = "TERMINATED"

    def awaitTermination(self, timeout: float | None = None) -> None:
        deadline = None if timeout is None else time.monotonic() + timeout
        while self._state == "RUNNING":
            if deadline is not None and time.monotonic() >= deadline:
                return
            time.sleep(0.05)

    def _run(self) -> None:
        interval = self._ssc._interval
        max_failures = self._ssc._session.conf.getInt("abaro.streaming.maxBatchFailures")
        while not self._stop_event.is_set():
            target = time.monotonic() + interval
            while time.monotonic() < target and not self._stop_event.is_set():
                time.sleep(min(0.05, max(0.001, target - time.monotonic())))
            if self._stop_event.is_set():
                break
            batch_id = self._ssc._next_batch_id
            self._current_batch_id = batch_id
            self._ssc._current_batch_id = batch_id
            self._ssc._next_batch_id = batch_id + 1
            try:
                progress = self._ssc._run_batch(batch_id)
                self._progress.append(progress)
                self._failures = 0
            except BaseException as exc:
                self._failures += 1
                self._exception = exc
                _ABARO_LOG.error("streaming batch %s failed: %s", batch_id, exc)
                if self._failures >= max_failures:
                    self._state = "FAILED"
                    return
        self._state = "TERMINATED"


class AbaroStreamReader:
    def __init__(self, session):
        self._session = session
        self._interval = None
        self._checkpoint_dir = None

    def batchInterval(self, seconds: float) -> "AbaroStreamReader":
        self._interval = float(seconds)
        return self

    def option(self, key, value) -> "AbaroStreamReader":
        if str(key).lower() in ("batchinterval", "interval"):
            self._interval = float(value)
        if str(key).lower() == "checkpointdir":
            self._checkpoint_dir = str(value)
        return self

    def _context(self) -> AbaroStreamingContext:
        context = self._session._streams.streamingContext(self._interval)
        if self._checkpoint_dir:
            context.checkpoint(self._checkpoint_dir)
        return context

    def rate(self, rowsPerSecond: float) -> "AbaroDStream":
        return self._context().rateStream(rowsPerSecond)

    def socket(self, host: str, port: int) -> "AbaroDStream":
        return self._context().socketTextStream(host, port)

    def text(self, directory: str) -> "AbaroDStream":
        return self._context().textFileStream(directory)

    def queue(self, batches) -> "AbaroDStream":
        return self._context().queueStream(batches)

    def load(self) -> "AbaroDStream":
        raise AbaroStreamingError(
            "readStream requires an explicit source: call .rate(), .socket(), .text() or .queue()"
        )
_CLI_EPILOG = """examples:
  python3 abaro.py coordinator --host 0.0.0.0 --port 7800 --token secret123
  python3 abaro.py worker --coordinator 127.0.0.1:7800 --token secret123 --cores 4
  python3 abaro.py status --host 127.0.0.1 --port 7800 --token secret123
  python3 abaro.py info

  local usage from Python:
    import abaro
    session = abaro.AbaroSession.builder.appName("demo").master("local[*]").getOrCreate()
    sc = session.sparkContext
    print(sc.parallelize([1, 2, 3]).map(lambda x: x * 2).collect())
    session.stop()

  cluster usage from Python:
    session = abaro.AbaroSession.builder.master("cluster://127.0.0.1:7800").config(
        "abaro.cluster.token", "secret123").getOrCreate()
"""


def _build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="abaro.py",
        description="Jaf Abaro {} - a distributed data processing platform in a single Python file".format(
            __version__
        ),
        epilog=_CLI_EPILOG,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--version", action="version", version="Jaf Abaro {}".format(__version__))
    subparsers = parser.add_subparsers(dest="command")

    coordinator = subparsers.add_parser(
        "coordinator", help="start a cluster coordinator (task broker and worker registry)"
    )
    coordinator.add_argument("--host", default="0.0.0.0", help="bind address (default 0.0.0.0)")
    coordinator.add_argument("--port", type=int, default=7800, help="listen port (default 7800)")
    coordinator.add_argument("--token", default="", help="shared secret for authentication")
    coordinator.add_argument("--no-auth", action="store_true", help="disable authentication (insecure)")
    coordinator.add_argument("--ssl-cert", default="", help="path to the TLS certificate")
    coordinator.add_argument("--ssl-key", default="", help="path to the TLS private key")
    coordinator.add_argument("--worker-timeout", type=float, default=30.0,
                             help="seconds without heartbeat before a worker is declared lost")

    worker = subparsers.add_parser("worker", help="start a worker node and register with a coordinator")
    worker.add_argument("--coordinator", required=True, help="coordinator address as host:port")
    worker.add_argument("--token", default="", help="shared secret for authentication")
    worker.add_argument("--id", default="", help="worker identifier (generated when omitted)")
    worker.add_argument("--cores", type=int, default=0, help="task slots (all CPU cores when 0)")
    worker.add_argument("--memory-mb", type=int, default=0, help="advertised memory in megabytes")
    worker.add_argument("--data-port", type=int, default=0, help="port for shuffle block fetches")
    worker.add_argument("--spill-dir", default="", help="directory for shuffle and cache blocks")
    worker.add_argument("--advertise-host", default="", help="address advertised to peers for data fetches")
    worker.add_argument("--execution", choices=["processes", "threads"], default="processes",
                        help="task execution engine inside the worker")
    worker.add_argument("--connect-timeout", type=float, default=60.0,
                        help="seconds to wait for the coordinator before exiting")

    status = subparsers.add_parser("status", help="print the cluster status reported by a coordinator")
    status.add_argument("--host", default="127.0.0.1", help="coordinator host")
    status.add_argument("--port", type=int, default=7800, help="coordinator port")
    status.add_argument("--token", default="", help="shared secret for authentication")
    status.add_argument("--timeout", type=float, default=10.0, help="request timeout in seconds")

    subparsers.add_parser("info", help="print local system information")
    subparsers.add_parser("version", help="print the Jaf Abaro version")
    return parser


def _cli_coordinator(args, conf: AbaroConf) -> int:
    conf.set("abaro.coordinator.host", args.host)
    conf.set("abaro.coordinator.port", args.port)
    if args.token:
        conf.set("abaro.cluster.token", args.token)
    if args.no_auth:
        conf.set("abaro.cluster.requireAuth", False)
    if args.worker_timeout:
        conf.set("abaro.coordinator.workerTimeoutSeconds", args.worker_timeout)
    coordinator = AbaroCoordinator(
        args.host, args.port, token=args.token, require_auth=not args.no_auth,
        conf=conf, ssl_cert=args.ssl_cert, ssl_key=args.ssl_key,
    )
    coordinator.start()
    stop_requested = threading.Event()

    def handle_signal(signum, frame):
        stop_requested.set()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)
    print("Jaf Abaro coordinator listening on {}:{} (auth {})".format(
        args.host, coordinator.address[1], "enabled" if not args.no_auth else "DISABLED"))
    while not stop_requested.is_set() and coordinator.running:
        time.sleep(0.2)
    print("coordinator shutting down")
    coordinator.stop(notify_workers=True)
    return 0


def _cli_worker(args, conf: AbaroConf) -> int:
    host, port = _parse_host_port(args.coordinator)
    if args.token:
        conf.set("abaro.cluster.token", args.token)
    if args.id:
        conf.set("abaro.worker.id", args.id)
    if args.cores:
        conf.set("abaro.worker.cores", args.cores)
    if args.memory_mb:
        conf.set("abaro.worker.memoryMB", args.memory_mb)
    if args.data_port:
        conf.set("abaro.worker.dataPort", args.data_port)
    if args.spill_dir:
        conf.set("abaro.worker.spillDir", args.spill_dir)
    if args.advertise_host:
        conf.set("abaro.cluster.advertiseHost", args.advertise_host)
    worker = AbaroWorker(
        (host, port), token=args.token, worker_id=args.id, cores=args.cores,
        memory_mb=args.memory_mb, data_port=args.data_port, spill_dir=args.spill_dir,
        advertise_host=args.advertise_host, conf=conf, task_execution=args.execution,
    )

    def handle_signal(signum, frame):
        worker.request_shutdown()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)
    print("Jaf Abaro worker {} connecting to {}:{} (data port {})".format(
        worker.workerId, host, port, worker.address[1]))
    code = worker.run(connect_timeout_seconds=args.connect_timeout)
    print("worker {} exited with code {}".format(worker.workerId, code))
    return code


def _cli_status(args, conf: AbaroConf) -> int:
    conn = _open_client_connection(
        (args.host, args.port), args.token, "client", info={"command": "status"},
        connect_timeout=args.timeout, ssl_ca=conf.get("abaro.cluster.sslCA"),
        max_message_bytes=conf.getInt("abaro.rpc.maxMessageSizeMB") * 1024 * 1024,
        request_timeout=args.timeout,
    )
    try:
        conn.send(AbaroProtocol.STATUS_REQ, {})
        msg_type, payload = conn.recv()
        if msg_type != AbaroProtocol.STATUS_RESP:
            raise AbaroProtocolError("unexpected status response")
    finally:
        conn.close()
    print("Jaf Abaro cluster status (coordinator {}:{} version {})".format(
        args.host, args.port, payload.get("version")))
    print("  uptime: {}s   drivers: {}   auth: {}   tls: {}".format(
        payload.get("uptimeSeconds"), payload.get("drivers"),
        payload.get("authRequired"), payload.get("tls")))
    print("  stages tracked: {}   queued tasks: {}   bodies: {}   broadcasts: {}".format(
        payload.get("stagesTracked"), payload.get("queuedTasks"),
        payload.get("bodiesCached"), payload.get("broadcastsCached")))
    print("  tasks dispatched/completed/failed: {}/{}/{}".format(
        payload.get("tasksDispatched"), payload.get("tasksCompleted"), payload.get("tasksFailed")))
    workers = payload.get("workers") or []
    print("  workers: {}".format(len(workers)))
    for worker in workers:
        print("    {:<18} {:<14}:{:<6} cores={:<3} state={:<6} slots={:<3} running={:<3} bodies={}".format(
            worker.get("id"), worker.get("host"), worker.get("dataPort"), worker.get("cores"),
            worker.get("state"), worker.get("freeSlots"), worker.get("runningTasks"),
            worker.get("bodiesCached"),
        ))
        stats = worker.get("stats") or {}
        if stats:
            print("      completed={} failed={} rss={}MB engine={}".format(
                stats.get("completedTasks"), stats.get("failedTasks"),
                stats.get("rssMB"), stats.get("executor"),
            ))
    if not workers:
        print("    (no workers registered)")
    return 0


def _cli_info() -> int:
    print("Jaf Abaro {}".format(__version__))
    print("  python: {} ({})".format(sys.version.split()[0], sys.executable))
    print("  platform: {}".format(platform.platform()))
    print("  cpu cores available: {}".format(_cpu_slots()))
    available = _read_mem_available_bytes()
    print("  memory available: {}".format(_human_bytes(available) if available else "unknown"))
    usage = _module_state()
    print("  process max rss: {} MiB".format(usage.get("maxRssMB")))
    print("  temporary directory: {}".format(tempfile.gettempdir()))
    print("  local execution default: {}".format(AbaroConf(load_env=False).get("abaro.local.execution")))
    return 0


def _main(argv: list) -> int:
    parser = _build_cli_parser()
    if not argv:
        parser.print_help()
        return 0
    args = parser.parse_args(argv)
    conf = AbaroConf()
    if args.command == "coordinator":
        return _cli_coordinator(args, conf)
    if args.command == "worker":
        return _cli_worker(args, conf)
    if args.command == "status":
        return _cli_status(args, conf)
    if args.command == "info":
        return _cli_info()
    if args.command == "version":
        print("Jaf Abaro {}".format(__version__))
        return 0
    parser.print_help()
    return 1


if __name__ == "__main__":
    sys.exit(_main(sys.argv[1:]))
