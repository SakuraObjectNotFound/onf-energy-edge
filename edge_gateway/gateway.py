# SPDX-FileCopyrightText: 2026 object not found
# SPDX-License-Identifier: MIT

"""校验配置，将采样持久化到 SQLite，收到有效回执后出队。"""
from contextlib import closing
from dataclasses import dataclass
import http.client
import json
import os
from pathlib import Path
import re
import sqlite3
import time
from urllib.parse import urlsplit

from .modbus import ReadPlan, integer


@dataclass(frozen=True)
class Settings:
    mode: str
    server_url: str
    station_id: int
    device_code: str
    queue: Path
    interval: int
    max_pending: int
    plan: ReadPlan

    @classmethod
    def load(cls, path):
        path = Path(path).resolve()
        raw = json.loads(path.read_text(encoding="utf-8-sig"))
        keys = {"mode", "server_url", "station_id", "device_code", "queue", "interval_seconds",
                "max_pending", "modbus"}
        if not isinstance(raw, dict) or set(raw) != keys:
            raise ValueError("Invalid gateway settings, see examples/demo.json")
        plan = ReadPlan.load(raw["modbus"])
        mode = raw["mode"]
        if not isinstance(raw["server_url"], str):
            raise ValueError("Expected a server URL")
        server = raw["server_url"].rstrip("/")
        url = urlsplit(server)
        if not url.hostname or url.username is not None or url.query or url.fragment or url.port == 0:
            raise ValueError("Set a valid server URL without embedded credentials, query or fragment")
        if mode == "demo":
            if url.scheme != "http" or url.hostname != "127.0.0.1" or plan.host != "127.0.0.1":
                raise ValueError("Demo uses loopback HTTP and a loopback meter")
        elif mode != "live" or url.scheme != "https":
            raise ValueError("Use demo mode or a live HTTPS endpoint")
        station = integer(raw["station_id"], 1, 2**63 - 1, "station_id")
        device = raw["device_code"]
        if not re.fullmatch(r"[A-Z0-9][A-Z0-9._:-]{0,63}", device):
            raise ValueError("Invalid device_code")
        queue = (path.parent / raw["queue"]).resolve()
        if queue.suffix not in (".sqlite", ".sqlite3"):
            raise ValueError("Choose a dedicated .sqlite3 queue file")
        return cls(mode, server, station, device, queue,
                   integer(raw["interval_seconds"], 1, 86400, "interval_seconds"),
                   integer(raw["max_pending"], 1, 10_000_000, "max_pending"), plan)

    def binding(self):
        return json.dumps([self.mode, self.server_url, self.station_id, self.device_code,
                           self.plan.host, self.plan.port, self.plan.unit])


class QueueFull(Exception):
    pass


class Outbox:
    """每个队列绑定站点、设备和目的端。线程独立持有连接。"""

    def __init__(self, settings, wake=None):
        self.settings = settings
        self.wake = wake
        settings.queue.parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(settings.queue, timeout=5)
        try:
            self.db.execute("PRAGMA journal_mode=WAL")
            self.db.execute("PRAGMA synchronous=FULL")
            with self.db:
                self.db.execute("""CREATE TABLE IF NOT EXISTS state (
                    id INTEGER PRIMARY KEY CHECK(id=1), binding TEXT NOT NULL,
                    failures INTEGER DEFAULT 0, due_ms INTEGER DEFAULT 0, last_error TEXT)""")
                self.db.execute("""CREATE TABLE IF NOT EXISTS pending (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, ts INTEGER UNIQUE NOT NULL, payload TEXT NOT NULL)""")
                self.db.execute("INSERT OR IGNORE INTO state(id,binding) VALUES(1,?)", (settings.binding(),))
                if self.db.execute("SELECT binding FROM state").fetchone()[0] != settings.binding():
                    raise ValueError("Queue belongs to another source or destination. Choose a separate queue file")
        except BaseException:
            self.db.close()
            raise

    def close(self):
        self.db.close()

    @staticmethod
    def inspect(settings):
        if not settings.queue.exists():
            return dict(pending=0, oldest_ms=None, failures=0, due_ms=0, last_error=None)
        with closing(Outbox(settings)) as queue:
            return queue.status()

    def status(self):
        count, oldest = self.db.execute("SELECT COUNT(*), MIN(ts) FROM pending").fetchone()
        failures, due_ms, error = self.db.execute("SELECT failures,due_ms,last_error FROM state").fetchone()
        return dict(pending=count, oldest_ms=oldest, failures=failures, due_ms=due_ms, last_error=error)

    def capture(self):
        if self.db.execute("SELECT COUNT(*) FROM pending").fetchone()[0] >= self.settings.max_pending:
            raise QueueFull("Queue full, sampling paused until space becomes available")
        sample = dict(deviceCode=self.settings.device_code, **self.settings.plan.read())
        with self.db:
            self.db.execute("INSERT INTO pending(ts,payload) VALUES(?,?)",
                            (sample["ts"], json.dumps(sample, allow_nan=False, separators=(",", ":"))))
        if self.wake is not None:
            self.wake.set()
        return sample

    def wait_seconds(self):
        # 保存下次重试时间，重启后仍按退避计划投递。
        due = self.db.execute("SELECT due_ms FROM state").fetchone()[0]
        return min(5.0, max(0.0, (due - time.time_ns() // 1_000_000) / 1000)) if due else 5.0

    def deliver(self, upload, *, force=False):
        failures, due = self.db.execute("SELECT failures,due_ms FROM state").fetchone()
        if not force and due > time.time_ns() // 1_000_000:
            return 0
        rows = self.db.execute("SELECT id,payload FROM pending ORDER BY id LIMIT 100").fetchall()
        if not rows:
            return 0
        payload = ("[" + ",".join(row[1] for row in rows) + "]").encode()
        try:
            receipt = upload(payload)
            counts = [receipt.get(k) for k in ("accepted", "duplicates")] if isinstance(receipt, dict) else []
            if len(counts) != 2 or any(type(n) is not int or n < 0 for n in counts) or sum(counts) != len(rows):
                raise DeliveryError("Invalid acknowledgement")
        except DeliveryError as error:
            delay = min(300, 2 ** min(failures, 9))
            due = time.time_ns() // 1_000_000 + delay * 1000
            with self.db:
                self.db.execute("UPDATE state SET failures=failures+1,due_ms=?,last_error=?",
                                (due, str(error)))
            raise
        with self.db:
            self.db.executemany("DELETE FROM pending WHERE id=?", [(row[0],) for row in rows])
            self.db.execute("UPDATE state SET failures=0,due_ms=0,last_error=NULL")
        return len(rows)


class DeliveryError(Exception):
    """错误仅含固定说明和状态码，避免泄露凭据或响应内容。"""


def unique_keys(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("Duplicate response key")
    return obj


class Uploader:
    def __init__(self, settings):
        self.client = None
        self.url = urlsplit(settings.server_url)
        self.path = f"/api/stations/{settings.station_id}/telemetry"
        self.demo = settings.mode == "demo"
        self.headers = {"X-ONF-Energy": "1", "Content-Type": "application/json"}
        if not self.demo:
            credential = os.getenv("ONF_INGEST_TOKEN", "")
            if not re.fullmatch(r"[A-Za-z0-9_.~-]{32,160}", credential):
                raise ValueError("Set ONF_INGEST_TOKEN for the live gateway")
            self.headers["Authorization"] = "Bearer " + credential

    def close(self):
        if self.client is not None:
            self.client.close()
            self.client = None

    def request(self, method, path, body=None):
        # 不跟随重定向。HTTPS 校验证书和主机名。
        connection = http.client.HTTPConnection if self.demo else http.client.HTTPSConnection
        try:
            if self.client is None:
                self.client = connection(self.url.hostname, self.url.port, timeout=5)
            self.client.request(method, self.url.path + path, body, self.headers)
            with closing(self.client.getresponse()) as response:
                if response.status != 200:
                    raise DeliveryError(f"HTTP {response.status}")
                data = response.read(65537)
                if len(data) > 65536 or response.length not in (0, None):
                    raise DeliveryError("Invalid acknowledgement")
                return json.loads(data, object_pairs_hook=unique_keys)
        except DeliveryError:
            self.close()
            raise
        except (OSError, ValueError, http.client.HTTPException):
            # 服务端可能已写入。丢失回执时保留原样本，重连后重投。
            self.close()
            raise DeliveryError("Connection or response error") from None

    def __call__(self, body):
        if self.demo:
            identity = self.request("GET", "/api/me")
            if not isinstance(identity, dict) or identity.get("demo") is not True:
                raise DeliveryError("Refusing a non-demo endpoint")
        return self.request("POST", self.path, body)
