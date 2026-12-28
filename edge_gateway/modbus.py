# SPDX-FileCopyrightText: 2026 object not found
# SPDX-License-Identifier: MIT

"""每次只读一个连续寄存器区间，不提供写入接口。"""
from dataclasses import dataclass
import math
import secrets
import socket
import struct
import time

LIMITS = {
    "powerKw": (-10_000_000, 10_000_000), "soc": (0, 100),
    "temperatureC": (-100, 250), "loadKw": (0, 10_000_000),
    "pvKw": (0, 10_000_000), "gridKw": (-10_000_000, 10_000_000),
}
FORMATS = {"u16": ">H", "i16": ">h", "u32": ">I", "i32": ">i", "f32": ">f"}


def integer(value, low, high, name):
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{name} must be an integer from {low} to {high}")
    return value


def receive(sock, size):
    data = bytearray()
    while len(data) < size:
        part = sock.recv(size - len(data))
        if not part:
            raise OSError("Truncated Modbus response")
        data.extend(part)
    return bytes(data)


@dataclass(frozen=True)
class Field:
    name: str
    address: int
    fmt: str
    scale: float
    swap: bool

    def decode(self, start, block):
        offset = (self.address - start) * 2
        data = block[offset:offset + struct.calcsize(self.fmt)]
        if self.swap:
            data = data[2:] + data[:2]
        value = struct.unpack(self.fmt, data)[0] * self.scale
        low, high = LIMITS[self.name]
        if not math.isfinite(value) or not low <= value <= high:
            raise ValueError(f"Out-of-range measurement: {self.name}")
        return round(value, 8)


@dataclass(frozen=True)
class ReadPlan:
    host: str
    port: int
    unit: int
    function: int
    start: int
    count: int
    fields: tuple[Field, ...]

    @classmethod
    def load(cls, source):
        if not isinstance(source, dict) or set(source) != {"host", "port", "unit", "function", "fields"}:
            raise ValueError("Expected host, port, unit, function and fields")
        host = source["host"]
        if not isinstance(host, str) or not host or host.strip() != host or "/" in host:
            raise ValueError("Expected a single Modbus host")
        port = integer(source["port"], 1, 65535, "port")
        unit = integer(source["unit"], 1, 255, "unit")
        function = integer(source["function"], 3, 4, "function")
        if not isinstance(source["fields"], dict) or not source["fields"]:
            raise ValueError("At least one field is required")
        fields = []
        occupied = set()
        for name, spec in source["fields"].items():
            if name not in LIMITS or not isinstance(spec, dict) or set(spec) - {"address", "type", "scale", "swap_words"}:
                raise ValueError("Unsupported field or mapping option")
            address = integer(spec.get("address"), 0, 65535, "address")
            fmt = FORMATS.get(spec.get("type"))
            if not fmt:
                raise ValueError("Unknown register type")
            scale = spec.get("scale", 1)
            if type(scale) not in (int, float) or not math.isfinite(scale) or scale == 0:
                raise ValueError("Expected a finite, nonzero scale")
            swap = spec.get("swap_words", False)
            if type(swap) is not bool or (swap and struct.calcsize(fmt) != 4):
                raise ValueError("swap_words applies only to 32-bit values")
            registers = set(range(address, address + struct.calcsize(fmt) // 2))
            if occupied & registers or max(registers) > 65535:
                raise ValueError("Overlapping or overflowing register addresses")
            occupied.update(registers)
            fields.append(Field(name, address, fmt, scale, swap))
        start = min(occupied)
        count = integer(max(occupied) - start + 1, 1, 125, "register span")
        return cls(host, port, unit, function, start, count, tuple(fields))

    def read(self):
        # 发送前再次校验，即使调用方绕过配置解析也要检查。
        integer(self.function, 3, 4, "function")
        integer(self.count, 1, 125, "register span")
        integer(self.start, 0, 65536 - self.count, "start")
        transaction = secrets.randbits(16)
        request = struct.pack(">HHHBBHH", transaction, 0, 6, self.unit, self.function, self.start, self.count)
        with socket.create_connection((self.host, self.port), timeout=3) as conn:
            conn.sendall(request)
            tid, protocol, length, unit = struct.unpack(">HHHB", receive(conn, 7))
            if (tid, protocol, unit) != (transaction, 0, self.unit) or length not in (3, 3 + 2 * self.count):
                raise OSError("Invalid Modbus response header")
            pdu = receive(conn, length - 1)
        if pdu[0] == self.function | 0x80 and len(pdu) == 2:
            raise OSError(f"Modbus exception {pdu[1]}")
        if len(pdu) != 2 + 2 * self.count or pdu[:2] != bytes((self.function, 2 * self.count)):
            raise OSError("Invalid Modbus read response")
        ts = time.time_ns() // 1_000_000
        return {"ts": ts, **{f.name: f.decode(self.start, pdu[2:]) for f in self.fields}}
