# SPDX-FileCopyrightText: 2026 object not found
# SPDX-License-Identifier: MIT

"""仅监听本机。六个模拟寄存器不能用于现场设备。"""
import math
import socketserver
import struct
import time

from .modbus import receive


def snapshot(seconds):
    phase = seconds * 2 * math.pi / 1800
    power = round(950 * math.sin(phase))
    soc = round(600 + 40 * math.cos(phase))
    temperature = 260 + abs(power) // 50
    load = 4210 + round(140 * math.sin(phase / 2))
    pv = 1940 + round(820 * math.cos(phase))
    grid = load - pv - power
    return struct.pack(">hHhHHh", power, soc, temperature, load, pv, grid)


class Meter(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.settimeout(3)
        try:
            tid, protocol, length, unit = struct.unpack(">HHHB", receive(self.request, 7))
            if protocol != 0 or not 2 <= length <= 254:
                return
            pdu = receive(self.request, length - 1)
            function = pdu[0]
            if function not in (3, 4):
                reply = bytes((function | 0x80, 1))
            elif length != 6:
                reply = bytes((function | 0x80, 3))
            else:
                start, count = struct.unpack(">HH", pdu[1:])
                if unit != 1 or count < 1 or start + count > 6:
                    reply = bytes((function | 0x80, 2))
                else:
                    block = snapshot(time.time())[2 * start:2 * (start + count)]
                    reply = bytes((function, len(block))) + block
            self.request.sendall(struct.pack(">HHHB", tid, 0, len(reply) + 1, unit) + reply)
        except OSError:
            return


def server(port=15020):
    return socketserver.TCPServer(("127.0.0.1", port), Meter)
