# SPDX-FileCopyrightText: 2026 object not found
# SPDX-License-Identifier: MIT

"""Local MQTT 3.1.1 wire test and HTTP stub. No broker or running backend needed."""
import contextlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import secrets
import socket
import struct
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from bridge import Bridge, decode_sample, endpoint


SAMPLE = {"deviceCode": "ESS-01", "ts": 1800000000000, "soc": 43.5, "gridKw": -1.2}


def read_exact(sock, count):
    data = b""
    while len(data) < count:
        chunk = sock.recv(count - len(data))
        if not chunk:
            raise EOFError
        data += chunk
    return data


def read_frame(sock):
    header = read_exact(sock, 1)[0]
    size = 0
    for shift in (0, 7, 14, 21):
        byte = read_exact(sock, 1)[0]
        size += (byte & 127) << shift
        if byte < 128:
            return header, read_exact(sock, size)
    raise ValueError("Invalid frame")


def publish(sock, topic, mid, row, flags=0x32):
    name = topic.encode()
    payload = struct.pack("!H", len(name)) + name + struct.pack("!H", mid) + json.dumps(row).encode()
    length = len(payload)
    size = bytearray()
    while length >= 128:
        size.append(128 | (length & 127))
        length >>= 7
    size.append(length)
    sock.sendall(bytes([flags]) + size + payload)


class BridgeTest(unittest.TestCase):
    def setUp(self):
        self.args = SimpleNamespace(station=7, device="ESS-01", client_id="TestBridge7",
                                    api="http://127.0.0.1", broker="mqtt://127.0.0.1", mqtt_ca=None)
        self.env = {"ONF_INGEST_TOKEN": secrets.token_urlsafe(24)}

    def test_binding_and_tls(self):
        for url in ("mqtt://example.com", "mqtts://name@example.com",
                    "mqtts://example.com/path", "mqtt://localhost:0"):
            with self.assertRaises(ValueError):
                endpoint(url, "mqtt", "mqtts", (1883, 8883))
        self.assertEqual(endpoint("mqtts://example.com", "mqtt", "mqtts", (1883, 8883)),
                         ("example.com", 8883, True))
        with self.assertRaises(ValueError):
            Bridge(self.args, {})
        self.args.api = "http://example.com"
        with self.assertRaises(ValueError):
            Bridge(self.args, self.env)
        self.args.api = "https://example.com"
        self.args.device = "ESS/+"
        with self.assertRaises(ValueError):
            Bridge(self.args, self.env)

    def test_reject_invalid_input(self):
        cases = [b"{}", b"[]", b"\xff", b" " * 4097,
                 b'{"deviceCode":"OTHER","deviceCode":"ESS-01","ts":1,"soc":30}']
        for bad in ({"ts": True}, {"ts": 2.5}, {"soc": 101}, {"soc": False},
                    {"loadKw": -1}, {"soc": float("nan")}, {"stationId": 77},
                    {"soc": None, "gridKw": None}, {"deviceCode": "ess-01"}):
            cases.append(json.dumps({**SAMPLE, **bad}).encode())
        for item in cases:
            with self.assertRaises(ValueError):
                decode_sample(item, "ESS-01")

    def test_qos_and_receipt(self):
        requests = []
        replies = [(200, b'{"accepted":1,"duplicates":0}'),
                   (200, b'{"accepted":0,"duplicates":1}'), (409, b""), (503, b"")]
        expected = "Bearer " + self.env["ONF_INGEST_TOKEN"]

        class Api(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                requests.append((self.path, self.headers.get("X-ONF-Energy"),
                                 self.headers.get("Authorization") == expected, body))
                code, content = replies.pop(0)
                self.send_response(code)
                self.end_headers()
                self.wfile.write(content)

        with ThreadingHTTPServer(("127.0.0.1", 0), Api) as http, socket.socket() as broker:
            http_thread = threading.Thread(target=http.serve_forever, daemon=True)
            http_thread.start()
            broker.bind(("127.0.0.1", 0))
            broker.listen()
            broker.settimeout(5)
            self.args.api += f":{http.server_port}"
            self.args.broker += f":{broker.getsockname()[1]}"
            bridge = Bridge(self.args, self.env)
            topic = "onfenergy/stations/7/devices/ESS-01/telemetry"
            worker = threading.Thread(target=bridge.run, daemon=True)
            logs = io.StringIO()
            try:
                with contextlib.redirect_stderr(logs):
                    worker.start()
                    with broker.accept()[0] as conn:
                        conn.settimeout(5)
                        header, data = read_frame(conn)
                        self.assertEqual((header, data[7] & 2), (0x10, 0))  # persistent session
                        conn.sendall(b"\x20\x02\x00\x00")
                        header, data = read_frame(conn)
                        self.assertEqual((header, data[4:]), (0x82, topic.encode() + b"\x01"))
                        conn.sendall(b"\x90\x03" + data[:2] + b"\x01")
                        for mid, (name, row, flags) in enumerate([
                            (topic, SAMPLE, 0x32), (topic, SAMPLE, 0x3a),
                            (topic, {**SAMPLE, "soc": 50}, 0x32),
                            (topic, {**SAMPLE, "deviceCode": "OTHER"}, 0x32),
                            (topic + "/other", SAMPLE, 0x32), (topic, SAMPLE, 0x33),
                        ], 1):
                            publish(conn, name, mid, row, flags)
                            self.assertEqual(read_frame(conn), (0x40, struct.pack("!H", mid)))
                        publish(conn, topic, 7, SAMPLE)
                        self.assertEqual(read_frame(conn), (0xe0, b""))  # DISCONNECT, no PUBACK
                    worker.join(5)
                    self.assertFalse(worker.is_alive())
            finally:
                http.shutdown()
                http_thread.join(5)
        self.assertEqual(len(requests), 4)
        for path, marker, authorized, body in requests:
            self.assertEqual((path, marker, authorized), ("/api/stations/7/telemetry", "1", True))
            self.assertEqual(body[0]["deviceCode"], "ESS-01")
        self.assertFalse(any(item in logs.getvalue() for item in
                             [self.env["ONF_INGEST_TOKEN"], "ESS-01", str(SAMPLE["ts"])]))
        self.assertIn("reason=409 sha256=", logs.getvalue())

    def queued(self, count):
        bridge = Bridge(self.args, self.env)
        bridge.client = Mock()
        bridge.client.ack.return_value = 0
        for i in range(count):
            message = SimpleNamespace(mid=i+1, qos=1, retain=False, topic=bridge.topic,
                                      payload=json.dumps({**SAMPLE, "ts": SAMPLE["ts"]+i}).encode())
            bridge.receive(bridge.client, None, message)
        return bridge

    def test_capacity_includes_inflight_and_no_ack_after_disconnect(self):
        bridge = self.queued(Bridge.CAPACITY)
        self.assertEqual(len(bridge.pending), Bridge.CAPACITY)
        bridge.send = Mock(side_effect=lambda rows: (bridge.stop(), 200)[1])
        self.assertFalse(bridge.forward(bridge.generation, list(bridge.pending)[:2]))
        bridge.client.ack.assert_not_called()
        with contextlib.redirect_stderr(io.StringIO()):
            full = self.queued(Bridge.CAPACITY+1)
        self.assertTrue(full.stopped)
        full.client.disconnect.assert_called_once()
        full.client.ack.assert_not_called()

    def test_arrivals_during_http_wait_are_batched_without_early_ack(self):
        bridge = self.queued(1)
        batches = []

        def slow_api(rows):
            # Simulate the MQTT callback receiving more messages while the first
            # HTTP call has no receipt yet, without relying on wall-clock timing.
            self.assertEqual(bridge.client.ack.call_count, sum(map(len, batches)))
            batches.append([row["ts"] for row in rows])
            if len(batches) == 1:
                for mid in range(2, 67):
                    row = {**SAMPLE, "ts": SAMPLE["ts"] + mid - 1}
                    message = SimpleNamespace(mid=mid, qos=1, retain=False, topic=bridge.topic,
                                              payload=json.dumps(row).encode())
                    bridge.receive(bridge.client, None, message)
                self.assertEqual(len(bridge.pending), 66)
                bridge.client.ack.assert_not_called()
            # Losing the last receipt must leave that message unacknowledged.
            return None if len(batches) == 4 else 200

        bridge.send = slow_api
        bridge.consume()
        self.assertEqual([len(batch) for batch in batches], [1, 32, 32, 1])
        self.assertEqual([ts for batch in batches for ts in batch],
                         list(range(SAMPLE["ts"], SAMPLE["ts"] + 66)))
        self.assertEqual([call.args for call in bridge.client.ack.call_args_list],
                         [(mid, 1) for mid in range(1, 66)])
        self.assertEqual([item[0] for item in bridge.pending], [66])

    def test_rejection_isolated_and_stale_generation_never_acknowledged(self):
        bridge = self.queued(3)
        bridge.send = Mock(side_effect=[409, 200, 409, 200])
        with contextlib.redirect_stderr(io.StringIO()) as log:
            self.assertTrue(bridge.forward(bridge.generation, list(bridge.pending)))
        self.assertIn("mid=2 reason=409", log.getvalue())
        self.assertEqual([call.args for call in bridge.client.ack.call_args_list], [(1,1), (2,1), (3,1)])
        self.assertFalse(bridge.pending)
        other = self.queued(1)
        other.send = Mock(return_value=200)
        self.assertFalse(other.forward(other.generation-1, list(other.pending)))
        other.client.ack.assert_not_called()

    def test_no_ack_for_incomplete_batch_and_late_samples_kept_in_order(self):
        bridge = self.queued(3)
        bridge.pending[-1][1]["ts"] -= 3
        bridge.send = Mock(side_effect=[200, None])
        bridge.consume()
        self.assertEqual([len(call.args[0]) for call in bridge.send.call_args_list], [2, 1])
        self.assertEqual([call.args for call in bridge.client.ack.call_args_list], [(1,1), (2,1)])
        self.assertEqual(bridge.pending[0][0], 3)


if __name__ == "__main__":
    unittest.main()
