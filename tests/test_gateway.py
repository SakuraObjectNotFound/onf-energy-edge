# SPDX-FileCopyrightText: 2026 object not found
# SPDX-License-Identifier: MIT

from contextlib import closing
from copy import deepcopy
from dataclasses import replace
import json
from pathlib import Path
import secrets
import struct
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from edge_gateway.gateway import DeliveryError, Outbox, QueueFull, Settings, Uploader
from edge_gateway.__main__ import deliver_loop
from edge_gateway.modbus import Field, ReadPlan
from edge_gateway.simulator import server


class GatewayTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "config.json"
        demo = Path(__file__).resolve().parents[1] / "examples/demo.json"
        self.config = json.loads(demo.read_text(encoding="utf-8"))
        self.config["queue"] = "pending.sqlite3"
        self.settings = self.load()

    def load(self):
        self.path.write_text(json.dumps(self.config), encoding="utf-8")
        return Settings.load(self.path)

    def test_only_read_functions_can_reach_socket(self):
        with patch("edge_gateway.modbus.socket.create_connection") as dial:
            for invalid in (0, 1, 2, 5, 6, 15, 16, 23, 255, True):
                with self.subTest(function=invalid), self.assertRaises(ValueError):
                    ReadPlan.load(dict(self.config["modbus"], function=invalid))
                with self.assertRaises(ValueError):
                    replace(self.settings.plan, function=invalid).read()
            dial.assert_not_called()

    def test_invalid_layouts_fail_before_sampling(self):
        for invalid in ({"address": 5}, {"address": -1}, {"address": 130}, {"address": 65535, "type": "i32"},
                        {"scale": 0}, {"scale": float("nan")}, {"swap_words": True}, {"type": "raw"}):
            with self.subTest(fault=invalid), self.assertRaises(ValueError):
                source = deepcopy(self.config["modbus"])
                source["fields"]["powerKw"].update(invalid)
                ReadPlan.load(source)

    def test_signed_values_and_word_order(self):
        self.assertAlmostEqual(Field("powerKw", 10, ">h", 0.1, False).decode(10, struct.pack(">h", -125)), -12.5)
        encoded = struct.pack(">f", 27.5)
        self.assertEqual(Field("temperatureC", 1, ">f", 1, True).decode(1, encoded[2:] + encoded[:2]), 27.5)
        with self.assertRaises(ValueError):
            Field("soc", 0, ">H", 0.1, False).decode(0, struct.pack(">H", 1001))
        with self.assertRaises(ValueError):
            Field("soc", 0, ">f", 1, False).decode(0, struct.pack(">f", float("nan")))

    def test_loopback_device_supports_both_read_functions_and_signals_unknown_address(self):
        with server(0) as meter:
            thread = threading.Thread(target=meter.serve_forever, args=(0.02,), daemon=True)
            thread.start()
            try:
                for function in (3, 4):
                    plan = replace(self.settings.plan, port=meter.server_address[1], function=function)
                    row = plan.read()
                    self.assertAlmostEqual(row["gridKw"], row["loadKw"] - row["pvKw"] - row["powerKw"])
                    self.assertGreater(row["ts"], 1_000_000_000_000)
                    with self.assertRaisesRegex(OSError, "exception 2"):
                        replace(plan, start=1).read()
            finally:
                meter.shutdown()
                thread.join()

    def test_malformed_frames_and_truncated_packets(self):
        plan = self.settings.plan
        with patch("edge_gateway.modbus.secrets.randbits", return_value=100), \
             patch("edge_gateway.modbus.socket.create_connection") as dial:
            conn = dial.return_value.__enter__.return_value
            for header in [(99, 0, 15, 1), (100, 1, 15, 1), (100, 0, 15, 2), (100, 0, 500, 1)]:
                conn.recv.side_effect = [struct.pack(">HHHB", *header)]
                with self.assertRaisesRegex(OSError, "header"):
                    plan.read()
            good = struct.pack(">HHHB", 100, 0, 15, 1)
            for body in (b"", b"\x03\x0c" + bytes(12), b"\x04\x0a" + bytes(12)):
                conn.recv.side_effect = [good[:2], good[2:], body]
                with self.assertRaises(OSError):
                    plan.read()
            conn.recv.side_effect = [good, b"\x04\x0c", bytes(12)]
            self.assertEqual(plan.read()["soc"], 0)
            conn.sendall.assert_called_with(struct.pack(">HHHBBHH", 100, 0, 6, 1, 4, 0, 6))

    def test_persisted_retry_and_strict_acknowledgement(self):
        upload = Mock(side_effect=DeliveryError("offline"))
        with patch.object(ReadPlan, "read", return_value={"ts": 1234, "powerKw": -1.2}):
            with closing(Outbox(self.settings)) as first:
                first.capture()
                with self.assertRaises(DeliveryError):
                    first.deliver(upload)
                before = first.status()
        with closing(Outbox(self.settings)) as reopened:
            self.assertEqual(reopened.status(), before)
            self.assertEqual(before["pending"], 1)
            with patch("edge_gateway.gateway.time.time_ns", return_value=(before["due_ms"] - 1) * 1_000_000):
                self.assertEqual(reopened.deliver(upload), 0)
            upload.assert_called_once()
            for bad in ({}, None, {"accepted": True, "duplicates": 0}, {"accepted": 0, "duplicates": 0},
                        {"accepted": 2, "duplicates": -1}):
                with self.assertRaises(DeliveryError):
                    reopened.deliver(lambda payload: bad, force=True)
            self.assertEqual(reopened.status()["pending"], 1)
            final = Mock(return_value={"accepted": 0, "duplicates": 1})
            self.assertEqual(reopened.deliver(final, force=True), 1)
            self.assertEqual(final.call_args, upload.call_args)
            self.assertEqual(reopened.status()["pending"], 0)
            self.assertEqual(reopened.status()["failures"], 0)

    def test_queue_capacity_and_binding(self):
        limited = replace(self.settings, max_pending=1)
        with closing(Outbox(limited)) as outbox, patch.object(ReadPlan, "read", return_value={"ts": 1, "soc": 40}) as read:
            outbox.capture()
            with self.assertRaises(QueueFull):
                outbox.capture()
            read.assert_called_once()
        for other in (replace(limited, station_id=2), replace(limited, device_code="ESS-02"),
                      replace(limited, server_url="http://127.0.0.1:9999")):
            with self.assertRaisesRegex(ValueError, "another source"):
                Outbox(other)

    def test_commit_wakes_sender_and_retry_obeys_next_due(self):
        wake, stop, sent = threading.Event(), threading.Event(), threading.Event()
        def upload(data):
            sent.set()
            return {"accepted": 1, "duplicates": 0}
        with closing(Outbox(self.settings, wake)) as outbox:
            self.assertEqual(outbox.wait_seconds(), 5.0)
            self.assertEqual(outbox.db.execute("PRAGMA synchronous").fetchone()[0], 2)
            with patch.object(ReadPlan, "read", return_value={"ts": 1, "soc": 40}):
                outbox.capture()
                self.assertTrue(wake.is_set())
                with self.assertRaises(DeliveryError):
                    outbox.deliver(Mock(side_effect=DeliveryError("offline")))
                self.assertGreater(outbox.wait_seconds(), 0)
                self.assertLessEqual(outbox.wait_seconds(), 1)
            sender = threading.Thread(target=deliver_loop, args=(self.settings, upload, stop, wake))
            sender.start()
            try:
                self.assertTrue(sent.wait(2))
            finally:
                stop.set()
                wake.set()
                sender.join(2)
            self.assertFalse(sender.is_alive())
            self.assertEqual(outbox.status()["pending"], 0)

    def test_reuse_and_reconnect_after_lost_response(self):
        self.config.update(mode="live", server_url="https://example.org/")
        with patch.dict("os.environ", {"ONF_INGEST_TOKEN": secrets.token_hex(24)}), \
                patch("edge_gateway.gateway.http.client.HTTPSConnection") as dial, \
                closing(Uploader(self.load())) as upload:
            response = Mock(status=200, length=0)
            response.read.return_value = b'{"accepted":1,"duplicates":0}'
            dial.return_value.getresponse.side_effect = [response, response, TimeoutError(), response]
            for _ in range(2):
                self.assertEqual(upload(b"[]")["accepted"], 1)
            self.assertEqual(dial.call_count, 1)
            with self.assertRaises(DeliveryError):
                upload(b"[]")
            self.assertEqual(upload(b"[]")["accepted"], 1)
            self.assertEqual(dial.call_count, 2)

    def test_ambiguous_receipts_keep_the_same_pending_sample_for_retry(self):
        self.config.update(mode="live", server_url="https://example.org/")
        settings = self.load()
        with patch.dict("os.environ", {"ONF_INGEST_TOKEN": secrets.token_hex(24)}), \
                patch("edge_gateway.gateway.http.client.HTTPSConnection") as dial, \
                closing(Uploader(settings)) as upload, closing(Outbox(settings)) as outbox:
            with patch.object(ReadPlan, "read", return_value={"ts": 1234, "soc": 50}):
                outbox.capture()
            response = Mock(status=200, length=0)
            dial.return_value.getresponse.return_value = response
            response.read.side_effect = [
                b'{"accepted":0,"accepted":1,"duplicates":0}',
                b'{"accepted":0,"duplicates":0,"duplicates":1}',
                b'{"accepted":0,"duplicates":1}',
            ]
            for failures in (1, 2):
                with self.assertRaises(DeliveryError):
                    outbox.deliver(upload, force=True)
                self.assertEqual(outbox.status()["pending"], 1)
                self.assertEqual(outbox.status()["failures"], failures)
                self.assertIsNone(upload.client)
            self.assertEqual(outbox.deliver(upload, force=True), 1)
            self.assertEqual(outbox.status()["pending"], 0)
            bodies = [call.args[2] for call in dial.return_value.request.call_args_list]
            self.assertEqual(bodies, [bodies[0]] * 3)

    def test_chunking_keeps_later_rows(self):
        with closing(Outbox(self.settings)) as outbox, patch.object(ReadPlan, "read") as read:
            read.side_effect = [{"ts": n, "soc": 50} for n in range(101)]
            for _ in range(101):
                outbox.capture()
            self.assertEqual(outbox.deliver(lambda body: {"accepted": len(json.loads(body)), "duplicates": 0}), 100)
            self.assertEqual(outbox.status()["oldest_ms"], 100)
            self.assertEqual(outbox.status()["pending"], 1)

    def test_demo_rejects_external_or_non_demo_endpoint_and_never_sends_token(self):
        with patch.dict("os.environ", {"ONF_INGEST_TOKEN": secrets.token_hex(24)}):
            upload = Uploader(self.settings)
            self.assertNotIn("Authorization", upload.headers)
            upload.request = Mock(return_value={"demo": False})
            with self.assertRaises(DeliveryError):
                upload(b"[]")
            upload.request.assert_called_once_with("GET", "/api/me")
        self.config["server_url"] = "http://example.org/"
        with self.assertRaises(ValueError):
            self.load()
        self.config["mode"] = "live"
        with self.assertRaises(ValueError):
            self.load()

    def test_live_uses_https_credential_and_refuses_redirect(self):
        self.config.update(mode="live", server_url="https://example.org/")
        live = self.load()
        with patch.dict("os.environ", {}, clear=True), self.assertRaises(ValueError):
            Uploader(live)
        value = secrets.token_hex(24)
        with patch.dict("os.environ", {"ONF_INGEST_TOKEN": value}), \
             patch("edge_gateway.gateway.http.client.HTTPSConnection") as connection:
            connection.return_value.getresponse.return_value.status = 307
            upload = Uploader(live)
            with self.assertRaisesRegex(DeliveryError, "HTTP 307"):
                upload(b"[]")
            connection.return_value.request.assert_called_once_with(
                "POST", "/api/stations/1/telemetry", b"[]",
                {"Authorization": "Bearer " + value, "Content-Type": "application/json", "X-ONF-Energy": "1"})
