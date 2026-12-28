#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 object not found
# SPDX-License-Identifier: MIT

"""将一台设备的 QoS 1 采样转发到指定站点。"""
import argparse
from collections import deque
import hashlib
from http.client import HTTPConnection, HTTPSConnection, HTTPException
import json
import math
import os
import re
import ssl
import sys
import threading
from urllib.parse import urlsplit

import paho.mqtt.client as mqtt


CREDIT = "ONF Energy | object not found | objectnotfound6@gmail.com | MIT"
LIMITS = {
    "soc": (0, 100), "temperatureC": (-100, 250),
    "powerKw": (-1e7, 1e7), "gridKw": (-1e7, 1e7),
    "loadKw": (0, 1e7), "pvKw": (0, 1e7),
}


def endpoint(origin, plain, secure, ports):
    url = urlsplit(origin)
    if (not url.hostname or url.username is not None or url.path not in ("", "/")
            or url.query or url.fragment or url.scheme not in (plain, secure)
            or url.port == 0 or any(c.isspace() or c in "\\?#" for c in origin)):
        raise ValueError("Invalid origin")
    host = url.hostname
    tls = url.scheme == secure
    if not tls:
        if host == "localhost":
            host = "127.0.0.1"
        if host not in ("127.0.0.1", "::1"):
            raise ValueError("TLS required")
    return host, url.port or ports[int(tls)], tls


def unique_keys(pairs):
    obj = dict(pairs)
    if len(pairs) != len(obj):
        raise ValueError("Duplicate key")
    return obj


def decode_sample(payload, device):
    if len(payload) > 4096:
        raise ValueError("Oversize sample")
    row = json.loads(payload.decode("utf-8"), object_pairs_hook=unique_keys)
    if (not isinstance(row, dict) or row.get("deviceCode") != device
            or type(row.get("ts")) is not int or not 0 < row["ts"] < 2**63
            or set(row) - LIMITS.keys() - {"deviceCode", "ts"}):
        raise ValueError("Invalid sample")
    count = 0
    for name, (low, high) in LIMITS.items():
        value = row.get(name)
        if value is None:
            continue
        if type(value) not in (int, float) or not low <= value <= high or not math.isfinite(value):
            raise ValueError("Invalid metric")
        count += 1
    if not count:
        raise ValueError("Missing metric")
    return row


class Bridge:
    CAPACITY = 128
    BATCH = 32

    def __init__(self, args, env):
        if (not 0 < args.station < 2**63
                or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,63}", args.device)
                or not re.fullmatch(r"[A-Za-z0-9]{1,23}", args.client_id)):
            raise ValueError("Invalid binding")
        token = env.get("ONF_INGEST_TOKEN", "")
        user, password = env.get("ONF_MQTT_USER"), env.get("ONF_MQTT_PASSWORD")
        if not re.fullmatch(r"[!-~]+", token) or bool(user) != bool(password):
            raise ValueError("Missing credentials")
        self.api = endpoint(args.api, "http", "https", (80, 443))
        self.host, self.port, tls = endpoint(args.broker, "mqtt", "mqtts", (1883, 8883))
        if args.mqtt_ca and not tls:
            raise ValueError("CA requires MQTT TLS")
        self.device = args.device
        self.topic = f"onfenergy/stations/{args.station}/devices/{self.device}/telemetry"
        self.path = f"/api/stations/{args.station}/telemetry"
        self.headers = {"X-ONF-Energy": "1", "Authorization": "Bearer " + token,
                        "Content-Type": "application/json"}
        self.client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=args.client_id,
                                  protocol=mqtt.MQTTv311, clean_session=False,
                                  manual_ack=True, reconnect_on_failure=False)
        if tls:
            self.client.tls_set_context(ssl.create_default_context(cafile=args.mqtt_ca))
        if user:
            self.client.username_pw_set(user, password)
        self.client.on_connect = self.connected
        self.client.on_subscribe = self.subscribed
        self.client.on_message = self.receive
        self.client.on_disconnect = self.disconnected
        self.condition = threading.Condition()
        self.generation = 0
        self.stopped = False
        self.pending = deque()
        self.connection = None

    def send(self, rows):
        host, port, tls = self.api
        # 直连目标，不跟随重定向或读取代理变量。
        if self.connection is None:
            self.connection = (HTTPSConnection if tls else HTTPConnection)(host, port, timeout=6)
        body = json.dumps(rows, allow_nan=False, separators=(",", ":")).encode()
        self.connection.request("POST", self.path, body, self.headers)
        with self.connection.getresponse() as response:
            if response.status != 200:
                self.connection.close()
                return response.status
            data = response.read(1025)
            if len(data) > 1024 or response.length not in (0, None):
                return None
            receipt = json.loads(data, object_pairs_hook=unique_keys)
            if (isinstance(receipt, dict)
                    and all(type(receipt.get(k)) is int and receipt[k] >= 0 for k in ("accepted", "duplicates"))
                    and receipt["accepted"] + receipt["duplicates"] == len(rows)):
                return 200
            return None

    def stop(self):
        with self.condition:
            self.stopped = True
            self.generation += 1
            self.pending.clear()
            self.condition.notify_all()

    def disconnected(self, client, userdata, flags, reason, properties):
        self.stop()

    def connected(self, client, userdata, flags, reason, properties):
        with self.condition:
            self.generation += 1
        if reason.is_failure or client.subscribe(self.topic, qos=1)[0] != mqtt.MQTT_ERR_SUCCESS:
            client.disconnect()

    def subscribed(self, client, userdata, mid, reasons, properties):
        if len(reasons) != 1 or reasons[0] != 1:
            client.disconnect()

    def receive(self, client, userdata, message):
        if message.qos != 1:
            print("Dropped message with unsupported QoS.", file=sys.stderr)
            return
        try:
            if message.retain or message.topic != self.topic:
                raise ValueError("Unexpected envelope")
            row = decode_sample(message.payload, self.device)
        except (ValueError, RecursionError):
            row = None
        digest = hashlib.sha256(message.payload).hexdigest()
        with self.condition:
            if self.stopped:
                return
            # 未确认的采样继续占用队列容量。
            if len(self.pending) < self.CAPACITY:
                self.pending.append((message.mid, row, digest))
                self.condition.notify()
                return
            self.stop()
        print("Backpressure: queue full. Disconnecting for broker replay.", file=sys.stderr)
        client.disconnect()

    def forward(self, generation, batch):
        with self.condition:
            if self.stopped or self.generation != generation:
                return False
        if batch[0][1] is None:
            result = "invalid-envelope-or-payload"
        else:
            result = self.send([item[1] for item in batch])
            if result in (400, 409, 413, 422):
                # 整批被拒后逐条重试，避免丢掉有效采样。
                if len(batch) > 1:
                    return all(self.forward(generation, [item]) for item in batch)
            elif result != 200:
                return False
        with self.condition:
            if self.stopped or self.generation != generation:
                return False
            for mid, row, digest in batch:
                if result != 200:
                    print(f"Rejected mid={mid} reason={result} sha256={digest}", file=sys.stderr, flush=True)
                if self.client.ack(mid, 1) != mqtt.MQTT_ERR_SUCCESS:
                    return False
                self.pending.popleft()
        return True

    def consume(self):
        while True:
            with self.condition:
                self.condition.wait_for(lambda: self.stopped or self.pending)
                if self.stopped:
                    return
                generation = self.generation
                # 按接收顺序投递，不把迟到样本排到新告警之前。
                batch = []
                for item in self.pending:
                    if batch and (item[1] is None or item[1]["ts"] <= batch[-1][1]["ts"]):
                        break
                    batch.append(item)
                    if item[1] is None or len(batch) == self.BATCH:
                        break
            if not self.forward(generation, batch):
                return

    def run(self):
        self.client.connect(self.host, self.port, keepalive=60)
        if self.client.loop_start() != mqtt.MQTT_ERR_SUCCESS:
            raise OSError("Unable to start MQTT loop")
        try:
            self.consume()
        except (OSError, HTTPException, ValueError, RecursionError):
            pass
        finally:
            if not self.stopped:
                print("No API receipt. Stopping without acknowledgement.", file=sys.stderr)
            self.stop()
            self.client.disconnect()
            self.client.loop_stop()
            if self.connection is not None:
                self.connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__, epilog=CREDIT)
    parser.add_argument("--station", type=int, required=True)
    parser.add_argument("--device", required=True)
    parser.add_argument("--client-id", required=True, help="此设备固定使用的唯一客户端 ID")
    parser.add_argument("--api", default="http://127.0.0.1:8710")
    parser.add_argument("--broker", default="mqtt://127.0.0.1:1883")
    parser.add_argument("--mqtt-ca", help="MQTTS 使用的 PEM 格式 CA 证书")
    args = parser.parse_args()
    try:
        bridge = Bridge(args, os.environ)
        print(CREDIT, file=sys.stderr, flush=True)
        bridge.run()
    except KeyboardInterrupt:
        return 0
    except Exception:
        # 第三方异常可能带有地址或报文，不原样输出。
        pass
    print("Bridge stopped. Check configuration, broker and API.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
