# SPDX-FileCopyrightText: 2026 object not found
# SPDX-License-Identifier: MIT

"""向本机演示站的 ESS-01 写入一条模拟采样，重启队列后重发并核对历史。"""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory
import threading

if not __package__:
    # Also allow "python path/to/tests/check_demo.py" outside the checkout.
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from edge_gateway.gateway import DeliveryError, Outbox, Settings, Uploader
from edge_gateway.simulator import server


def port_number(value):
    if not value.isascii() or not value.isdecimal() or len(value) > 5 or not 1 <= int(value) <= 65535:
        raise argparse.ArgumentTypeError("请用 --port 或 ONF_PORT 指定 1 到 65535 之间的整数")
    return int(value)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--station", type=int, required=True, help="已登记 ESS-01 的演示站编号，例如 2")
    parser.add_argument("--port", type=port_number, default=os.getenv("ONF_PORT", "8710"),
                        help="本机演示服务端口，优先于 ONF_PORT，默认 8710")
    args = parser.parse_args()
    if not 1 <= args.station < 2**63:
        parser.error("--station 需要有效的正整数站点编号")
    config_path = Path(__file__).resolve().parents[1] / "examples" / "demo.json"
    config = json.loads(config_path.read_text(encoding="utf-8-sig"))
    if (config.get("mode") != "demo" or config.get("server_url") != "http://127.0.0.1:8710"
            or config.get("device_code") != "ESS-01" or config.get("modbus", {}).get("host") != "127.0.0.1"):
        parser.error("请还原 examples/demo.json，端口请用 --port 指定")
    try:
        verify(config, args.station, args.port)
    except DeliveryError as exc:
        parser.exit(1, f"演示自检失败。请确认 127.0.0.1:{args.port} 的服务已就绪，"
                       f"站点 {args.station} 已登记 ESS-01。{exc}\n")


def verify(config, station, port):
    with TemporaryDirectory() as folder, server(0) as meter:
        config["modbus"]["port"] = meter.server_address[1]
        config.update(station_id=station, server_url=f"http://127.0.0.1:{port}", queue="test.sqlite3")
        path = Path(folder) / "config.json"
        path.write_text(json.dumps(config), encoding="utf-8")
        settings = Settings.load(path)
        upload = Uploader(settings)
        identity = upload.request("GET", "/api/me")
        if not isinstance(identity, dict) or identity.get("demo") is not True:
            raise DeliveryError("未确认 demo 模式，已拒绝写入")
        thread = threading.Thread(target=meter.serve_forever, daemon=True)
        thread.start()
        receipts = []

        def fail_after_commit(body):
            receipts.append(upload(body))
            raise DeliveryError("Intentional lost acknowledgement")

        def replay(body):
            receipts.append(upload(body))
            return receipts[-1]

        try:
            with closing(Outbox(settings)) as outbox:
                point = outbox.capture()
                try:
                    outbox.deliver(fail_after_commit)
                except DeliveryError:
                    if not receipts:
                        raise
                if outbox.status()["pending"] != 1:
                    raise RuntimeError("Unconfirmed sample lost")
            with closing(Outbox(settings)) as restarted:
                restarted.deliver(replay, force=True)
                if restarted.status()["pending"] != 0:
                    raise RuntimeError("Acknowledged sample still pending")
            if receipts != [{"accepted": 1, "duplicates": 0}, {"accepted": 0, "duplicates": 1}]:
                raise RuntimeError("Expected one initial insert and one duplicate")
            query = f"?deviceCode=ESS-01&from={point['ts']}&to={point['ts'] + 1}"
            if upload.request("GET", upload.path + query) != [point]:
                raise RuntimeError("Stored sample differs from local register conversion")
            print(f"PASS  127.0.0.1:{port} 站点 {station} / ESS-01，"
                  "采集 1 条、SQLite 重启、丢失确认后重发、去重及历史回读均通过。")
        finally:
            meter.shutdown()
            thread.join()


if __name__ == "__main__":
    try:
        main()
    except (OSError, sqlite3.Error, ValueError, KeyError, RuntimeError, TypeError, AttributeError) as exc:
        raise SystemExit(f"自检未完成，请检查 examples/demo.json 和本机模拟器。{exc}") from None
