# SPDX-FileCopyrightText: 2026 object not found
# SPDX-License-Identifier: MIT

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
import logging
import sqlite3
import sys
import threading
import time

from .gateway import DeliveryError, Outbox, QueueFull, Settings, Uploader
from .simulator import server


CREDIT = "ONF Energy | object not found | objectnotfound6@gmail.com | MIT"


def collect(outbox):
    try:
        sample = outbox.capture()
        logging.info("Queued sample at %d", sample["ts"])
        return True
    except (OSError, ValueError, QueueFull) as error:
        logging.warning("No sample collected: %s", error)
        return False


def deliver_loop(settings, upload, stop, wake):
    with closing(Outbox(settings)) as outbox:
        while not stop.is_set():
            # 读取队列前清除信号，避免遗漏投递期间的新采样。
            wake.clear()
            try:
                sent = outbox.deliver(upload)
                if sent:
                    logging.info("Confirmed %d samples", sent)
                    continue
            except DeliveryError as error:
                logging.warning("Upload deferred: %s", error)
            if not stop.is_set():
                wake.wait(outbox.wait_seconds())


def run(settings, outbox, upload):
    stop = threading.Event()
    outbox.wake = wake = threading.Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        sender = pool.submit(deliver_loop, settings, upload, stop, wake)
        sender.add_done_callback(lambda _: stop.set())
        try:
            while not sender.done():
                started = time.monotonic()
                collect(outbox)
                stop.wait(max(0.1, settings.interval - (time.monotonic() - started)))
            sender.result()
        finally:
            stop.set()
            wake.set()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="只读采集 Modbus TCP 数据并上传。", epilog=CREDIT)
    actions = parser.add_subparsers(dest="action", required=True)
    simulator = actions.add_parser("simulate", help="启动本机模拟电表")
    simulator.add_argument("--port", type=int, default=15020)
    for action, description in (("run", "采集并上传"), ("status", "查看本地积压"), ("flush", "立即补传待确认数据")):
        command = actions.add_parser(action, help=description, description=description)
        command.add_argument("--config", default="examples/demo.json", help="配置文件，默认 examples/demo.json")
        if action == "run":
            command.epilog = CREDIT
            command.add_argument("--once", action="store_true", help="只采一次并立即尝试上传")
    args = parser.parse_args()
    try:
        if args.action == "simulate":
            with server(args.port) as meter:
                logging.info("Synthetic meter on 127.0.0.1:%d", meter.server_address[1])
                meter.serve_forever()
        else:
            settings = Settings.load(args.config)
            if args.action == "status":
                print(json.dumps(Outbox.inspect(settings)))
                return 0
            with closing(Uploader(settings)) as upload, closing(Outbox(settings)) as outbox:
                if args.action == "run" and not args.once:
                    print(CREDIT, file=sys.stderr, flush=True)
                    run(settings, outbox, upload)
                else:
                    success = args.action == "flush" or collect(outbox)
                    while count := outbox.deliver(upload, force=True):
                        logging.info("Confirmed %d samples", count)
                    return 0 if success else 1
    except KeyboardInterrupt:
        return 0
    except (OSError, sqlite3.Error, DeliveryError, TypeError, ValueError, OverflowError) as error:
        logging.error("%s", error)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
