#!/usr/bin/env python3
# SPDX-FileCopyrightText: 2026 object not found
# SPDX-License-Identifier: MIT

"""生成 15 分钟模拟快照。默认仅打印，加 --send 才上传。"""
import argparse
import json
import math
import os
import re
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def fetch(url, headers, body=None):
    # 防止代理或重定向转发凭据。
    opener = build_opener(ProxyHandler({}), NoRedirect())
    with opener.open(Request(url, data=body, headers=headers), timeout=12) as response:
        return json.load(response)


def api(base, path, credential, rows=None):
    origin = urlsplit(base)
    local = origin.hostname in ("localhost", "127.0.0.1", "::1")
    if not origin.hostname or origin.username is not None or origin.query or origin.fragment:
        raise ValueError("Use a base URL without credentials, query or fragment")
    if origin.scheme != "https" and not (origin.scheme == "http" and local):
        raise ValueError("Use HTTPS or loopback HTTP")
    if not local and not credential:
        raise ValueError("Set ONF_INGEST_TOKEN for a remote sandbox")
    headers = {"Content-Type": "application/json", "X-ONF-Energy": "1"}
    if credential:
        headers["Authorization"] = "Bearer " + credential
    body = None if rows is None else json.dumps(rows, allow_nan=False).encode()
    return fetch(base.rstrip("/") + "/api" + path, headers, body)


def samples(device, count, end):
    """生成已结束的 15 分钟区间，以起点标时，不含终点。"""
    def charge(hour):
        return 55 + 18 * math.cos((hour - 15) * math.pi / 12)

    for i in range(-count, 0):
        ts = end + i * 900_000
        hour = (ts / 3_600_000 + 8) % 24
        load = round(410 + 115 * math.cos((hour - 14) * math.pi / 12), 2)
        pv = round(380 * max(0, math.sin((hour - 6) * math.pi / 12)), 2)
        # 模拟无损 2 MWh 电池，SOC 取时段末值。
        end_soc = charge(hour + 0.25)
        power = round((charge(hour) - end_soc) * 20 / 0.25, 2)
        yield {"deviceCode": device, "ts": ts, "powerKw": power, "soc": round(end_soc, 2),
               "temperatureC": round(26 + abs(power) / 50, 2), "loadKw": load,
               "pvKw": pv, "gridKw": round(load - pv - power, 2)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://127.0.0.1:8710")
    parser.add_argument("--station", type=int, default=1)
    parser.add_argument("--device", default="ESS-01")
    parser.add_argument("--count", type=int, default=96)
    parser.add_argument("--send", action="store_true", help="向指定服务写入本批模拟数据")
    args = parser.parse_args()
    if not (1 <= args.count <= 500 and args.station > 0) or not re.fullmatch(r"[A-Z0-9][A-Z0-9._:-]{0,63}", args.device):
        parser.error("Check station, device and count (1 to 500)")
    rows = list(samples(args.device, args.count, int(time.time() // 900) * 900_000))
    if args.send:
        try:
            rows = api(args.url, f"/stations/{args.station}/telemetry", os.getenv("ONF_INGEST_TOKEN"), rows)
        except HTTPError as error:
            parser.exit(1, f"Upload failed with HTTP {error.code}\n")
        except (URLError, OSError, ValueError):
            parser.exit(1, "Upload failed, check URL, connection and response\n")
    print(json.dumps(rows, separators=(",", ":")))


if __name__ == "__main__":
    main()
