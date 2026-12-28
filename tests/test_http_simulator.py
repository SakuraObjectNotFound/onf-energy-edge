# SPDX-FileCopyrightText: 2026 object not found
# SPDX-License-Identifier: MIT

import math
import unittest
from datetime import datetime, timedelta, timezone

from tools.simulator import samples


class SimulatorIntervalTest(unittest.TestCase):
    def test_midnight_closes_a_day_of_96_start_labeled_intervals(self):
        midnight = datetime(2026, 8, 22, tzinfo=timezone(timedelta(hours=8)))
        end = int(midnight.timestamp() * 1000)
        day = list(samples("ESS-01", 96, end))
        self.assertEqual([row["ts"] for row in day], list(range(end - 86_400_000, end, 900_000)))
        self.assertEqual(day[-1:], list(samples("ESS-01", 1, end)))
        self.assertEqual(day[1:], list(samples("ESS-01", 96, end + 900_000))[:-1])

    def test_power_and_end_soc_describe_the_same_quarter_hour(self):
        # At 15:00 UTC+8 this simulated battery peaks at 73% then starts discharging.
        start = datetime(2026, 8, 21, 15, tzinfo=timezone(timedelta(hours=8)))
        ts = int(start.timestamp() * 1000)
        before, after = samples("ESS-01", 2, ts + 900_000)
        self.assertEqual(after["ts"], ts)
        self.assertEqual(before["soc"], 73.0)
        self.assertLess(before["powerKw"], 0)
        self.assertGreater(after["powerKw"], 0)
        end_soc = 55 + 18 * math.cos(math.pi / 48)
        self.assertEqual(after["soc"], round(end_soc, 2))
        self.assertEqual(after["powerKw"], round((73 - end_soc) / 100 * 2000 / 0.25, 2))
