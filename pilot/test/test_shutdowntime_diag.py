#!/usr/bin/env python
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
# Authors:
# - Paul Nilsson, paul.nilsson@cern.ch, 2026

"""Unit tests for the reporting of a MachineFeatures shutdowntime.

For PanDA ID 7465993113 (DESY-HH, 2026-12-08), the site announced a node shutdown at 17:58:00 UTC
via $MACHINEFEATURES/shutdowntime. The pilot aborted the job ten minutes before it, but the value
was only visible in the CRITICAL abort message and the job was reported with the generic
'Reached batch system time limit' diagnostics.

Covers:
- format_epoch_utc(): formatting of the production value.
- get_maxtime_diag(): default diagnostics unless the shutdowntime caused the abort.
- run_shutdowntime_minute_check(): the production incident (abort, cause recorded), the shutdowntime
  being logged once when first seen and again only when it changes, a stale value being logged as
  ignored, and an unset value not being logged.
- The diagnostics reported with the REACHEDMAXTIME error code in both cases.
"""

import logging
import sys
import unittest
from unittest.mock import MagicMock, patch

from pilot.common.errorcodes import ErrorCodes
from pilot.common.pilotcache import get_pilot_cache
from pilot.control import monitor
from pilot.util.common import format_epoch_utc, get_maxtime_diag

logging.basicConfig(stream=sys.stderr, level=logging.DEBUG)

errors = ErrorCodes()

# values from the pilot log of PanDA ID 7465993113
SHUTDOWNTIME = 1796752680  # 2026-12-08 17:58:00 UTC
PILOT_START = 1796720500  # 2026-12-08 09:01:40 UTC
NOW_ABORT = 1796752128  # 2026-12-08 17:48:48 UTC, the check that aborted the pilot
NOW_BEFORE = 1796752068  # the check one minute earlier, before the grace window
GRACE_TIME = 600


def _features(shutdowntime: str) -> MagicMock:
    """Return a MachineFeatures replacement whose get() returns the given shutdowntime.

    Args:
        shutdowntime: content of the shutdowntime file ('' if not set).

    Returns:
        MagicMock: replacement for the MachineFeatures class.
    """
    features = MagicMock()
    features.return_value.get.return_value = {'hs06': '2035', 'shutdowntime': shutdowntime, 'total_cpu': '96'}
    return features


def _reset_state() -> None:
    """Reset the singleton state touched by these tests."""
    cache = get_pilot_cache()
    cache.machinefeatures_shutdowntime = None
    cache.shutdowntime_reached = None
    ErrorCodes.pilot_error_codes = []
    ErrorCodes.pilot_error_diags = []


class TestFormatAndDiag(unittest.TestCase):
    """Tests for format_epoch_utc() and get_maxtime_diag()."""

    def setUp(self):
        """Reset the singleton state."""
        _reset_state()

    def tearDown(self):
        """Reset the singleton state."""
        _reset_state()

    def test_format_epoch_utc(self):
        """The production shutdowntime is formatted as a UTC time stamp."""
        self.assertEqual(format_epoch_utc(SHUTDOWNTIME), '2026-12-08 17:58:00 UTC')

    def test_diag_default_when_not_reached(self):
        """The given default is returned when the shutdowntime did not cause the abort."""
        self.assertEqual(get_maxtime_diag('Reached maxtime'), 'Reached maxtime')

    def test_diag_none_when_not_reached(self):
        """None is returned without a default, so that the standard error message is used."""
        self.assertIsNone(get_maxtime_diag())

    def test_diag_when_reached(self):
        """The diagnostics name the shutdown and its time, whatever the default."""
        get_pilot_cache().shutdowntime_reached = SHUTDOWNTIME
        expected = 'Node shutdown announced by site (MachineFeatures shutdowntime=2026-12-08 17:58:00 UTC)'
        self.assertEqual(get_maxtime_diag(), expected)
        self.assertEqual(get_maxtime_diag('Reached maxtime'), expected)

    def test_error_code_diag_when_reached(self):
        """REACHEDMAXTIME is reported with the shutdown diagnostics (error code unchanged)."""
        get_pilot_cache().shutdowntime_reached = SHUTDOWNTIME
        codes, diags = errors.add_error_code(errors.REACHEDMAXTIME, msg=get_maxtime_diag())
        self.assertEqual(codes, [errors.REACHEDMAXTIME])
        self.assertIn('2026-12-08 17:58:00 UTC', diags[0])

    def test_error_code_diag_when_not_reached(self):
        """REACHEDMAXTIME keeps its standard diagnostics when the batch time limit was the cause."""
        _, diags = errors.add_error_code(errors.REACHEDMAXTIME, msg=get_maxtime_diag())
        self.assertEqual(diags, ['Reached batch system time limit'])


class TestShutdowntimeMinuteCheck(unittest.TestCase):
    """Tests for run_shutdowntime_minute_check()."""

    def setUp(self):
        """Reset the singleton state."""
        _reset_state()

    def tearDown(self):
        """Reset the singleton state."""
        _reset_state()

    def _check(self, shutdowntime: str, now: int) -> tuple[bool, list]:
        """Run the check at the given time and return its result and the INFO shutdowntime log lines.

        Args:
            shutdowntime: content of the shutdowntime file.
            now: current time (epoch s).

        Returns:
            tuple[bool, list]: result of the check, INFO log lines mentioning the shutdowntime.
        """
        with patch.object(monitor, 'MachineFeatures', _features(shutdowntime)), \
                patch('time.time', return_value=now), \
                self.assertLogs('pilot.control.monitor', level='DEBUG') as logs:
            monitor.logger.debug('check started')  # assertLogs requires at least one record
            result = monitor.run_shutdowntime_minute_check(now - PILOT_START)
        lines = [rec.getMessage() for rec in logs.records
                 if rec.levelno == logging.INFO and 'MachineFeatures shutdowntime=' in rec.getMessage()]
        return result, lines

    def test_production_incident_aborts(self):
        """PanDA ID 7465993113: the check at 17:48:48 aborts and records the shutdowntime as the cause."""
        result, lines = self._check(str(SHUTDOWNTIME), NOW_ABORT)
        self.assertTrue(result)
        self.assertEqual(get_pilot_cache().shutdowntime_reached, SHUTDOWNTIME)
        self.assertEqual(len(lines), 1)
        self.assertIn('2026-12-08 17:58:00 UTC', lines[0])
        self.assertIn('(in 0 s)', lines[0])
        self.assertIn('2026-12-08 17:58:00 UTC', get_maxtime_diag())

    def test_before_grace_window(self):
        """One minute earlier, the shutdowntime is logged with the time left but does not abort."""
        result, lines = self._check(str(SHUTDOWNTIME), NOW_BEFORE)
        self.assertFalse(result)
        self.assertIsNone(get_pilot_cache().shutdowntime_reached)
        self.assertEqual(len(lines), 1)
        self.assertIn(f'will abort {GRACE_TIME} s before it (in 12 s)', lines[0])

    def test_logged_once_then_on_change(self):
        """The shutdowntime is logged when first seen, not again while unchanged, and again when it changes."""
        _, first = self._check(str(SHUTDOWNTIME + 3600), NOW_BEFORE)
        _, second = self._check(str(SHUTDOWNTIME + 3600), NOW_BEFORE + 60)
        _, third = self._check(str(SHUTDOWNTIME + 7200), NOW_BEFORE + 120)
        self.assertEqual((len(first), len(second), len(third)), (1, 0, 1))
        self.assertEqual(get_pilot_cache().machinefeatures_shutdowntime, SHUTDOWNTIME + 7200)

    def test_stale_value_logged_as_ignored(self):
        """A shutdowntime set before the pilot started is logged once as ignored and does not abort."""
        result, lines = self._check(str(PILOT_START - 60), NOW_ABORT)
        self.assertFalse(result)
        self.assertIsNone(get_pilot_cache().shutdowntime_reached)
        self.assertEqual(len(lines), 1)
        self.assertIn('will be ignored', lines[0])

    def test_unset_value_not_logged(self):
        """No shutdowntime means no INFO line and no abort."""
        result, lines = self._check('', NOW_ABORT)
        self.assertFalse(result)
        self.assertEqual(lines, [])
        self.assertIsNone(get_pilot_cache().machinefeatures_shutdowntime)


if __name__ == '__main__':
    unittest.main()
