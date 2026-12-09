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
# - Paul Nilsson, paul.nilsson@cern.ch, 2018-26

"""Common functions."""

import os
import logging
import time
from typing import Any, Optional

from pilot.common.pilotcache import get_pilot_cache
from pilot.util.config import config
from pilot.util.constants import PILOT_KILL_SIGNAL
from pilot.util.timing import get_time_since

logger = logging.getLogger(__name__)


def should_abort(args: Any, limit: int = 30, label: str = '') -> bool:
    """Abort if graceful_stop has been set and the optional grace period has not expired.

    Args:
        args: Pilot arguments object with ``graceful_stop`` event and ``timing`` dict.
        limit: Grace period in seconds after ``REACHED_MAXTIME`` is set before aborting.
            Pass 0 to abort immediately.
        label: Optional prefix appended to log messages (used to identify the caller).

    Returns:
        True if ``graceful_stop`` is set and the grace period has expired (or was not
        applicable), False otherwise.
    """
    abort = False
    if args.graceful_stop.wait(1) or args.graceful_stop.is_set():  # 'or' added for 2.6 compatibility reasons
        if os.environ.get('REACHED_MAXTIME', None) and limit:
            # was the pilot killed?
            was_killed = was_pilot_killed(args.timing)
            time_since = get_time_since('0', PILOT_KILL_SIGNAL, args)
            if time_since < limit and was_killed:
                logger.warning(f'{label}:received graceful stop - {time_since} s ago, continue for now')
            else:
                abort = True
        else:
            logger.warning(f'{label}:received graceful stop - abort after this iteration')
            abort = True

    return abort


def was_pilot_killed(timing: dict) -> bool:
    """Check if the pilot was killed by a KILL signal.

    Args:
        timing: The ``args.timing`` dictionary mapping event labels to timing data.

    Returns:
        True if a ``PILOT_KILL_SIGNAL`` entry is present in any timing record,
        False otherwise.
    """
    return any(PILOT_KILL_SIGNAL in timing[i] for i in timing)


def format_epoch_utc(epoch: int) -> str:
    """Format an epoch time stamp as a UTC date and time string.

    Args:
        epoch: Time in seconds since the epoch.

    Returns:
        str: e.g. ``'2026-12-08 17:58:00 UTC'``.
    """
    return time.strftime('%Y-%m-%d %H:%M:%S UTC', time.gmtime(epoch))


def get_maxtime_diag(default: Optional[str] = None) -> Optional[str]:
    """Return the error diagnostics to report when the pilot aborts a job for reaching its time limit.

    The same error code is used whether the batch system time limit or a site-announced node
    shutdown (MachineFeatures shutdowntime) stopped the job. For PanDA ID 7465993113, the shutdown
    was only visible in the pilot log, while the job page said 'Reached batch system time limit'.
    When the shutdowntime was the cause, the diagnostics now say so and include the time.

    Args:
        default: Diagnostics to use when the abort was not caused by the shutdowntime. None means
            that the standard error message for the error code is used.

    Returns:
        Optional[str]: error diagnostics (or the default).
    """
    shutdowntime = get_pilot_cache().shutdowntime_reached
    if shutdowntime:
        return f'Node shutdown announced by site (MachineFeatures shutdowntime={format_epoch_utc(shutdowntime)})'

    return default


def is_pilot_check(check: str = '') -> bool:
    """Determine whether the given pilot check should be run.

    Consults ``config.Pilot.checks`` to decide if *check* is enabled. When
    the config attribute is absent (outdated config file), returns ``True``
    to allow the check to proceed.

    Args:
        check: Name of the pilot check to look up.

    Returns:
        True if the check is listed in ``config.Pilot.checks``, or if the
        config attribute is missing; False if *check* is empty or not listed.
    """
    status = False
    if not check:
        return status

    try:
        if check in config.Pilot.checks:
            status = True
    except AttributeError as exc:
        logger.warning(f'attribute Pilot.checks not present in config file - please update: exc={exc}')
        status = True  # to allow check to proceed when config file is outdated

    return status
