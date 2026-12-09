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

"""RSE (DDM endpoint) status from CRIC, used to try unavailable RSEs last (ATLASPANDA-1714).

CRIC publishes a per-activity status for each DDM endpoint (``ddmendpointstatus``).
Only endpoints with a non-default status are listed; an endpoint that is missing
from the list is fully available (``ON``). Each listed activity has an entry like::

    {"RSE": {"write_lan": {"status": {"value": "OFF", "provider": "DOWNTIME", "reason": ..}, "mode": {..}}}}

Values are ``ON``, ``TEST`` (e.g. failing functional tests, provider ``FT``) and
``OFF`` (provider ``DOWNTIME``, ``QUOTASPACE``, ``DISKSPACE`` or ``manual``).

The pilot never drops an RSE because of its status, it only changes the order in
which the RSEs are tried: an ``OFF`` RSE is tried last, so it is still used when
there is nothing better (the Rucio upload ignores the RSE availability for the same
reason). The ordering is controlled per queue with ``RSE_STATUS_ORDER`` in the
catchall field:

- ``off``: keep the configured order.
- ``offline`` (default): try ``OFF`` RSEs last.
- ``test``: also try ``TEST`` RSEs after ``ON`` ones (for a stage-out destination,
  a ``TEST`` read_wan status also counts, since the output may then not be
  exportable).

The status is downloaded on demand, just before it is needed, and kept for a short
time only, so that stage-in and stage-out use fresh information. With a
``{ddmendpoint}`` placeholder in the URL (CRIC filter ``ddmendpoint=<RSE>``), only
the RSEs of interest are downloaded, one request per RSE. A failed download leaves
the order unchanged.
"""

from __future__ import annotations

import json
import logging
import os
import time
from collections.abc import Iterable
from typing import Any
from urllib.parse import quote

from pilot.util import https
from pilot.util.auxiliary import get_key_value
from pilot.util.config import config

logger = logging.getLogger(__name__)

RSE_STATUS_ORDER_KEY = 'rse_status_order'  # catchall key RSE_STATUS_ORDER=<mode> (matched case-insensitively)
ORDER_OFF = 'off'
ORDER_OFFLINE = 'offline'
ORDER_TEST = 'test'
ORDER_MODES = (ORDER_OFF, ORDER_OFFLINE, ORDER_TEST)
DEFAULT_ORDER = ORDER_OFFLINE

VALUE_ON = 'ON'
VALUE_TEST = 'TEST'
VALUE_OFF = 'OFF'

RANK_ON = 0
RANK_TEST = 1
RANK_OFF = 2

CACHE_TIME = 120  # seconds; covers the output and log stage-out of one job, but not stage-in and stage-out
DEFAULT_TIMEOUT = 30  # seconds
URL_ENV = 'RSESTATUS_SERVER_URL'
RSE_PLACEHOLDER = '{ddmendpoint}'

READ_LAN = 'read_lan'
READ_WAN = 'read_wan'
WRITE_LAN = 'write_lan'

# map of the pilot's storage activity names (keys in queuedata.astorages) to the CRIC status activity
STATUS_ACTIVITIES = {
    'read_lan': READ_LAN,
    'read_lan_analysis': READ_LAN,
    'pr': READ_LAN,
    'read_wan': READ_WAN,
    'write_lan': WRITE_LAN,
    'write_lan_analysis': WRITE_LAN,
    'w': WRITE_LAN,
    'pw': WRITE_LAN,
    'pl': WRITE_LAN,
}

# downloaded status by URL: {url: (download time, status)}; failed downloads are cached too (status None),
# so that a slow or broken CRIC delays a stage-out only once
_cache: dict[str, tuple[float, dict | None]] = {}


def reset_cache() -> None:
    """Forget any downloaded RSE status (for unit tests)."""
    _cache.clear()


def get_order_mode(catchall: str | None) -> str:
    """Return the RSE status ordering mode of the queue.

    Args:
        catchall: Queue catchall field, possibly containing ``RSE_STATUS_ORDER=<mode>``.

    Returns:
        One of :data:`ORDER_MODES`; :data:`DEFAULT_ORDER` when not set or not recognised.
    """
    value = get_key_value(catchall.lower(), key=RSE_STATUS_ORDER_KEY) if catchall else None
    if value is None:
        return DEFAULT_ORDER
    if value not in ORDER_MODES:
        logger.warning(f'unknown RSE_STATUS_ORDER={value} in catchall (expected one of {",".join(ORDER_MODES)}) '
                       f'- will use {DEFAULT_ORDER}')
        return DEFAULT_ORDER

    return value


def get_status_activity(activity: str | None) -> str | None:
    """Return the CRIC status activity that applies to a pilot storage activity.

    Args:
        activity: Storage activity name (key in ``queuedata.astorages``), e.g. ``write_lan_analysis``.

    Returns:
        ``read_lan``, ``read_wan`` or ``write_lan``, or ``None`` if the status is not used for the activity.
    """
    return STATUS_ACTIVITIES.get(activity or '')


def parse_rse_status(data: Any, rses: Iterable[str] | None = None) -> dict:
    """Extract the status value per RSE and activity from the CRIC ``ddmendpointstatus`` data.

    Malformed entries are skipped.

    Args:
        data: Decoded CRIC JSON (dict of RSE name to activities).
        rses: Only keep these RSEs (``None`` keeps all).

    Returns:
        Dict ``{rse: {activity: {'value': .., 'provider': .., 'reason': ..}}}``.
    """
    if not isinstance(data, dict):
        return {}

    wanted = set(rses) if rses is not None else None
    status = {}
    for rse, activities in data.items():
        if (wanted is not None and rse not in wanted) or not isinstance(activities, dict):
            continue
        for activity, entry in activities.items():
            current = entry.get('status') if isinstance(entry, dict) else None
            if not isinstance(current, dict) or not current.get('value'):
                continue
            status.setdefault(rse, {})[activity] = {'value': str(current.get('value')).upper(),
                                                    'provider': current.get('provider') or '',
                                                    'reason': current.get('reason') or ''}

    return status


def get_status_url() -> str:
    """Return the configured URL (template) of the RSE status API, or an empty string when not configured.

    The ``RSESTATUS_SERVER_URL`` environment variable has precedence over ``[Information] rsestatus_url``.

    Returns:
        URL string, possibly containing a ``{ddmendpoint}`` placeholder.
    """
    url = os.environ.get(URL_ENV)
    if url is None:
        url = getattr(config.Information, 'rsestatus_url', '') or ''

    return url.strip()


def get_status_urls(rses: Iterable[str]) -> list:
    """Return the URLs to download the status of the given RSEs from.

    With a ``{ddmendpoint}`` placeholder there is one URL per RSE (CRIC filter ``ddmendpoint=<RSE>``),
    otherwise the single URL returns the status of all RSEs.

    Args:
        rses: RSEs of interest.

    Returns:
        List of URLs; empty when the status is not configured.
    """
    url = get_status_url()
    if not url:
        return []
    if RSE_PLACEHOLDER not in url:
        return [url]

    return [url.replace(RSE_PLACEHOLDER, quote(rse, safe='')) for rse in dict.fromkeys(rses)]


def get_timeout() -> int:
    """Return the time-out of the RSE status download.

    Returns:
        ``[Information] rsestatus_timeout`` in seconds, or :data:`DEFAULT_TIMEOUT`.
    """
    try:
        timeout = int(getattr(config.Information, 'rsestatus_timeout', DEFAULT_TIMEOUT))
    except (TypeError, ValueError):
        timeout = DEFAULT_TIMEOUT

    return timeout if timeout > 0 else DEFAULT_TIMEOUT


def download(url: str, timeout: int) -> str | None:
    """Download the RSE status with X.509 authentication (CRIC API).

    Uses urllib first; when urllib TLS is known to be broken on this node, curl is tried as well.

    Args:
        url: Status URL.
        timeout: Socket time-out in seconds (urllib).

    Returns:
        Response text, or ``None`` on failure.
    """
    ok, text = https.send_x509_request(url, timeout=timeout)
    if ok:
        return text
    logger.warning(f'failed to download the RSE status from {url}: {text}')

    if https.urllib_tls_broken():
        res = https.request(url, method='GET', x509=True, plain=True)
        if isinstance(res, str) and res and not res.startswith('failed to send request'):
            return res
        logger.warning(f'failed to download the RSE status with curl: {str(res)[:512]}')

    return None


def fetch(url: str) -> dict | None:
    """Return the parsed status from a URL, downloaded unless a download is less than :data:`CACHE_TIME` seconds old.

    Failures are cached too, so that a slow or broken CRIC delays a stage-out only once.

    Args:
        url: Status URL.

    Returns:
        Parsed status dict (see :func:`parse_rse_status`), or ``None`` if it could not be downloaded or parsed.
    """
    now = time.time()
    cached = _cache.get(url)
    if cached and now - cached[0] < CACHE_TIME:
        return cached[1]

    status = None
    text = download(url, get_timeout())
    if text is not None:
        try:
            data = json.loads(text)
        except ValueError as exc:
            logger.warning(f'failed to parse the RSE status from {url}: {exc} (content: {text[:256]})')
        else:
            if isinstance(data, dict):
                status = parse_rse_status(data)
            else:
                logger.warning(f'unexpected RSE status from {url}: {text[:256]}')
    _cache[url] = (now, status)

    return status


def get_rse_status(rses: Iterable[str]) -> dict:
    """Return the current CRIC status of the given RSEs.

    If the status of any of the RSEs cannot be downloaded, no status is returned (the
    remaining RSEs are not tried), so that the configured order is kept.

    Args:
        rses: RSEs of interest.

    Returns:
        Dict ``{rse: {activity: {'value': .., 'provider': .., 'reason': ..}}}``; RSEs that are fully
        available are missing, and the dict is empty when the status is not configured or not available.
    """
    rses = list(rses)
    status = {}
    for url in get_status_urls(rses):
        result = fetch(url)
        if result is None:
            return {}
        status.update(result)

    return {rse: status[rse] for rse in rses if rse in status}


def get_value(status: dict, rse: str, activity: str) -> str:
    """Return the status value of an RSE for a CRIC status activity.

    Args:
        status: Status dict as returned by :func:`get_rse_status`.
        rse: RSE name.
        activity: CRIC status activity, e.g. ``write_lan``.

    Returns:
        ``ON``, ``TEST``, ``OFF`` (or any other value published by CRIC); ``ON`` when not listed.
    """
    return ((status.get(rse) or {}).get(activity) or {}).get('value') or VALUE_ON


def get_rank(rse: str, activity: str, status: dict, mode: str = DEFAULT_ORDER) -> int:
    """Return the rank of an RSE for a storage activity (lower ranks are tried first).

    Args:
        rse: RSE name.
        activity: Pilot storage activity, e.g. ``write_lan`` or ``pl``.
        status: Status dict as returned by :func:`get_rse_status`.
        mode: Ordering mode (see :func:`get_order_mode`).

    Returns:
        :data:`RANK_ON`, :data:`RANK_TEST` or :data:`RANK_OFF`.
    """
    status_activity = get_status_activity(activity)
    if mode == ORDER_OFF or not status_activity:
        return RANK_ON

    if get_value(status, rse, status_activity) == VALUE_OFF:
        return RANK_OFF

    if mode == ORDER_TEST:
        activities = [status_activity, READ_WAN] if status_activity == WRITE_LAN else [status_activity]
        if any(get_value(status, rse, act) == VALUE_TEST for act in activities):
            return RANK_TEST

    return RANK_ON


def order_rses(rses: Iterable[str], activity: str, status: dict, mode: str = DEFAULT_ORDER) -> list:
    """Order RSEs by status, keeping the configured order among RSEs of the same rank.

    Args:
        rses: RSE names in their configured order.
        activity: Pilot storage activity, e.g. ``read_lan`` or ``write_lan``.
        status: Status dict as returned by :func:`get_rse_status`.
        mode: Ordering mode (see :func:`get_order_mode`).

    Returns:
        New list of RSE names.
    """
    return sorted(rses, key=lambda rse: get_rank(rse, activity, status, mode))


def describe(rses: Iterable[str], activity: str, status: dict) -> str:
    """Describe the status of RSEs for a log message.

    Args:
        rses: RSE names.
        activity: Pilot storage activity.
        status: Status dict as returned by :func:`get_rse_status`.

    Returns:
        String like ``A=OFF (DOWNTIME), B=ON``.
    """
    status_activity = get_status_activity(activity) or activity
    parts = []
    for rse in rses:
        entry = (status.get(rse) or {}).get(status_activity) or {}
        value = entry.get('value') or VALUE_ON
        parts.append(f'{rse}={value} ({entry["provider"]})' if entry.get('provider') else f'{rse}={value}')

    return ', '.join(parts)
