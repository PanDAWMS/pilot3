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
# - Paul Nilsson, paul.nilsson@cern.ch, 2025-26

"""Persistent memory cache for data structures used by the pilot."""

from functools import lru_cache
from typing import Optional


@lru_cache(maxsize=1)
def get_pilot_cache():
    """Get the dedicated memory cache for the pilot."""
    class PilotCache:
        def __init__(self):
            """Define standard initialization for the cache."""
            self.use_cgroups = None  # for process management
            self.cgroups = {}  # for process management
            self.set_memory_limits = []  # cgroup paths for which a memory limit has been set
            self.set_memory_limits_values = {}  # cgroup path -> limit in kB
            self.oom_baselines = {}  # cgroup path -> memory.events dict, snapshotted at payload start
            self.kernel_log_marks = {}  # job id -> time stamp of the newest kernel log message at payload start
            self.proxy_validity_end = 0  # absolute epoch time (s) when the proxy validity ends
            # path to the payload proxy downloaded and verified during job validation, or None if
            # no payload proxy is required for the current job (see handle_payload_proxy())
            self.payload_proxy = None
            self.stageout_attempts = None
            self.queuedata = None
            self.pilot_version = None
            self.pilot_work_dir = None
            self.pilot_source_dir = None
            self.pilot_home_dir = None
            self.current_job_id = None
            self.current_job_state = None
            self.source_site = None
            self.destination_site = None
            self.resource_types = None
            self.harvester_submitmode = None
            # set if the server refused an acquire_jobs request carrying the target architecture,
            # in which case the pilot stops reporting it
            self.target_architecture_rejected = False
            # OIDC token lifecycle (see pilot.util.tokenlifetime):
            # True once the server rejected the token and an X.509 retry succeeded; PanDA server
            # requests then use X.509 directly until a newer token has been downloaded
            self.token_x509_mode = False
            # True when the most recent PanDA server request was rejected for an authentication
            # reason (token rejected, and no X.509 failover succeeded); cleared by any successful request
            self.token_rejected = False
            # absolute epoch time (s) of the next scheduled token refresh (0 = not scheduled yet)
            self.token_next_refresh = 0
            # ids of jobs whose final server update failed because the token was rejected
            self.token_failed_final_updates = set()
            # True once a TLS handshake made by urllib (Python's own OpenSSL) has timed out. Requests
            # that have a curl fallback then go straight to curl (see pilot.util.https.urllib_tls_broken)
            self.urllib_tls_broken = False
            # False if the pilot should keep pandaserver.cern.ch rather than replacing it with a randomly chosen
            # server host name (pilot option --no-server-randomization; see pilot.util.https.get_panda_server)
            self.randomize_server = True
            # MachineFeatures shutdowntime (epoch s) most recently reported in the log, so that a new or
            # changed value is logged once (see pilot.control.monitor.run_shutdowntime_minute_check)
            self.machinefeatures_shutdowntime = None
            # MachineFeatures shutdowntime (epoch s) that caused the pilot to abort, or None if the pilot
            # was not aborted because of it (see pilot.util.common.get_maxtime_diag)
            self.shutdowntime_reached = None

        def get_pids(self):
            """Get the list of process IDs (PIDs) from the cgroups dictionary.

            Returns:
                list: List of PIDs.
            """
            return list(self.cgroups.keys())

        def add_cgroup(self, key: str, value: str) -> None:
            """Add an entry to the cgroups dictionary.

            Normally, the process id would be used as the key, and a
            typical value will be the path to the cgroup.

            The key value can also be a string that identifies a group of processes,
            such as "subprocesses". This allows for grouping processes under a
            common identifier, which can be useful for monitoring or management purposes.

            Args:
                key: Key for the cgroups entry.
                value: Value for the cgroups entry.
            """
            self.cgroups[key] = value

        def get_cgroup(self, key: str, default: Optional[str] = None) -> Optional[str]:
            """Get an entry from the cgroups dictionary.

            Args:
                key: Key for the cgroups entry.
                default: Value to return if the key doesn't exist.

            Returns:
                Optional[str]: The value associated with the key, or default if the key doesn't exist.
            """
            return self.cgroups.get(key, default)

        def set_oom_baseline(self, key: str, events: dict) -> None:
            """Store a memory.events snapshot to be used as an OOM baseline.

            The cgroup OOM counters in ``memory.events`` are cumulative for the
            lifetime of the cgroup. Since the "subprocesses" cgroup is created
            once per pilot and shared by all payloads and all subprocesses
            launched via ``execute()``, an absolute counter value cannot be
            attributed to the current payload. A snapshot taken at payload start
            allows the post-payload check to work on deltas instead.

            Args:
                key: Key for the baseline entry, normally the cgroup path.
                events: Parsed ``memory.events`` contents (str -> int).
            """
            self.oom_baselines[key] = dict(events) if events else {}

        def get_oom_baseline(self, key: str) -> dict:
            """Get a previously stored memory.events baseline.

            Args:
                key: Key for the baseline entry, normally the cgroup path.

            Returns:
                dict: The stored snapshot, or an empty dict if none was stored.
            """
            return self.oom_baselines.get(key, {})

    return PilotCache()
