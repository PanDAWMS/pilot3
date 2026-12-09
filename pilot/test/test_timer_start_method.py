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

"""Regression tests for time-outs under non-fork multiprocessing start methods.

Production pilot log (Python 3.14, where forkserver is the Linux default)::

    failed to load data from url /cvmfs/atlas.cern.ch/repo/sw/local/etc/cric_pandaqueues.json,
    error: Can't pickle local object <function TimedProcess.run.<locals>._execute at 0x...>
    .. trying to use data from cache=/tmp/atlas_.../agis_schedconf.cvmfs.json

The CVMFS queuedata source therefore always failed, and reap_zombies() raised as well.
Each test runs in a fresh interpreter so the global start method can be set safely.
"""

import os
import subprocess
import sys
import textwrap
import unittest

import pilot

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(pilot.__file__)))
START_METHODS = ('fork', 'forkserver', 'spawn')


def run_with_start_method(method: str, body: str) -> subprocess.CompletedProcess:
    """Run a code snippet in a fresh interpreter with the given global start method.

    Args:
        method: multiprocessing start method to set before running the snippet.
        body: code to run inside main(); it must print 'OK' on success.

    Returns:
        subprocess.CompletedProcess: the finished child interpreter.
    """
    script = (
        "import multiprocessing\n"
        "import sys\n"
        f"sys.path.insert(0, {REPO_ROOT!r})\n"
        "\n"
        "\n"
        "def main():\n"
        f"{textwrap.indent(textwrap.dedent(body), '    ')}\n"
        "\n"
        "\n"
        "if __name__ == '__main__':\n"
        f"    multiprocessing.set_start_method({method!r}, force=True)\n"
        "    main()\n"
    )
    return subprocess.run([sys.executable, '-c', script], capture_output=True, text=True, timeout=60, check=False)


class TestTimerStartMethod(unittest.TestCase):
    """Time-out helpers must work whatever the global multiprocessing start method is."""

    def check(self, body: str):
        """Run body under every start method and require 'OK' on stdout.

        Args:
            body: code snippet to run (see run_with_start_method).
        """
        for method in START_METHODS:
            with self.subTest(start_method=method):
                proc = run_with_start_method(method, body)
                self.assertEqual(proc.returncode, 0, msg=proc.stderr)
                self.assertEqual(proc.stdout.strip().splitlines()[-1:], ['OK'], msg=proc.stdout + proc.stderr)

    def test_default_timer_is_thread_based(self):
        """timeout() without an explicit timer uses TimedThread: no fork, works for local functions, times out."""
        self.check("""
            import time
            from pilot.util.auxiliary import TimeoutException
            from pilot.util.timer import timeout, Timer, TimedProcess, TimedThread

            assert Timer is TimedThread, Timer

            def _fail(*args, **kwargs):
                raise AssertionError('the default timer must not fork')

            TimedProcess.run = _fail

            @timeout(seconds=5)
            def _local(x):
                return x * 2

            @timeout(seconds=1)
            def _slow():
                time.sleep(10)

            assert _local(21) == 42
            try:
                _slow()
            except TimeoutException:
                print('OK')
        """)

    def test_timedprocess_local_function(self):
        """TimedProcess runs a local (unpicklable) function and returns its result."""
        self.check("""
            from pilot.util.timer import timeout, TimedProcess

            @timeout(seconds=10, timer=TimedProcess)
            def _local(x):
                return x * 2

            assert _local(21) == 42
            print('OK')
        """)

    def test_timedprocess_still_times_out(self):
        """TimedProcess still raises TimeoutException for a slow local function."""
        self.check("""
            import time
            from pilot.util.auxiliary import TimeoutException
            from pilot.util.timer import timeout, TimedProcess

            @timeout(seconds=1, timer=TimedProcess)
            def _slow():
                time.sleep(10)

            try:
                _slow()
            except TimeoutException:
                print('OK')
        """)

    def test_load_url_data_reads_local_file(self):
        """load_url_data() reads a local (CVMFS-style) file instead of falling back to the cache."""
        self.check("""
            import json
            import os
            import tempfile
            from pilot.info.dataloader import DataLoader

            tmpdir = tempfile.mkdtemp()
            src = os.path.join(tmpdir, 'cric_pandaqueues.json')
            cache = os.path.join(tmpdir, 'agis_schedconf.cvmfs.json')
            with open(src, 'w', encoding='utf-8') as f:
                json.dump({'QUEUE': {'name': 'QUEUE'}}, f)

            content = DataLoader.load_url_data(url=src, fname=cache, nretry=1, sleep_time=0)
            assert json.loads(content) == {'QUEUE': {'name': 'QUEUE'}}, content
            assert os.path.exists(cache), 'cache file was not written'
            print('OK')
        """)

    def test_load_url_data_does_not_fork(self):
        """load_url_data() reads a local file without starting a child process (thread-based time-out)."""
        proc = run_with_start_method('fork', """
            import json
            import os
            import tempfile
            from pilot.info.dataloader import DataLoader
            from pilot.util.timer import TimedProcess

            def _fail(*args, **kwargs):
                raise AssertionError('TimedProcess must not be used for local file reads')

            TimedProcess.run = _fail

            tmpdir = tempfile.mkdtemp()
            src = os.path.join(tmpdir, 'cric_pandaqueues.json')
            with open(src, 'w', encoding='utf-8') as f:
                json.dump({'QUEUE': {}}, f)

            content = DataLoader.load_url_data(url=src, fname=os.path.join(tmpdir, 'cache.json'), nretry=1, sleep_time=0)
            assert json.loads(content) == {'QUEUE': {}}, content
            print('OK')
        """)
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)
        self.assertEqual(proc.stdout.strip().splitlines()[-1:], ['OK'], msg=proc.stdout + proc.stderr)

    def test_reap_zombies_reaps_in_calling_process(self):
        """reap_zombies() reaps a defunct child of the calling process (it used to run in a forked child)."""
        self.check("""
            import os
            import time
            from pilot.util.processes import reap_zombies

            pid = os.fork()
            if pid == 0:
                os._exit(0)
            time.sleep(0.5)  # child is now a zombie

            reap_zombies()

            try:
                os.waitpid(pid, os.WNOHANG)
            except ChildProcessError:
                print('OK')  # already reaped by reap_zombies()
        """)


if __name__ == "__main__":
    unittest.main()
