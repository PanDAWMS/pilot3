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
# Authors
# - Paul Nilsson, paul.nilsson@cern.ch, 2026

"""Unit tests for the PanDA server host name randomization and the --no-server-randomization option.

By default the pilot replaces pandaserver.cern.ch with the host name of a randomly chosen server behind the
alias (e.g. aipanda094.cern.ch). On ALCF, the squid proxy on the compute nodes only allows pandaserver.cern.ch,
so all server requests failed. The pilot option --no-server-randomization keeps pandaserver.cern.ch.
"""

import os
import sys
import tempfile
import unittest
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from unittest.mock import patch

from pilot.common.pilotcache import get_pilot_cache
from pilot.util import https

REPO_ROOT = Path(https.__file__).resolve().parents[2]
ALIAS_URL = 'https://pandaserver.cern.ch'
RANDOM_HOST = 'aipanda094.cern.ch'
# what socket.getaddrinfo() returns for the alias: (family, type, proto, canonname, (address, port))
ADDRINFO = [(2, 1, 6, '', ('188.184.0.94', 25443)), (2, 1, 6, '', ('188.184.0.95', 25443))]


def load_module(name: str, filename: str):
    """Load a top-level pilot module (arguments.py, pilot.py) under a name that does not clash with the pilot package.

    Args:
        name: Module name to register the loaded module under.
        filename: File name relative to the repository root.

    Returns:
        The loaded module.
    """
    spec = spec_from_file_location(name, REPO_ROOT / filename)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def parse_args(*options: str):
    """Parse a pilot command line with the real argument parser.

    Args:
        *options: Pilot options in addition to the mandatory ones.

    Returns:
        argparse.Namespace: The parsed arguments.
    """
    arguments = load_module('pilot_arguments_under_test', 'arguments.py')
    argv = ['pilot.py', '--pilot-user', 'generic', '-q', 'ALCF_TEST', *options]
    with patch.object(sys, 'argv', argv):
        return arguments.get_args()


class ServerRandomizationTestCase(unittest.TestCase):
    """Base class: snapshots the pilot cache and mocks the DNS lookups."""

    def setUp(self):
        """Snapshot the pilot cache and mock DNS resolution and the global socket timeout."""
        self._cache_snapshot = dict(vars(get_pilot_cache()))
        self.getaddrinfo = patch.object(https.socket, 'getaddrinfo', return_value=ADDRINFO).start()
        self.getfqdn = patch.object(https.socket, 'getfqdn', return_value=RANDOM_HOST).start()
        patch.object(https.socket, 'setdefaulttimeout').start()

    def tearDown(self):
        """Stop the mocks and restore the pilot cache."""
        patch.stopall()
        cache = get_pilot_cache()
        vars(cache).clear()
        vars(cache).update(self._cache_snapshot)


class TestGetPandaServer(ServerRandomizationTestCase):
    """get_panda_server() with randomization enabled and disabled."""

    def test_cache_default_is_enabled(self):
        """A fresh pilot cache has randomization enabled, i.e. the previous behaviour is kept by default."""
        # a new instance of the cache class (the singleton itself must not be replaced)
        fresh_cache = type(get_pilot_cache())()
        self.assertTrue(fresh_cache.randomize_server)

    def test_randomized_by_default(self):
        """The alias is replaced with the host name of one of the servers behind it."""
        get_pilot_cache().randomize_server = True
        self.assertEqual(https.get_panda_server(ALIAS_URL, 25443), f'https://{RANDOM_HOST}:25443')
        self.getaddrinfo.assert_called_once()

    def test_disabled_keeps_alias(self):
        """With randomization disabled, the alias is kept and no DNS lookup is made."""
        get_pilot_cache().randomize_server = False
        self.assertEqual(https.get_panda_server(ALIAS_URL, 25443), 'https://pandaserver.cern.ch:25443')
        self.getaddrinfo.assert_not_called()
        self.getfqdn.assert_not_called()

    def test_disabled_keeps_alias_from_config(self):
        """The config default URL (empty --url) is also kept when randomization is disabled."""
        get_pilot_cache().randomize_server = False
        with patch.object(https.config.Pilot, 'pandaserver', 'https://pandaserver.cern.ch:25443'):
            self.assertEqual(https.get_panda_server('', 25443), 'https://pandaserver.cern.ch:25443')
        self.getaddrinfo.assert_not_called()

    def test_disabled_logs_reason(self):
        """A disabled randomization is visible in the pilot log."""
        get_pilot_cache().randomize_server = False
        with self.assertLogs(https.logger, level='DEBUG') as logs:
            https.get_panda_server(ALIAS_URL, 25443)
        self.assertTrue(any('server randomization is disabled' in line for line in logs.output))

    def test_other_server_never_randomized(self):
        """A server URL that is not the alias is used as given, whether randomization is enabled or not."""
        for enabled in (True, False):
            with self.subTest(randomize_server=enabled):
                get_pilot_cache().randomize_server = enabled
                self.assertEqual(https.get_panda_server('https://aipanda007.cern.ch', 25443),
                                 'https://aipanda007.cern.ch:25443')
        self.getaddrinfo.assert_not_called()

    def test_dns_failure_keeps_alias(self):
        """If the DNS lookup fails, the alias is kept (randomization enabled)."""
        get_pilot_cache().randomize_server = True
        self.getaddrinfo.side_effect = https.socket.gaierror('Name or service not known')
        self.assertEqual(https.get_panda_server(ALIAS_URL, 25443), 'https://pandaserver.cern.ch:25443')

    def test_no_server_update_keeps_alias(self):
        """update_server=False (--noserverupdate) still skips the randomization, as before."""
        get_pilot_cache().randomize_server = True
        self.assertEqual(https.get_panda_server(ALIAS_URL, 25443, update_server=False), 'https://pandaserver.cern.ch:25443')
        self.getaddrinfo.assert_not_called()


class TestServerCommand(ServerRandomizationTestCase):
    """get_server_command() (used for acquire_jobs, tokens, credentials and resource types) honours the option."""

    def test_command_randomized_by_default(self):
        """The acquire_jobs URL uses a randomly chosen server by default."""
        get_pilot_cache().randomize_server = True
        self.assertEqual(https.get_server_command(ALIAS_URL, 25443),
                         f'https://{RANDOM_HOST}:25443/api/v1/pilot/acquire_jobs')

    def test_command_keeps_alias_when_disabled(self):
        """The acquire_jobs URL keeps the alias when randomization is disabled."""
        get_pilot_cache().randomize_server = False
        self.assertEqual(https.get_server_command(ALIAS_URL, 25443),
                         'https://pandaserver.cern.ch:25443/api/v1/pilot/acquire_jobs')
        self.getaddrinfo.assert_not_called()


class TestOption(unittest.TestCase):
    """The --no-server-randomization pilot option."""

    def test_default_is_enabled(self):
        """Without the option, randomization stays enabled."""
        self.assertTrue(parse_args().randomize_server)

    def test_option_disables(self):
        """The option disables randomization."""
        self.assertFalse(parse_args('--no-server-randomization').randomize_server)

    def test_option_does_not_disable_server_updates(self):
        """The option is independent of --noserverupdate (the pilot must still talk to the server)."""
        self.assertTrue(parse_args('--no-server-randomization').update_server)


class TestPilotWiring(ServerRandomizationTestCase):
    """pilot.py stores the option in the pilot cache before the first server URL is built."""

    def _run_set_environment_variables(self, *options: str) -> list:
        """Run pilot.set_environment_variables() for the given options and record the cache state at each server lookup.

        Args:
            *options: Pilot options in addition to the mandatory ones.

        Returns:
            list: The value of pilot_cache.randomize_server at each get_panda_server() call.
        """
        pilot_main = load_module('pilot_main_under_test', 'pilot.py')
        seen = []

        def spy(url, port, update_server=True):  # pylint: disable=unused-argument
            seen.append(get_pilot_cache().randomize_server)
            return 'https://pandaserver.cern.ch:25443'

        with tempfile.TemporaryDirectory() as workdir, \
                patch.dict(os.environ, {}, clear=False):
            args = parse_args('--workdir', workdir, *options)
            args.sourcedir = workdir  # set by pilot.py before set_environment_variables() is called
            with patch.object(pilot_main, 'get_panda_server', side_effect=spy), \
                    patch.object(pilot_main, 'args', args, create=True), \
                    patch.object(pilot_main, 'mainworkdir', workdir, create=True):
                pilot_main.set_environment_variables()
        return seen

    def test_option_reaches_cache_before_first_lookup(self):
        """With the option, the cache says 'disabled' already when PANDA_SERVER_URL is built."""
        get_pilot_cache().randomize_server = True
        self.assertEqual(self._run_set_environment_variables('--no-server-randomization'), [False])

    def test_default_reaches_cache(self):
        """Without the option, the cache says 'enabled' (also after a previous disabled run)."""
        get_pilot_cache().randomize_server = False
        self.assertEqual(self._run_set_environment_variables(), [True])


if __name__ == '__main__':
    unittest.main()
