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

"""Unit tests for the job pilot id (GTAG + optional PanDA job id).

Background (Wen Guan, 2026-12-02): the ATLAS and ePIC plugins appended the PanDA job id to a
URL-type GTAG for every site whose name contains "perlmutter". This is needed for Perlmutter
portal submission (logs exported per job under GTAG/<PandaID>) but is wrong for IRI submission
to the same site, where the PanDA monitor then builds broken stdout/stderr/log links. The
behaviour is now overridable per queue with the catchall key PILOTID_ADD_PANDAID=true|false,
while existing Perlmutter queues keep the old behaviour without any CRIC change.
"""

import os
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from pilot.util.auxiliary import (
    add_pandaid_to_pilot_id,
    build_job_pilot_id,
)

GTAG = 'https://portal.nersc.gov/cfs/m2616/pilot/logs/abc123'
PANDAID = 6912345678
PERLMUTTER = 'NERSC_Perlmutter'
PERLMUTTER_IRI = 'NERSC_Perlmutter_IRI'
OTHER_SITE = 'BNL'


class TestAddPandaidToPilotId(unittest.TestCase):
    """Tests for add_pandaid_to_pilot_id()."""

    def test_perlmutter_default_on_without_catchall_key(self):
        """Existing Perlmutter queues need no CRIC change: default stays on."""
        self.assertTrue(add_pandaid_to_pilot_id(PERLMUTTER, ''))
        self.assertTrue(add_pandaid_to_pilot_id(PERLMUTTER, None))
        self.assertTrue(add_pandaid_to_pilot_id('nersc_perlmutter', 'some other=stuff'))

    def test_non_perlmutter_default_off(self):
        """Other sites keep the GTAG unchanged by default."""
        self.assertFalse(add_pandaid_to_pilot_id(OTHER_SITE, ''))
        self.assertFalse(add_pandaid_to_pilot_id(None, None))
        self.assertFalse(add_pandaid_to_pilot_id('', ''))

    def test_iri_queue_opt_out(self):
        """The IRI case: Perlmutter site name, but the queue disables the suffix."""
        for value in ('false', 'False', 'FALSE', 'no', '0'):
            with self.subTest(value=value):
                catchall = f'pilotXcache PILOTID_ADD_PANDAID={value} nopenfiles=4'
                self.assertFalse(add_pandaid_to_pilot_id(PERLMUTTER_IRI, catchall))

    def test_opt_in_for_other_site(self):
        """A queue can enable the suffix on a non-Perlmutter site."""
        for value in ('true', 'True', 'yes', '1'):
            with self.subTest(value=value):
                self.assertTrue(add_pandaid_to_pilot_id(OTHER_SITE, f'pilotid_add_pandaid={value}'))

    def test_unrecognised_value_falls_back_to_default_with_warning(self):
        """A typo in the value must not silently flip the behaviour."""
        with self.assertLogs('pilot.util.auxiliary', level='WARNING') as logs:
            self.assertTrue(add_pandaid_to_pilot_id(PERLMUTTER, 'pilotid_add_pandaid=maybe'))
        self.assertIn('pilotid_add_pandaid', logs.output[0])
        with self.assertLogs('pilot.util.auxiliary', level='WARNING'):
            self.assertFalse(add_pandaid_to_pilot_id(OTHER_SITE, 'pilotid_add_pandaid=maybe'))

    def test_bare_word_is_not_a_setting(self):
        """Only the key=value form counts; a bare word in the catchall is ignored."""
        self.assertTrue(add_pandaid_to_pilot_id(PERLMUTTER, 'pilotid_add_pandaid'))


class TestBuildJobPilotId(unittest.TestCase):
    """Tests for build_job_pilot_id()."""

    def test_perlmutter_unchanged_behaviour(self):
        """Byte-for-byte the same pilot id as before the change for Perlmutter queues."""
        self.assertEqual(build_job_pilot_id(GTAG, PANDAID, PERLMUTTER, ''), f'{GTAG}/{PANDAID}')
        self.assertEqual(build_job_pilot_id(GTAG + '/', PANDAID, PERLMUTTER, ''), f'{GTAG}//{PANDAID}')

    def test_iri_queue_keeps_plain_gtag(self):
        """Wen's IRI test: the pilot id must be the plain GTAG."""
        self.assertEqual(build_job_pilot_id(GTAG, PANDAID, PERLMUTTER_IRI, 'pilotid_add_pandaid=false'), GTAG)

    def test_other_site_keeps_plain_gtag(self):
        """Non-Perlmutter sites are unaffected."""
        self.assertEqual(build_job_pilot_id(GTAG, PANDAID, OTHER_SITE, ''), GTAG)

    def test_non_url_gtag_returned_as_is(self):
        """A non-URL GTAG (incl. the 'unknown' default) is never modified."""
        for gtag in ('unknown', 'abc123', ''):
            with self.subTest(gtag=gtag):
                self.assertEqual(build_job_pilot_id(gtag, PANDAID, PERLMUTTER, 'pilotid_add_pandaid=true'), gtag)

    def test_missing_job_id_returns_plain_gtag(self):
        """Never produce '<GTAG>/None' (old behaviour) when the job id is missing."""
        for job_id in (None, '', 0):
            with self.subTest(job_id=job_id):
                self.assertEqual(build_job_pilot_id(GTAG, job_id, PERLMUTTER, ''), GTAG)

    def test_unset_site_name(self):
        """PILOT_SITENAME unset: no suffix unless the queue asks for it."""
        self.assertEqual(build_job_pilot_id(GTAG, PANDAID, None, ''), GTAG)
        self.assertEqual(build_job_pilot_id(GTAG, PANDAID, None, 'pilotid_add_pandaid=true'), f'{GTAG}/{PANDAID}')


class TestPluginGetPilotId(unittest.TestCase):
    """End-to-end tests of get_pilot_id() in the ATLAS and ePIC plugins (wiring to GTAG and queuedata)."""

    plugins = ('atlas', 'epic')

    def setUp(self):
        """Set GTAG for each test."""
        self._gtag = os.environ.get('GTAG')
        os.environ['GTAG'] = GTAG

    def tearDown(self):
        """Restore GTAG."""
        if self._gtag is None:
            os.environ.pop('GTAG', None)
        else:
            os.environ['GTAG'] = self._gtag

    def _get_pilot_id(self, plugin: str, site_name: str, queuedata: object) -> str:
        """Call the plugin's get_pilot_id() with a patched infosys.

        Args:
            plugin: plugin name (atlas or epic).
            site_name: site name to put in the data dictionary.
            queuedata: queuedata object (or None) to expose via infosys.

        Returns:
            str: pilot id.
        """
        module = __import__(f'pilot.user.{plugin}.common', globals(), locals(), [plugin], 0)
        with patch.object(module, 'infosys', SimpleNamespace(queuedata=queuedata)):
            return module.get_pilot_id({'job_id': PANDAID, 'site_name': site_name})

    def test_perlmutter_default(self):
        """Perlmutter queue without the key: suffix added."""
        for plugin in self.plugins:
            with self.subTest(plugin=plugin):
                pilot_id = self._get_pilot_id(plugin, PERLMUTTER, SimpleNamespace(catchall=''))
                self.assertEqual(pilot_id, f'{GTAG}/{PANDAID}')

    def test_iri_opt_out_via_queuedata(self):
        """IRI queue with PILOTID_ADD_PANDAID=false in catchall: plain GTAG."""
        for plugin in self.plugins:
            with self.subTest(plugin=plugin):
                pilot_id = self._get_pilot_id(plugin, PERLMUTTER_IRI, SimpleNamespace(catchall='PILOTID_ADD_PANDAID=false'))
                self.assertEqual(pilot_id, GTAG)

    def test_missing_queuedata_or_catchall(self):
        """No queuedata or a None catchall falls back to the site-name default."""
        for plugin in self.plugins:
            for queuedata in (None, SimpleNamespace(catchall=None), SimpleNamespace()):
                with self.subTest(plugin=plugin, queuedata=queuedata):
                    self.assertEqual(self._get_pilot_id(plugin, PERLMUTTER, queuedata), f'{GTAG}/{PANDAID}')

    def test_gtag_unset(self):
        """GTAG unset: 'unknown' is returned."""
        os.environ.pop('GTAG', None)
        for plugin in self.plugins:
            with self.subTest(plugin=plugin):
                self.assertEqual(self._get_pilot_id(plugin, PERLMUTTER, SimpleNamespace(catchall='')), 'unknown')


if __name__ == '__main__':
    unittest.main()
