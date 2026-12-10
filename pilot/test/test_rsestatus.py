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

"""Unit tests for the RSE status ordering at stage-in/out (ATLASPANDA-1714).

The status entries mirror the CRIC ddmendpointstatus API: only RSEs with a non-default
status are listed, values are ON/TEST/OFF, a downtime switches every activity OFF
(provider DOWNTIME) and failing functional tests set TEST (provider FT).
"""

import json
import os
import tempfile
import types
import unittest
from unittest.mock import MagicMock, patch

from pilot.api.data import StageInClient, StageOutClient
from pilot.control.data import allow_rse_status_ranking, containerised_stage_in, rank_container_destinations
from pilot.info import rsestatus
from pilot.info.filespec import FileSpec


def _entry(rse: str, activity: str, value: str, provider: str, reason: str = '') -> dict:
    """Return one CRIC ddmendpointstatus activity entry."""
    status = {'activity': activity, 'ddmendpoint': rse, 'expiration': None, 'probe': provider,
              'provider': provider, 'reason': reason, 'value': value}
    return {'mode': {'AUTO': {provider: dict(status)}}, 'status': status}


def _downtime(rse: str) -> dict:
    """Return the CRIC entries of an RSE in downtime (all activities OFF)."""
    activities = ('read_lan', 'read_wan', 'write_lan', 'write_wan', 'delete_lan', 'delete_wan', 'third_party_copy')
    return {activity: _entry(rse, activity, 'OFF', 'DOWNTIME', '[ GOCDB ] OUTAGE') for activity in activities}


# reduced from a real CRIC ddmendpointstatus response (2026-12-04)
CRIC_DATA = {
    'FZK-LCG2_DATADISK': _downtime('FZK-LCG2_DATADISK'),
    'FZK-LCG2_SCRATCHDISK': _downtime('FZK-LCG2_SCRATCHDISK'),
    'CERN-PROD_TRIG-DAQ': {'write_lan': _entry('CERN-PROD_TRIG-DAQ', 'write_lan', 'OFF', 'QUOTASPACE', 'Quota exceeded')},
    'NDGF-T1_TEST': {'write_wan': _entry('NDGF-T1_TEST', 'write_wan', 'TEST', 'FT', 'failing functional tests')},
}

DOWN = 'FZK-LCG2_DATADISK'  # write_lan/0 in downtime
UP = 'KIT-T2_DATADISK'  # write_lan/1, not listed => ON
NUCLEUS = 'FZK-LCG2_NUCLEUSDISK'


def _status(**entries: dict) -> dict:
    """Return a parsed status dict: _status(RSE={'write_lan': 'OFF'})."""
    return {rse: {act: {'value': value, 'provider': 'X', 'reason': ''} for act, value in acts.items()} for rse, acts in entries.items()}


def _infosys(astorages: dict, catchall: str = '') -> types.SimpleNamespace:
    """Return a minimal infosys with the given storage associations."""
    queuedata = types.SimpleNamespace(astorages=astorages, catchall=catchall, copytools={'rucio': {}},
                                      acopytools={'default': ['rucio']}, container_type={'middleware': 'container'})
    return types.SimpleNamespace(queuedata=queuedata)


class _CacheTestCase(unittest.TestCase):
    """Reset the module-level status cache around each test."""

    def setUp(self):
        rsestatus.reset_cache()
        self.addCleanup(rsestatus.reset_cache)


class TestOrderMode(unittest.TestCase):
    """RSE_STATUS_ORDER in the queue catchall."""

    def test_default_without_catchall(self):
        self.assertEqual(rsestatus.get_order_mode(None), rsestatus.ORDER_OFFLINE)
        self.assertEqual(rsestatus.get_order_mode(''), rsestatus.ORDER_OFFLINE)
        self.assertEqual(rsestatus.get_order_mode('PARALLEL_TRACES=2 mv_final_destination'), rsestatus.ORDER_OFFLINE)

    def test_modes(self):
        self.assertEqual(rsestatus.get_order_mode('RSE_STATUS_ORDER=off'), rsestatus.ORDER_OFF)
        self.assertEqual(rsestatus.get_order_mode('x=1 RSE_STATUS_ORDER=test y=2'), rsestatus.ORDER_TEST)
        self.assertEqual(rsestatus.get_order_mode('rse_status_order=OFFLINE'), rsestatus.ORDER_OFFLINE)

    def test_unknown_mode_uses_default(self):
        with self.assertLogs('pilot.info.rsestatus', level='WARNING'):
            self.assertEqual(rsestatus.get_order_mode('RSE_STATUS_ORDER=sometimes'), rsestatus.ORDER_OFFLINE)


class TestStatusActivity(unittest.TestCase):
    """Mapping of pilot storage activities to CRIC status activities."""

    def test_write_activities(self):
        for activity in ('write_lan', 'write_lan_analysis', 'w', 'pw', 'pl'):
            self.assertEqual(rsestatus.get_status_activity(activity), 'write_lan', activity)

    def test_read_activities(self):
        for activity in ('read_lan', 'read_lan_analysis', 'pr'):
            self.assertEqual(rsestatus.get_status_activity(activity), 'read_lan', activity)
        self.assertEqual(rsestatus.get_status_activity('read_wan'), 'read_wan')

    def test_unused_activities(self):
        for activity in ('es_events', 'es_events_read', '', None):
            self.assertIsNone(rsestatus.get_status_activity(activity))


class TestParse(unittest.TestCase):
    """Parsing of the CRIC ddmendpointstatus data."""

    def test_parse_real_layout(self):
        status = rsestatus.parse_rse_status(CRIC_DATA)
        self.assertEqual(status[DOWN]['write_lan'], {'value': 'OFF', 'provider': 'DOWNTIME', 'reason': '[ GOCDB ] OUTAGE'})
        self.assertEqual(status['CERN-PROD_TRIG-DAQ']['write_lan']['provider'], 'QUOTASPACE')
        self.assertEqual(status['NDGF-T1_TEST']['write_wan']['value'], 'TEST')
        self.assertEqual(len(status[DOWN]), 7)

    def test_parse_filter(self):
        self.assertEqual(list(rsestatus.parse_rse_status(CRIC_DATA, rses=[DOWN, UP])), [DOWN])

    def test_parse_malformed(self):
        data = {'A': 'nonsense', 'B': {'write_lan': 'x'}, 'C': {'write_lan': {'status': {}}},
                'D': {'write_lan': {'status': {'value': 'off'}}}}
        self.assertEqual(rsestatus.parse_rse_status(data), {'D': {'write_lan': {'value': 'OFF', 'provider': '', 'reason': ''}}})
        self.assertEqual(rsestatus.parse_rse_status(['not', 'a', 'dict']), {})
        self.assertEqual(rsestatus.parse_rse_status(None), {})


class TestUrlAndTimeout(unittest.TestCase):
    """Resolution of the status URL and time-out."""

    def setUp(self):
        patcher = patch.dict(os.environ, {}, clear=False)
        patcher.start()
        self.addCleanup(patcher.stop)
        os.environ.pop(rsestatus.URL_ENV, None)

    @patch('pilot.info.rsestatus.config')
    def test_config_url_without_placeholder(self, mock_config):
        mock_config.Information.rsestatus_url = ' https://cric/api/status/?json '
        self.assertEqual(rsestatus.get_status_url(), 'https://cric/api/status/?json')
        self.assertEqual(rsestatus.get_status_urls(['B', 'A']), ['https://cric/api/status/?json'])

    @patch('pilot.info.rsestatus.config')
    def test_env_overrides_config(self, mock_config):
        mock_config.Information.rsestatus_url = 'https://cric/api/status/?json'
        os.environ[rsestatus.URL_ENV] = ''
        self.assertEqual(rsestatus.get_status_url(), '')
        self.assertEqual(rsestatus.get_status_urls(['A']), [])
        os.environ[rsestatus.URL_ENV] = 'https://other/?json'
        self.assertEqual(rsestatus.get_status_url(), 'https://other/?json')

    @patch('pilot.info.rsestatus.config')
    def test_one_url_per_rse(self, mock_config):
        mock_config.Information.rsestatus_url = 'https://cric/api/status/?json&ddmendpoint={ddmendpoint}'
        self.assertEqual(rsestatus.get_status_urls(['B', 'A', 'B']),
                         ['https://cric/api/status/?json&ddmendpoint=B', 'https://cric/api/status/?json&ddmendpoint=A'])

    def test_default_config_single_url(self):
        # one request for all RSEs: per-RSE requests overloaded CRIC (DDoS complaint, 2026-12-10)
        url = rsestatus.get_status_url()
        self.assertEqual(url, 'https://atlas-cric.cern.ch/api/atlas/ddmendpointstatus/query/?json')
        self.assertEqual(rsestatus.get_status_urls([DOWN, UP, 'FMPHI-UNIBA_SCRATCHDISK']), [url])

    def test_default_cache_time(self):
        self.assertEqual(rsestatus.get_cache_time(), 600)

    @patch('pilot.info.rsestatus.config')
    def test_timeout(self, mock_config):
        mock_config.Information.rsestatus_timeout = '12'
        self.assertEqual(rsestatus.get_timeout(), 12)
        mock_config.Information.rsestatus_timeout = 'soon'
        self.assertEqual(rsestatus.get_timeout(), rsestatus.DEFAULT_TIMEOUT)
        mock_config.Information.rsestatus_timeout = '0'
        self.assertEqual(rsestatus.get_timeout(), rsestatus.DEFAULT_TIMEOUT)

    @patch('pilot.info.rsestatus.config')
    def test_cache_time(self, mock_config):
        mock_config.Information.rsestatus_cache_time = '900'
        self.assertEqual(rsestatus.get_cache_time(), 900)
        mock_config.Information.rsestatus_cache_time = 'later'
        self.assertEqual(rsestatus.get_cache_time(), rsestatus.DEFAULT_CACHE_TIME)
        mock_config.Information.rsestatus_cache_time = '-5'
        self.assertEqual(rsestatus.get_cache_time(), rsestatus.DEFAULT_CACHE_TIME)


class TestDownload(unittest.TestCase):
    """X.509 download with curl fallback."""

    @patch('pilot.info.rsestatus.https')
    def test_urllib_ok(self, mock_https):
        mock_https.send_x509_request.return_value = (True, '{}')
        self.assertEqual(rsestatus.download('https://cric', 30), '{}')
        mock_https.send_x509_request.assert_called_once_with('https://cric', timeout=30)
        mock_https.request.assert_not_called()

    @patch('pilot.info.rsestatus.https')
    def test_failure_without_curl_fallback(self, mock_https):
        mock_https.send_x509_request.return_value = (False, 'HTTP Error 403')
        mock_https.urllib_tls_broken.return_value = False
        with self.assertLogs('pilot.info.rsestatus', level='WARNING'):
            self.assertIsNone(rsestatus.download('https://cric', 30))
        mock_https.request.assert_not_called()

    @patch('pilot.info.rsestatus.https')
    def test_curl_fallback(self, mock_https):
        mock_https.send_x509_request.return_value = (False, 'handshake timed out')
        mock_https.urllib_tls_broken.return_value = True
        mock_https.request.return_value = '{"A": {}}'
        with self.assertLogs('pilot.info.rsestatus', level='WARNING'):
            self.assertEqual(rsestatus.download('https://cric', 30), '{"A": {}}')
        mock_https.request.assert_called_once_with('https://cric', method='GET', x509=True, plain=True)

    @patch('pilot.info.rsestatus.https')
    def test_curl_fallback_fails(self, mock_https):
        mock_https.send_x509_request.return_value = (False, 'handshake timed out')
        mock_https.urllib_tls_broken.return_value = True
        mock_https.request.return_value = 'failed to send request: curl exit 7'
        with self.assertLogs('pilot.info.rsestatus', level='WARNING'):
            self.assertIsNone(rsestatus.download('https://cric', 30))


def _cric_query(url: str, _timeout: int) -> str:
    """Fake the CRIC API: the ddmendpoint filter returns only that RSE ({} when not listed)."""
    rse = url.split('ddmendpoint=')[1]
    return json.dumps({rse: CRIC_DATA[rse]} if rse in CRIC_DATA else {})


class TestGetRseStatusPerRse(_CacheTestCase):
    """One request per RSE with the ddmendpoint filter."""

    def setUp(self):
        super().setUp()
        patcher = patch('pilot.info.rsestatus.get_status_url', return_value='https://cric/?json&ddmendpoint={ddmendpoint}')
        patcher.start()
        self.addCleanup(patcher.stop)

    @patch('pilot.info.rsestatus.download', side_effect=_cric_query)
    def test_per_rse_and_cached(self, mock_download):
        status = rsestatus.get_rse_status([DOWN, UP])
        self.assertEqual(list(status), [DOWN])
        self.assertEqual(rsestatus.get_value(status, UP, 'write_lan'), 'ON')
        self.assertEqual([call.args[0] for call in mock_download.call_args_list],
                         [f'https://cric/?json&ddmendpoint={DOWN}', f'https://cric/?json&ddmendpoint={UP}'])
        rsestatus.get_rse_status([UP, DOWN])  # log stage-out right after the output: no new download
        self.assertEqual(mock_download.call_count, 2)

    @patch('pilot.info.rsestatus.download', side_effect=[None, json.dumps({})])
    def test_failure_stops_and_keeps_order(self, mock_download):
        with self.assertLogs('pilot.info.rsestatus', level='WARNING'):
            self.assertIsNone(rsestatus.get_rse_status([DOWN, UP]))
        self.assertEqual(mock_download.call_count, 1)  # the remaining RSEs are not tried

    @patch('pilot.info.rsestatus.download', return_value='["unexpected"]')
    def test_unexpected_response(self, _mock_download):
        with self.assertLogs('pilot.info.rsestatus', level='WARNING'):
            self.assertIsNone(rsestatus.get_rse_status([DOWN]))


class TestGetRseStatus(_CacheTestCase):
    """Download, caching and filtering of the status (single URL for all RSEs)."""

    def setUp(self):
        super().setUp()
        patcher = patch('pilot.info.rsestatus.get_status_url', return_value='https://cric/?json')
        patcher.start()
        self.addCleanup(patcher.stop)

    @patch('pilot.info.rsestatus.download', return_value=json.dumps(CRIC_DATA))
    def test_filtered_and_cached(self, mock_download):
        status = rsestatus.get_rse_status([DOWN, UP])
        self.assertEqual(list(status), [DOWN])
        self.assertEqual(rsestatus.get_value(status, DOWN, 'write_lan'), 'OFF')
        self.assertEqual(rsestatus.get_value(status, UP, 'write_lan'), 'ON')
        self.assertEqual(list(rsestatus.get_rse_status(['CERN-PROD_TRIG-DAQ'])), ['CERN-PROD_TRIG-DAQ'])
        self.assertEqual(mock_download.call_count, 1)  # output then log stage-out: one download

    @patch('pilot.info.rsestatus.time')
    @patch('pilot.info.rsestatus.download', return_value=json.dumps(CRIC_DATA))
    def test_downloaded_again_after_cache_time(self, mock_download, mock_time):
        mock_time.time.return_value = 1000.0
        rsestatus.get_rse_status([DOWN])
        mock_time.time.return_value = 1000.0 + rsestatus.DEFAULT_CACHE_TIME - 1
        rsestatus.get_rse_status([DOWN])
        self.assertEqual(mock_download.call_count, 1)
        mock_time.time.return_value = 1000.0 + rsestatus.DEFAULT_CACHE_TIME
        rsestatus.get_rse_status([DOWN])
        self.assertEqual(mock_download.call_count, 2)

    @patch('pilot.info.rsestatus.time')
    @patch('pilot.info.rsestatus.download', return_value=json.dumps(CRIC_DATA))
    def test_one_request_per_cache_period_for_a_multijob_pilot(self, mock_download, mock_time):
        # job 7468711920 then 7469689618 (FMPhI-UNIBA_TEST): stage-in, output and log stage-out, next stage-in
        # used 3 + 2 + 0 + 3 per-RSE requests within 2 minutes; now a single request covers all of them
        read_lan = ['FMPHI-UNIBA_DATADISK', 'FMPHI-UNIBA_SCRATCHDISK', 'IEPSAS-KOSICE_DATADISK']
        write_lan = ['FMPHI-UNIBA_DATADISK', 'IEPSAS-KOSICE_DATADISK']
        for offset, rses in ((0, read_lan), (195, write_lan), (207, write_lan), (238, read_lan), (500, ['A', 'B', 'C', 'D'])):
            mock_time.time.return_value = 1000.0 + offset
            rsestatus.get_rse_status(rses)
        self.assertEqual(mock_download.call_count, 1)

    @patch('pilot.info.rsestatus.time')
    @patch('pilot.info.rsestatus.download', return_value=None)
    def test_failed_download_backs_off_for_cache_time(self, mock_download, mock_time):
        # a failing CRIC (HTTP 503) is not retried by the same pilot before the cache period is over
        mock_time.time.return_value = 1000.0
        with self.assertLogs('pilot.info.rsestatus', level='WARNING') as logs:
            self.assertIsNone(rsestatus.get_rse_status([DOWN]))
        self.assertIn('will not try to download it again for 600 s', '\n'.join(logs.output))
        mock_time.time.return_value = 1000.0 + rsestatus.DEFAULT_CACHE_TIME - 1
        self.assertIsNone(rsestatus.get_rse_status([DOWN]))
        self.assertEqual(mock_download.call_count, 1)
        mock_time.time.return_value = 1000.0 + rsestatus.DEFAULT_CACHE_TIME
        with self.assertLogs('pilot.info.rsestatus', level='WARNING'):
            rsestatus.get_rse_status([DOWN])
        self.assertEqual(mock_download.call_count, 2)

    @patch('pilot.info.rsestatus.download', return_value='<html>login</html>')
    def test_unparsable_response(self, _mock_download):
        with self.assertLogs('pilot.info.rsestatus', level='WARNING'):
            self.assertIsNone(rsestatus.get_rse_status([DOWN]))

    @patch('pilot.info.rsestatus.download', return_value=json.dumps({}))
    def test_nothing_listed_is_not_a_failure(self, _mock_download):
        self.assertEqual(rsestatus.get_rse_status([DOWN, UP]), {})

    @patch('pilot.info.rsestatus.download')
    def test_not_configured(self, mock_download):
        with patch('pilot.info.rsestatus.get_status_url', return_value=''):
            self.assertEqual(rsestatus.get_rse_status([DOWN]), {})
        mock_download.assert_not_called()


class TestCacheFile(_CacheTestCase):
    """Sharing the status with the containerised stage-in script through a file."""

    URL = 'https://cric/?json'

    def setUp(self):
        super().setUp()
        self.tmpdir = tempfile.mkdtemp()
        patcher = patch('pilot.info.rsestatus.get_status_url', return_value=self.URL)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _path(self) -> str:
        return os.path.join(self.tmpdir, rsestatus.CACHE_FILE)

    @patch('pilot.info.rsestatus.download', return_value=json.dumps(CRIC_DATA))
    def test_round_trip_no_second_download(self, mock_download):
        rsestatus.get_rse_status([DOWN, UP])  # the pilot
        rsestatus.export_cache(self.tmpdir)
        rsestatus.reset_cache()  # the script: another process
        rsestatus.import_cache(self.tmpdir)
        self.assertEqual(rsestatus.get_value(rsestatus.get_rse_status([DOWN, UP]), DOWN, 'read_lan'), 'OFF')
        self.assertEqual(mock_download.call_count, 1)

    @patch('pilot.info.rsestatus.download', return_value=json.dumps(CRIC_DATA))
    def test_status_downloaded_by_script_is_kept(self, mock_download):
        rsestatus.export_cache(self.tmpdir)  # the pilot has no status yet
        rsestatus.import_cache(self.tmpdir)  # the script
        rsestatus.get_rse_status([DOWN, UP])
        rsestatus.export_cache(self.tmpdir)
        rsestatus.reset_cache()  # back in the pilot
        rsestatus.import_cache(self.tmpdir, remove=True)
        self.assertFalse(os.path.exists(self._path()))
        rsestatus.get_rse_status([DOWN, UP])  # the stage-out
        self.assertEqual(mock_download.call_count, 1)

    @patch('pilot.info.rsestatus.download', return_value=None)
    def test_failure_is_shared(self, mock_download):
        with self.assertLogs('pilot.info.rsestatus', level='WARNING'):
            rsestatus.get_rse_status([DOWN])
        rsestatus.export_cache(self.tmpdir)
        rsestatus.reset_cache()
        rsestatus.import_cache(self.tmpdir)
        self.assertIsNone(rsestatus.get_rse_status([DOWN]))  # the script does not retry either
        self.assertEqual(mock_download.call_count, 1)

    @patch('pilot.info.rsestatus.time')
    def test_expired_entries_not_exported(self, mock_time):
        mock_time.time.return_value = 1000.0
        rsestatus._cache[self.URL] = (1000.0 - rsestatus.DEFAULT_CACHE_TIME, {})  # pylint: disable=protected-access
        rsestatus.export_cache(self.tmpdir)
        with open(self._path(), encoding='utf-8') as _file:
            self.assertEqual(json.load(_file), {})

    def test_newer_entry_wins(self):
        rsestatus._cache[self.URL] = (2000.0, {'A': {}})  # pylint: disable=protected-access
        with open(self._path(), 'w', encoding='utf-8') as _file:
            json.dump({self.URL: [1000.0, {'B': {}}], 'https://other': [1500.0, None]}, _file)
        rsestatus.import_cache(self.tmpdir)
        self.assertEqual(rsestatus._cache[self.URL], (2000.0, {'A': {}}))  # pylint: disable=protected-access
        self.assertEqual(rsestatus._cache['https://other'], (1500.0, None))  # pylint: disable=protected-access

    def test_malformed_file_and_entries(self):
        with open(self._path(), 'w', encoding='utf-8') as _file:
            json.dump({'a': 'x', 'b': [1.0], 'c': ['t', {}], 'd': [1.0, ['list']], 'e': [3.0, {}]}, _file)
        rsestatus.import_cache(self.tmpdir)
        self.assertEqual(rsestatus._cache, {'e': (3.0, {})})  # pylint: disable=protected-access
        rsestatus.reset_cache()
        with open(self._path(), 'w', encoding='utf-8') as _file:
            _file.write('{broken')
        with self.assertLogs('pilot.info.rsestatus', level='WARNING'):
            rsestatus.import_cache(self.tmpdir, remove=True)
        self.assertEqual(rsestatus._cache, {})  # pylint: disable=protected-access
        self.assertFalse(os.path.exists(self._path()))
        with open(self._path(), 'w', encoding='utf-8') as _file:
            json.dump(['not', 'a', 'dict'], _file)
        rsestatus.import_cache(self.tmpdir)
        self.assertEqual(rsestatus._cache, {})  # pylint: disable=protected-access

    def test_missing_file_and_unwritable_directory(self):
        rsestatus.import_cache(self.tmpdir, remove=True)  # nothing to do, no error
        self.assertEqual(rsestatus._cache, {})  # pylint: disable=protected-access
        with self.assertLogs('pilot.info.rsestatus', level='WARNING'):
            rsestatus.export_cache(os.path.join(self.tmpdir, 'missing'))


class TestRanking(unittest.TestCase):
    """Ranking and ordering of RSEs."""

    def test_off_tried_last_keeping_order(self):
        status = _status(A={'write_lan': 'OFF'}, C={'write_lan': 'OFF'})
        self.assertEqual(rsestatus.order_rses(['A', 'B', 'C', 'D'], 'write_lan', status), ['B', 'D', 'A', 'C'])

    def test_all_off_unchanged(self):
        status = _status(A={'write_lan': 'OFF'}, B={'write_lan': 'OFF'})
        self.assertEqual(rsestatus.order_rses(['A', 'B'], 'write_lan', status), ['A', 'B'])

    def test_test_ignored_by_default(self):
        status = _status(A={'write_lan': 'TEST', 'read_wan': 'TEST'})
        self.assertEqual(rsestatus.order_rses(['A', 'B'], 'write_lan', status), ['A', 'B'])

    def test_test_mode(self):
        status = _status(A={'write_lan': 'TEST'}, B={'write_lan': 'OFF'})
        self.assertEqual(rsestatus.order_rses(['A', 'B', 'C'], 'write_lan', status, rsestatus.ORDER_TEST), ['C', 'A', 'B'])

    def test_test_mode_read_wan_counts_for_destination(self):
        status = _status(A={'read_wan': 'TEST'})
        self.assertEqual(rsestatus.get_rank('A', 'pl', status, rsestatus.ORDER_TEST), rsestatus.RANK_TEST)
        self.assertEqual(rsestatus.get_rank('A', 'read_lan', status, rsestatus.ORDER_TEST), rsestatus.RANK_ON)

    def test_activity_specific(self):
        status = _status(A={'write_lan': 'OFF'})  # e.g. quota exceeded: still readable
        self.assertEqual(rsestatus.get_rank('A', 'read_lan', status), rsestatus.RANK_ON)
        self.assertEqual(rsestatus.get_rank('A', 'write_lan_analysis', status), rsestatus.RANK_OFF)

    def test_mode_off_and_unknown_activity(self):
        status = _status(A={'write_lan': 'OFF'})
        self.assertEqual(rsestatus.get_rank('A', 'write_lan', status, rsestatus.ORDER_OFF), rsestatus.RANK_ON)
        self.assertEqual(rsestatus.get_rank('A', 'es_events', status), rsestatus.RANK_ON)

    def test_describe(self):
        status = rsestatus.parse_rse_status(CRIC_DATA)
        self.assertEqual(rsestatus.describe([DOWN, UP], 'pw', status), f'{DOWN}=OFF (DOWNTIME), {UP}=ON')


class TestPrepareDestinations(_CacheTestCase):
    """Stage-out destination with an unavailable write_lan/0 (ATLASPANDA-1714)."""

    def _client(self, astorages: dict = None, catchall: str = '') -> StageOutClient:
        return StageOutClient(_infosys(astorages or {'write_lan': [DOWN, UP]}, catchall))

    def _prepare(self, client: StageOutClient, ddmendpoint: str = '', activities: list = None, **kwargs) -> FileSpec:
        fspec = FileSpec(filetype='output', lfn='EVNT.pool.root.1', ddmendpoint=ddmendpoint)
        client.prepare_destinations([fspec], activities or ['write_lan', 'w'], **kwargs)
        return fspec

    @patch('pilot.info.rsestatus.get_rse_status', return_value=rsestatus.parse_rse_status(CRIC_DATA))
    def test_downtime_write_lan0_uses_write_lan1(self, _mock):
        fspec = self._prepare(self._client(), rank_by_status=True)
        self.assertEqual((fspec.ddmendpoint, fspec.ddmendpoint_alt), (UP, DOWN))  # the unavailable RSE is still tried last
        self.assertTrue(fspec.is_altstaged)

    @patch('pilot.info.rsestatus.get_rse_status')
    def test_not_ranked_without_permission(self, mock_status):
        fspec = self._prepare(self._client(), rank_by_status=False)
        self.assertEqual((fspec.ddmendpoint, fspec.ddmendpoint_alt), (DOWN, UP))
        self.assertFalse(fspec.is_altstaged)
        mock_status.assert_not_called()

    @patch('pilot.info.rsestatus.get_rse_status', return_value=_status(**{DOWN: {'write_lan': 'OFF'}, UP: {'write_lan': 'OFF'}}))
    def test_all_unavailable_keeps_primary(self, _mock):
        fspec = self._prepare(self._client(), rank_by_status=True)
        self.assertEqual((fspec.ddmendpoint, fspec.ddmendpoint_alt), (DOWN, UP))
        self.assertFalse(fspec.is_altstaged)

    @patch('pilot.info.rsestatus.get_rse_status', return_value=rsestatus.parse_rse_status(CRIC_DATA))
    def test_nucleus_never_promoted(self, _mock):
        client = self._client({'write_lan': [DOWN, NUCLEUS]})
        fspec = self._prepare(client, rank_by_status=True, alt_exclude=[NUCLEUS])
        self.assertEqual(fspec.ddmendpoint, DOWN)
        self.assertFalse(fspec.is_altstaged)

    @patch('pilot.info.rsestatus.get_rse_status', return_value=rsestatus.parse_rse_status(CRIC_DATA))
    def test_server_set_destination(self, _mock):
        down = self._prepare(self._client(), ddmendpoint=DOWN, rank_by_status=True)
        self.assertEqual((down.ddmendpoint, down.ddmendpoint_alt), (UP, DOWN))
        self.assertTrue(down.is_altstaged)
        up = self._prepare(self._client(), ddmendpoint=UP, rank_by_status=True)
        self.assertEqual((up.ddmendpoint, up.ddmendpoint_alt), (UP, DOWN))
        self.assertFalse(up.is_altstaged)

    @patch('pilot.info.rsestatus.get_rse_status', return_value=rsestatus.parse_rse_status(CRIC_DATA))
    def test_non_local_requested_destination(self, _mock):
        fspec = self._prepare(self._client(), ddmendpoint='CERN-PROD_DATADISK', rank_by_status=True)
        self.assertEqual((fspec.ddmendpoint, fspec.ddmendpoint_alt), (UP, 'CERN-PROD_DATADISK'))
        self.assertTrue(fspec.is_altstaged)

    @patch('pilot.info.rsestatus.get_rse_status')
    def test_single_destination_no_download(self, mock_status):
        fspec = self._prepare(self._client({'write_lan': [DOWN]}), rank_by_status=True)
        self.assertEqual(fspec.ddmendpoint, DOWN)
        mock_status.assert_not_called()

    @patch('pilot.info.rsestatus.get_rse_status')
    def test_switched_off_for_queue(self, mock_status):
        fspec = self._prepare(self._client(catchall='RSE_STATUS_ORDER=off'), rank_by_status=True)
        self.assertEqual(fspec.ddmendpoint, DOWN)
        mock_status.assert_not_called()

    @patch('pilot.info.rsestatus.get_rse_status', return_value=_status(**{DOWN: {'write_lan': 'TEST'}}))
    def test_test_status(self, _mock):
        self.assertEqual(self._prepare(self._client(), rank_by_status=True).ddmendpoint, DOWN)
        self.assertEqual(self._prepare(self._client(catchall='RSE_STATUS_ORDER=test'), rank_by_status=True).ddmendpoint, UP)

    @patch('pilot.info.rsestatus.get_rse_status', return_value=rsestatus.parse_rse_status(CRIC_DATA))
    def test_log_activities(self, _mock):
        fspec = self._prepare(self._client(), activities=['pl', 'write_lan', 'w'], rank_by_status=True)
        self.assertEqual(fspec.ddmendpoint, UP)

    @patch('pilot.info.rsestatus.get_rse_status', return_value=rsestatus.parse_rse_status(CRIC_DATA))
    def test_status_of_matched_activity(self, _mock):
        # the status activity follows the astorages entry that was used, not the first requested activity
        fspec = self._prepare(self._client(), activities=['es_events', 'write_lan'], rank_by_status=True)
        self.assertEqual(fspec.ddmendpoint, UP)

    @patch('pilot.info.rsestatus.get_rse_status', return_value={})
    def test_nothing_listed(self, _mock):
        fspec = self._prepare(self._client(), rank_by_status=True)
        self.assertEqual((fspec.ddmendpoint, fspec.ddmendpoint_alt), (DOWN, UP))
        self.assertFalse(fspec.is_altstaged)

    @patch('pilot.info.rsestatus.get_rse_status', return_value=None)
    def test_status_not_available_is_logged_once(self, _mock):
        logger = MagicMock()
        client = StageOutClient(_infosys({'write_lan': [DOWN, UP]}), logger=logger)
        fspecs = [FileSpec(filetype='output', lfn=f'f{index}', ddmendpoint=DOWN) for index in range(3)]  # resolved per file
        client.prepare_destinations(fspecs, ['write_lan', 'w'], rank_by_status=True)
        self.assertEqual([(fspec.ddmendpoint, fspec.ddmendpoint_alt) for fspec in fspecs], [(DOWN, UP)] * 3)
        messages = [call.args[0] for call in logger.info.call_args_list if 'RSE status' in str(call.args[0])]
        self.assertEqual(messages, [f"[write_lan] RSE status is not available - will try RSEs in the configured order {[DOWN, UP]}"])

    @patch('pilot.info.rsestatus.get_rse_status', return_value=rsestatus.parse_rse_status(CRIC_DATA))
    def test_new_order_is_logged_once(self, _mock):
        logger = MagicMock()
        client = StageOutClient(_infosys({'write_lan': [DOWN, UP]}), logger=logger)
        fspecs = [FileSpec(filetype='output', lfn=f'f{index}', ddmendpoint=DOWN) for index in range(3)]  # resolved per file
        client.prepare_destinations(fspecs, ['write_lan', 'w'], rank_by_status=True)
        messages = [call.args[0] for call in logger.info.call_args_list if 'RSE status' in str(call.args[0])]
        self.assertEqual(len(messages), 1)
        self.assertIn('will try RSEs in the order', messages[0])


class TestStageInOrder(_CacheTestCase):
    """Stage-in: replicas on unavailable RSEs are tried last."""

    def _replica(self, *rses: str) -> dict:
        pfns = {f'root://{rse}/f': {'priority': index + 1, 'rse': rse, 'type': 'DISK', 'domain': 'wan'} for index, rse in enumerate(rses)}
        return {'name': 'f', 'scope': 's', 'pfns': pfns}

    @patch('pilot.info.rsestatus.get_rse_status', return_value=rsestatus.parse_rse_status(CRIC_DATA))
    def test_read_lan_order(self, _mock):
        client = StageInClient(_infosys({'read_lan': [DOWN, UP]}))
        fspec = FileSpec(filetype='input', lfn='f', scope='s')
        client.prepare_inputddms([fspec], ['read_lan'])
        self.assertEqual(fspec.inputddms, [UP, DOWN])
        client.add_replicas(fspec, self._replica(DOWN, UP))
        self.assertEqual([rep['ddmendpoint'] for rep in fspec.replicas], [UP, DOWN])

    @patch('pilot.info.rsestatus.get_rse_status', return_value=None)
    def test_read_lan_status_not_available(self, _mock):
        client = StageInClient(_infosys({'read_lan': [DOWN, UP]}))
        fspec = FileSpec(filetype='input', lfn='f', scope='s')
        client.prepare_inputddms([fspec], ['read_lan'])
        self.assertEqual(fspec.inputddms, [DOWN, UP])

    @patch('pilot.info.rsestatus.get_rse_status', return_value=None)
    def test_wan_status_not_available(self, _mock):
        client = StageInClient(_infosys({'read_lan': ['LOCAL_DATADISK']}))
        fspec = FileSpec(filetype='input', lfn='f', scope='s', allow_wan=True)
        client.prepare_inputddms([fspec], ['read_lan'])
        client.add_replicas(fspec, self._replica('FZK-LCG2_SCRATCHDISK', 'LOCAL_DATADISK', UP))
        self.assertEqual([rep['ddmendpoint'] for rep in fspec.replicas], ['LOCAL_DATADISK', 'FZK-LCG2_SCRATCHDISK', UP])

    @patch('pilot.info.rsestatus.get_rse_status')
    def test_stageout_client_does_not_order_inputddms(self, mock_status):
        client = StageOutClient(_infosys({'read_lan': [DOWN, UP]}))
        fspec = FileSpec(filetype='output', lfn='f')
        client.prepare_inputddms([fspec])
        self.assertEqual(fspec.inputddms, [DOWN, UP])
        mock_status.assert_not_called()

    @patch('pilot.info.rsestatus.get_rse_status', return_value=rsestatus.parse_rse_status(CRIC_DATA))
    def test_wan_replicas(self, _mock):
        client = StageInClient(_infosys({'read_lan': ['LOCAL_DATADISK']}))
        fspec = FileSpec(filetype='input', lfn='f', scope='s', allow_wan=True)
        client.prepare_inputddms([fspec], ['read_lan'])
        client.add_replicas(fspec, self._replica('FZK-LCG2_SCRATCHDISK', 'LOCAL_DATADISK', UP))
        self.assertEqual([(rep['ddmendpoint'], rep['domain']) for rep in fspec.replicas],
                         [('LOCAL_DATADISK', 'lan'), (UP, 'wan'), ('FZK-LCG2_SCRATCHDISK', 'wan')])

    @patch('pilot.info.rsestatus.get_rse_status')
    def test_wan_not_ordered_when_not_allowed(self, mock_status):
        client = StageInClient(_infosys({'read_lan': ['LOCAL_DATADISK']}))
        fspec = FileSpec(filetype='input', lfn='f', scope='s', allow_wan=False)
        client.prepare_inputddms([fspec], ['read_lan'])
        client.add_replicas(fspec, self._replica('FZK-LCG2_SCRATCHDISK', 'LOCAL_DATADISK', UP))
        self.assertEqual([rep['ddmendpoint'] for rep in fspec.replicas], ['LOCAL_DATADISK'])
        mock_status.assert_not_called()


class TestControl(_CacheTestCase):
    """Decision and containerised stage-out in the control layer."""

    def _job(self, analysis: bool = False, nucleus: str = '') -> MagicMock:
        job = MagicMock(nucleus=nucleus, workdir='.')
        job.is_analysis.return_value = analysis
        job.infosys = _infosys({'write_lan': [DOWN, UP]})
        return job

    def test_allow_rse_status_ranking(self):
        self.assertTrue(allow_rse_status_ranking(self._job(), True))
        self.assertFalse(allow_rse_status_ranking(self._job(), False))  # altStageOut=off (e.g. pre-merge)
        self.assertFalse(allow_rse_status_ranking(self._job(analysis=True), True))  # production only

    @patch('pilot.info.rsestatus.get_rse_status', return_value=rsestatus.parse_rse_status(CRIC_DATA))
    def test_container_destinations(self, _mock):
        promoted = FileSpec(filetype='output', lfn='a', ddmendpoint='')
        kept = FileSpec(filetype='output', lfn='b', ddmendpoint=UP)
        rank_container_destinations(self._job(), [promoted, kept], ['write_lan', 'w'])
        self.assertEqual((promoted.ddmendpoint, promoted.is_altstaged), (UP, True))
        self.assertEqual((kept.ddmendpoint, kept.is_altstaged), (UP, None))
        self.assertIsNone(getattr(promoted, 'ddmendpoint_alt', None))  # only the destination is handed to the container

    @patch('pilot.info.rsestatus.get_rse_status', return_value={})
    def test_container_destinations_only_replaced_ones(self, _mock):
        # a non-local destination is remapped by the stage-out script itself; only status replacements are copied
        fspec = FileSpec(filetype='output', lfn='a', ddmendpoint='CERN-PROD_DATADISK')
        rank_container_destinations(self._job(), [fspec], ['write_lan', 'w'])
        self.assertEqual((fspec.ddmendpoint, fspec.is_altstaged), ('CERN-PROD_DATADISK', None))

    @patch('pilot.info.rsestatus.get_status_url', return_value='https://cric/?json')
    @patch('pilot.info.rsestatus.download', return_value=json.dumps(CRIC_DATA))
    @patch('pilot.control.data.get_trace_report_variables', return_value=('get_sm', 'LOCAL', 'REMOTE'))
    def test_containerised_stage_in_shares_status(self, _mock_trace, mock_download, _mock_url):
        job = self._job()
        job.workdir = tempfile.mkdtemp()
        cache_file = os.path.join(job.workdir, rsestatus.CACHE_FILE)

        ran = []

        def script(*_args, **_kwargs):
            """The stage-in script: another process, which downloads the status itself."""
            ran.append(True)
            self.assertTrue(os.path.exists(cache_file))
            rsestatus.reset_cache()
            rsestatus.import_cache(job.workdir)
            rsestatus.get_rse_status([DOWN, UP])
            rsestatus.export_cache(job.workdir)
            rsestatus.reset_cache()
            raise RuntimeError('container failed')

        with patch('pilot.control.data.containerise_middleware', side_effect=script), \
                self.assertLogs('pilot.control.data', level='WARNING'):
            containerised_stage_in(job, MagicMock(), 'stage-in')
        self.assertEqual(ran, [True])
        self.assertEqual(mock_download.call_count, 1)  # downloaded by the script
        self.assertFalse(os.path.exists(cache_file))  # removed (not in the log tarball)
        rsestatus.get_rse_status([DOWN, UP])  # the pilot's stage-out uses the status downloaded by the script
        self.assertEqual(mock_download.call_count, 1)

    @patch('pilot.info.rsestatus.get_status_url', return_value='https://cric/?json')
    @patch('pilot.info.rsestatus.download', return_value=json.dumps(CRIC_DATA))
    @patch('pilot.control.data.get_trace_report_variables', return_value=('get_sm', 'LOCAL', 'REMOTE'))
    def test_containerised_stage_in_gets_pilot_status(self, _mock_trace, mock_download, _mock_url):
        job = self._job()
        job.workdir = tempfile.mkdtemp()
        rsestatus.get_rse_status([DOWN, UP])  # downloaded by the pilot (e.g. previous job)
        seen = {}

        def script(*_args, **_kwargs):
            """The stage-in script: another process."""
            rsestatus.reset_cache()
            rsestatus.import_cache(job.workdir)
            seen['status'] = rsestatus.get_rse_status([DOWN, UP])

        with patch('pilot.control.data.containerise_middleware', side_effect=script):
            containerised_stage_in(job, MagicMock(), 'stage-in')
        self.assertEqual(rsestatus.get_value(seen['status'], DOWN, 'read_lan'), 'OFF')
        self.assertEqual(mock_download.call_count, 1)  # the script did not download it again

    @patch('pilot.control.data.StageOutClient', side_effect=RuntimeError('no queuedata'))
    def test_container_destinations_failure(self, _mock):
        fspec = FileSpec(filetype='output', lfn='a', ddmendpoint='')
        with self.assertLogs('pilot.control.data', level='WARNING'):
            rank_container_destinations(self._job(), [fspec], ['write_lan'])
        self.assertEqual(fspec.ddmendpoint, '')


if __name__ == '__main__':
    unittest.main()
