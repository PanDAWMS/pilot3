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

"""ATLASPANDA-1912: metadata trust, per-payload file and container handoff."""

import copy
import json
import os
import shlex
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from pilot.control.payloads import eventservice, generic
from pilot.info import InfoService, JobData, JobInfoProvider
from pilot.info.extinfo import ExtInfoProvider
from pilot.test.test_alrb_cont_chome import _make_job
from pilot.user.atlas import container, inference
from pilot.util.config import config


QUEUE = 'TEST_GOEGRID'
GOEGRID = {'flavour': 'Triton', 'name': 'GoeGrid-Inference', 'endpoint': '10.255.1.95',
           'port': 8001, 'use_ssl': False, 'auth': ['none']}
MWT2 = {'flavour': 'Triton', 'endpoint': 'triton.af.uchicago.edu', 'port': 443,
        'use_ssl': True, 'auth': ['token']}
EXPECTED = {'schema_version': 1, 'inference_service': {
    'type': 'triton', 'endpoint': '10.255.1.95', 'port': 8001, 'use_ssl': False, 'timeout': 0.0,
    'authentication_method': 'none'}}
# Reconstructed from Baida's 4 December report, not a byte-for-byte CRIC export.
CRIC_GOEGRID = {'flavour': 'Triton', 'endpoint': '10.255.1.95:8001', 'auth': []}


def metadata(service):
    """Construct the provisional CRIC association shape from the handover."""
    return {'inference': [copy.deepcopy(service)]}


class TestResolver(unittest.TestCase):
    """Strict schema validation; no connection/auth guessing or credential delivery."""

    def test_exact_baseline(self):
        """Normalize the complete unauthenticated GoeGrid fixture."""
        self.assertEqual(inference.resolve_inference_service(metadata(GOEGRID)).as_athena_json(), EXPECTED)

    def test_combined_endpoint(self):
        """Normalize combined DNS/IPv4 endpoints without a separate port."""
        for host in ('10.255.1.95', 'inference.example'):
            for explicit_port in ({}, {'port': 8001}):
                service = dict(GOEGRID, endpoint=host + ':8001')
                service.pop('port')
                service.update(explicit_port)
                resolved = inference.resolve_inference_service(metadata(service))
                self.assertEqual((resolved.endpoint, resolved.port), (host, 8001))
                self.assertEqual(resolved.as_athena_json()['inference_service']['authentication_method'], 'none')

    def test_combined_endpoint_invalid(self):
        """Reject conflicting ports, URLs, credentials, malformed ports and IPv6."""
        cases = ('host:', 'host:0', 'host:65536', 'host:-1', 'host:8.0', 'host: 8001', 'host:８００１',
                 'host:8001/path', 'https://host:8001', 'user@host:8001', '[::1]:8001', 'host:8001:8001')
        for endpoint in cases:
            service = dict(GOEGRID, endpoint=endpoint)
            service.pop('port')
            with self.subTest(endpoint=endpoint), self.assertRaises(inference.InferenceConfigurationError):
                inference.resolve_inference_service(metadata(service))
        for port in (443, '8001', True, None, 8001.0):
            service = dict(GOEGRID, endpoint='host:8001', port=port)
            with self.subTest(port=port), self.assertRaisesRegex(inference.InferenceConfigurationError, 'conflicting'):
                inference.resolve_inference_service(metadata(service))

    def test_cric_reported_shape(self):
        """Normalize the reported CRIC shape under the proposed auth-list convention."""
        self.assertEqual(inference.resolve_inference_service(metadata(CRIC_GOEGRID)).as_athena_json(), EXPECTED)
        for auth_policy in ([], ['none']):
            service = dict(CRIC_GOEGRID, use_ssl=False, auth=auth_policy)
            self.assertEqual(inference.resolve_inference_service(metadata(service)).as_athena_json(), EXPECTED)

    def test_transport_marker(self):
        """A use_ssl marker enables TLS without becoming an authentication method."""
        for auth in (['use_ssl'], ['none', 'use_ssl']):
            service = inference.resolve_inference_service(metadata(dict(CRIC_GOEGRID, auth=auth)))
            self.assertTrue(service.use_ssl)
            self.assertEqual(service.authentication_method, 'none')
            self.assertTrue(service.as_athena_json()['inference_service']['use_ssl'])
        service = inference.resolve_inference_service(metadata(dict(CRIC_GOEGRID, auth=['token', 'use_ssl'])))
        self.assertTrue(service.use_ssl)
        self.assertEqual(service.authentication_method, 'token')
        with self.assertRaisesRegex(inference.InferenceConfigurationError, 'ATLASPANDA-1730'):
            service.as_athena_json()

    def test_transport_conflicts(self):
        """Reject explicit contradictions, duplicate markers and cleartext token policy."""
        cases = ({'auth': ['use_ssl'], 'use_ssl': False}, {'auth': ['use_ssl', 'use_ssl']},
                 {'auth': ['token']}, {'auth': ['token'], 'use_ssl': False},
                 {'auth': [], 'authentication_method': 'token'}, {'auth': ['use_ssl'], 'authentication_method': 'token'})
        for policy in cases:
            with self.subTest(policy=policy), self.assertRaises(inference.InferenceConfigurationError):
                inference.resolve_inference_service(metadata(dict(CRIC_GOEGRID, **policy)))
        service = dict(CRIC_GOEGRID, auth=['use_ssl'], use_ssl=True)
        self.assertTrue(inference.resolve_inference_service(metadata(service)).use_ssl)

    def test_missing_policy_is_not_empty_policy(self):
        """Missing auth must not be interpreted as a deliberately empty list."""
        service = dict(CRIC_GOEGRID)
        service.pop('auth')
        with self.assertRaisesRegex(inference.InferenceConfigurationError, 'TLS policy'):
            inference.resolve_inference_service(metadata(service))
        with self.assertRaisesRegex(inference.InferenceConfigurationError, 'authentication'):
            inference.resolve_inference_service(metadata(dict(service, use_ssl=False)))

    def test_no_service(self):
        """Both missing association and explicit empty list mean no advertised service."""
        for value in ({}, {'inference': []}):
            self.assertIsNone(inference.resolve_inference_service(value))

    def test_token_service_parsed_but_never_serialized(self):
        """MWT2 transport settings can be validated independently of P3."""
        service = inference.resolve_inference_service(metadata(MWT2))
        self.assertEqual((service.endpoint, service.port, service.use_ssl, service.authentication_method),
                         ('triton.af.uchicago.edu', 443, True, 'token'))
        with self.assertRaisesRegex(inference.InferenceConfigurationError, 'ATLASPANDA-1730'):
            service.as_athena_json()

    def test_explicit_auth_selection(self):
        """An explicit trusted policy can disambiguate supported methods."""
        service = inference.resolve_inference_service(
            metadata(dict(MWT2, auth=['token', 'x509'], authentication_method='token')))
        self.assertEqual(service.authentication_method, 'token')
        service = inference.resolve_inference_service(metadata(dict(GOEGRID, auth=[], authentication_method='none')))
        self.assertEqual(service.as_athena_json(), EXPECTED)

    def test_tls_independent_of_port_and_auth(self):
        """Neither port 443 nor TLS alone implies bearer authentication."""
        for port, tls in ((443, False), (8001, True)):
            service = inference.resolve_inference_service(metadata(dict(GOEGRID, port=port, use_ssl=tls)))
            self.assertEqual((service.port, service.use_ssl, service.authentication_method), (port, tls, 'none'))

    def test_invalid_associations(self):
        """Reject non-list, multiple, null and non-object entries."""
        for value in (None, {}, [None], [GOEGRID, MWT2], [GOEGRID, GOEGRID]):
            with self.subTest(value=value), self.assertRaises(inference.InferenceConfigurationError):
                inference.resolve_inference_service({'inference': value})

    def test_missing_fields(self):
        """Current incomplete CRIC examples cannot be assumed usable."""
        for key in ('flavour', 'endpoint', 'port', 'auth'):
            incomplete = dict(GOEGRID)
            incomplete.pop(key)
            with self.subTest(key=key), self.assertRaises(inference.InferenceConfigurationError):
                inference.resolve_inference_service(metadata(incomplete))

    def test_invalid_field_types_and_values(self):
        """Reject coercion, malformed endpoints, conflicts and non-finite numerics."""
        cases = {'flavour': ['KServe', None], 'endpoint': ['https://user:secret@host', 'host:443', 'host/path',
                 'host\nsecret', '999.1.1.1', '', 3, '::1'], 'port': [0, -1, 65536, '8001', True, 8001.0],
                 'use_ssl': ['false', 0, None], 'timeout': [-1, True, '0', float('nan'), float('inf'), 10**400],
                 'auth': [None, 'none', ['token', 'x509'], ['none', 'token'], ['none', 'none'], ['bogus'], [{}]],
                 'authentication_method': ['token', 'bogus', None]}
        for field, values in cases.items():
            for value in values:
                with self.subTest(field=field, value=value), self.assertRaises(inference.InferenceConfigurationError):
                    inference.resolve_inference_service(metadata(dict(GOEGRID, **{field: value})))


class TestJobActivation(unittest.TestCase):
    """The server job definition, not arbitrary job parameters, requests IaaS."""

    def test_strict_server_boolean(self):
        """Only a literal boolean true activates IaaS; absent means disabled."""
        self.assertFalse(JobData({}).use_iaas)
        self.assertTrue(JobData({'useIaaS': True}).use_iaas)
        self.assertFalse(JobData({'useIaaS': False}).use_iaas)
        for raw in ('true', 'false', 1, 0, None, [], {}, 'DO-NOT-LOG'):
            with self.subTest(raw=raw), self.assertLogs('pilot.info.jobdata', level='WARNING') as logs:
                self.assertFalse(JobData({'useIaaS': raw}).use_iaas)
            self.assertIn('expected boolean', '\n'.join(logs.output))
            self.assertNotIn('DO-NOT-LOG', '\n'.join(logs.output))

    def test_reload_resets_activation(self):
        """Reloading data never retains an earlier job's true setting."""
        job = JobData({'useIaaS': True})
        job.load({})
        self.assertFalse(job.use_iaas)
        self.assertFalse(JobData({'use_iaas': True}).use_iaas)
        self.assertTrue(JobData({'use_iaas': True}, use_kmap=False).use_iaas)


class TestTrustAndFiles(unittest.TestCase):
    """Drive real InfoService/JobInfoProvider merging and payload file creation."""

    def setUp(self):
        """Prepare worker-level trusted CRIC and job-level override fixtures."""
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.workdir = Path(self.temp.name)
        self.path = self.workdir / inference.FILENAME
        self.external_record = {'nickname': QUEUE, **metadata(GOEGRID)}
        self.ext = ExtInfoProvider()
        self.sched = patch.object(self.ext, 'load_schedconfig_data', side_effect=lambda *a, **k: {QUEUE: self.external_record})
        self.sched.start()
        self.addCleanup(self.sched.stop)
        for name, result in (('load_queuedata', {QUEUE: {'nickname': QUEUE}}), ('resolve_storage_data', {})):
            mock = patch.object(self.ext, name, return_value=result)
            mock.start()
            self.addCleanup(mock.stop)
        self.conf = Mock()
        self.conf.resolve_schedconf_sources.return_value = ['CRIC']
        self.conf.resolve_queuedata.return_value = {}
        self.conf.resolve_storage_data.return_value = {}
        self.worker = InfoService()
        self.worker.init(QUEUE, self.conf, self.ext)
        scope = patch.object(inference, 'infosys', self.worker)
        scope.start()
        self.addCleanup(scope.stop)

    def make_job(self, override=None, requested=True):
        """Use actual JobData parsing of --overwriteQueueData, not manual injection."""
        params = '--overwriteQueueData ' + shlex.quote(repr(override or {}))
        data = {'jobPars': params}
        if requested is not None:
            data['useIaaS'] = requested
        job = JobData(data)
        job.workdir = str(self.workdir)
        job.infosys = InfoService()
        job.infosys.init(QUEUE, self.conf, self.ext, JobInfoProvider(job))
        return job

    def read(self):
        """Read the generated Athena document."""
        return json.loads(self.path.read_text())

    def test_worker_snapshot_logging(self):
        """Report effective catchall activation without exposing unrelated values."""
        secret = 'DO-NOT-LOG-CATCHALL'
        self.external_record['catchall'] = f'other={secret},iaas_validation'
        with self.assertLogs('pilot.info.infoservice', level='INFO') as logs:
            self.worker.init(QUEUE, self.conf, self.ext)
        output = '\n'.join(logs.output)
        self.assertIn('source=external-provider (before overrides)', output)
        self.assertIn('catchall_present=True catchall_is_string=True catchall_nonempty=True', output)
        self.assertIn('iaas_validation=True inference_present=True inference_entries=1', output)
        self.assertNotIn(secret, output)
        self.external_record.pop('catchall')
        self.external_record.pop('inference')
        self.conf.resolve_queuedata.return_value = {QUEUE: {'catchall': 'iaas_validation'}}
        with self.assertLogs('pilot.info.infoservice', level='INFO') as logs:
            self.worker.init(QUEUE, self.conf, self.ext)
        output = '\n'.join(logs.output)
        self.assertIn('catchall_present=False catchall_is_string=False catchall_nonempty=False', output)
        self.assertIn('iaas_validation=False inference_present=False', output)

    def test_external_field_provenance_logging(self):
        """Identify a primary queuedata catchall overriding full schedconfig."""
        self.external_record['catchall'] = 'iaas_validation'
        with patch.object(self.ext, 'load_queuedata', return_value={QUEUE: {'catchall': 'other=DO-NOT-LOG'}}), \
                self.assertLogs('pilot.info', level='INFO') as logs:
            self.worker.init(QUEUE, self.conf, self.ext)
        output = '\n'.join(logs.output)
        self.assertIn('field=catchall queuedata_present=True schedconfig_present=True', output)
        self.assertIn('field=inference queuedata_present=False schedconfig_present=True', output)
        self.assertIn('iaas_validation=False inference_present=True', output)
        self.assertNotIn('DO-NOT-LOG', output)
        self.assertFalse(self.worker.iaas_validation)

    def test_activation_logging(self):
        """Explain both disabled and validation-enabled job decisions at INFO."""
        job = self.make_job({'catchall': 'iaas_validation'}, requested=None)
        with self.assertLogs(inference.logger, level='INFO') as logs:
            self.assertFalse(inference.prepare_job_inference(job))
        output = '\n'.join(logs.output)
        self.assertIn('useIaaS=False iaas_validation=False', output)
        self.assertIn('IaaS configuration skipped: neither useIaaS nor trusted PQ catchall', output)
        self.external_record['catchall'] = 'iaas_validation'
        self.worker.init(QUEUE, self.conf, self.ext)
        with self.assertLogs(inference.logger, level='INFO') as logs:
            self.assertTrue(inference.prepare_job_inference(job))
        output = '\n'.join(logs.output)
        self.assertIn('useIaaS=False iaas_validation=True', output)
        self.assertIn('validation_required=True', output)
        self.assertIn(f'prepared {self.path}', output)
        self.assertIn('use_ssl=False, authentication_method=none', output)
        self.assertEqual(self.read(), EXPECTED)

    def test_validation_failure_logging(self):
        """Give an explicit non-secret diagnostic when strict validation blocks launch."""
        self.external_record['catchall'] = 'iaas_validation'
        self.external_record['inference'] = [dict(CRIC_GOEGRID, endpoint='DO-NOT-LOG:invalid')]
        self.worker.init(QUEUE, self.conf, self.ext)
        with self.assertLogs(inference.logger, level='ERROR') as logs, \
                self.assertRaises(inference.InferenceConfigurationError):
            inference.prepare_job_inference(self.make_job(requested=False))
        output = '\n'.join(logs.output)
        self.assertIn('IaaS validation failed; payload launch blocked: invalid inference endpoint port', output)
        self.assertNotIn('DO-NOT-LOG', output)
        self.assertFalse(self.path.exists())

    def test_disabled_jobs_ignore_queue_and_job_overrides(self):
        """Ordinary jobs neither resolve service metadata nor leave a stale JSON."""
        for requested in (None, False, 'true', 1):
            job = self.make_job({'useIaaS': True, 'use_iaas': True, 'inference': [GOEGRID]}, requested=requested)
            self.path.write_text('stale')
            with patch.object(self.worker, 'get_inference_metadata') as resolve:
                self.assertFalse(inference.prepare_job_inference(job))
                resolve.assert_not_called()
            self.assertFalse(self.path.exists())

    def test_disabled_symlink_not_followed(self):
        """Disabling IaaS unlinks only the reserved path, not its target."""
        target = self.workdir / 'target'
        target.write_text('unchanged')
        self.path.symlink_to(target)
        self.assertFalse(inference.prepare_job_inference(self.make_job(requested=False)))
        self.assertFalse(self.path.is_symlink())
        self.assertEqual(target.read_text(), 'unchanged')

    def test_requested_legacy_cric_fixture(self):
        """Use actual worker queue resolution with the reported CRIC format."""
        self.external_record['inference'] = [dict(CRIC_GOEGRID)]
        self.worker.init(QUEUE, self.conf, self.ext)
        job = self.make_job()
        self.path.write_text('stale')
        self.assertTrue(inference.prepare_job_inference(job))
        self.assertEqual(self.read(), EXPECTED)
        self.external_record['inference'] = [dict(CRIC_GOEGRID, auth=['use_ssl'])]
        self.worker.init(QUEUE, self.conf, self.ext)
        self.assertTrue(inference.prepare_job_inference(job))
        self.assertTrue(self.read()['inference_service']['use_ssl'])

    def test_developer_validation_gate(self):
        """Only external worker PQ policy bypasses useIaaS, and reinitialization clears it."""
        job = self.make_job({'catchall': 'iaas_validation', 'iaas_validation': True, 'inference': [MWT2]}, requested=False)
        self.assertEqual(job.infosys.queuedata.catchall, 'iaas_validation')
        with patch.dict(os.environ, {'PILOT_IAAS_VALIDATION': 'true', 'PILOT_IAAS_VALIDATION_QUEUE': QUEUE}):
            self.assertFalse(inference.prepare_job_inference(job))
        self.external_record['catchall'] = 'other=1, iaas_validation ,per_core_attr'
        self.worker.init(QUEUE, self.conf, self.ext)
        self.assertTrue(self.worker.iaas_validation)
        job = self.make_job({'catchall': '', 'inference': [MWT2]}, requested=False)
        self.assertTrue(inference.prepare_job_inference(job))
        self.assertEqual(self.read(), EXPECTED)
        self.assertFalse(job.infosys.iaas_validation)
        self.external_record.pop('catchall')
        self.assertTrue(self.worker.iaas_validation)  # worker snapshot is not live mutable metadata
        self.worker.init(QUEUE, self.conf, self.ext)
        self.assertFalse(inference.prepare_job_inference(job))
        self.assertFalse(self.path.exists())

    def test_validation_catchall_matching(self):
        """Only a standalone comma-separated flag activates validation."""
        cases = ('', None, [], True, 'iaas_validation=false', 'iaas_validation=true', 'not_iaas_validation',
                 'iaas_validation_extra', 'other=iaas_validation', "other='a,iaas_validation,b'", "iaas_validation,other='unclosed")
        for catchall in cases:
            with self.subTest(catchall=catchall):
                self.external_record['catchall'] = catchall
                self.worker.init(QUEUE, self.conf, self.ext)
                self.assertFalse(self.worker.iaas_validation)
        for catchall in ('iaas_validation', 'other=1, iaas_validation', "other='a,b',iaas_validation"):
            with self.subTest(catchall=catchall):
                self.external_record['catchall'] = catchall
                self.worker.init(QUEUE, self.conf, self.ext)
                self.assertTrue(self.worker.iaas_validation)

    def test_job_provider_cannot_enable_validation(self):
        """Job-specific InfoService cannot establish a trusted validation policy."""
        self.external_record['catchall'] = 'iaas_validation'
        job = self.make_job(requested=False)
        self.assertFalse(job.infosys.iaas_validation)
        self.assertFalse(inference.prepare_job_inference(job))

    def test_config_provider_cannot_change_validation(self):
        """Merged configuration overrides cannot enable or suppress external PQ policy."""
        self.conf.resolve_queuedata.return_value = {QUEUE: {'catchall': 'iaas_validation'}}
        self.worker.init(QUEUE, self.conf, self.ext)
        self.assertFalse(self.worker.iaas_validation)
        self.external_record['catchall'] = 'iaas_validation'
        self.conf.resolve_queuedata.return_value = {QUEUE: {'catchall': 'other'}}
        self.worker.init(QUEUE, self.conf, self.ext)
        self.assertTrue(self.worker.iaas_validation)

    def test_validation_fails_before_launch(self):
        """Missing, malformed or authenticated services must prevent payload execution."""
        job = self.make_job(requested=False)
        executor = generic.Executor(Mock(), job, None, None, Mock())
        for records in ([], [dict(CRIC_GOEGRID, auth=['use_ssl'], use_ssl=False)], [MWT2]):
            self.external_record['inference'] = records
            self.external_record['catchall'] = 'iaas_validation'
            self.worker.init(QUEUE, self.conf, self.ext)
            self.path.write_text('stale')
            with patch.dict(os.environ, {'PILOT_USER': 'atlas'}), patch.object(executor, 'pre_payload'), \
                    patch.object(generic, 'execute') as execute:
                with self.assertRaisesRegex(generic.InferencePreparationFailure, 'IaaS validation requires') as error:
                    executor.run_payload(job, '/bin/true', None, None)
                self.assertEqual(error.exception.get_error_code(), generic.errors.PAYLOADEXECUTIONFAILURE)
                execute.assert_not_called()
            self.assertFalse(self.path.exists())

    def test_validation_queue_mismatch(self):
        """A job cannot bypass queue provenance even during validation."""
        self.external_record['catchall'] = 'iaas_validation'
        self.worker.init(QUEUE, self.conf, self.ext)
        job = self.make_job(requested=False)
        job.infosys.pandaqueue = 'OTHER'
        self.path.write_text('stale')
        with self.assertRaisesRegex(inference.InferenceConfigurationError, 'provenance'):
            inference.prepare_job_inference(job)
        self.assertFalse(self.path.exists())

    def test_validation_eventservice_failure(self):
        """Event Service cannot start its executor after a validation failure."""
        self.external_record['inference'] = []
        self.external_record['catchall'] = 'iaas_validation'
        self.worker.init(QUEUE, self.conf, self.ext)
        job = self.make_job(requested=False)
        executor = eventservice.Executor(Mock(), job, None, None, Mock())
        with patch.dict(os.environ, {'PILOT_USER': 'atlas'}), patch.object(executor, 'pre_setup'), \
                patch.object(executor, 'post_setup'), patch.object(executor, 'utility_before_payload'), \
                patch.object(executor, 'utility_with_payload'), \
                patch('pilot.user.atlas.common.get_payload_command', return_value='/bin/true'), \
                patch.object(eventservice, 'WorkExecutor') as work:
            with self.assertRaisesRegex(generic.InferencePreparationFailure, 'IaaS validation requires'):
                executor.run_payload(job, '', None, None)
            work.assert_not_called()
        self.assertFalse(self.path.exists())

    def test_hostile_job_override_and_cache_mutation(self):
        """Job parameters and later external cache changes cannot change the startup snapshot."""
        hostile = dict(GOEGRID, endpoint='attacker.example', port=443, use_ssl=True, auth=['token'])
        job = self.make_job({'inference': [hostile], 'catchall': 'legitimate-setting'})
        self.assertEqual(job.overwrite_queuedata['inference'][0], hostile)
        self.assertEqual(job.infosys.queuedata.catchall, 'legitimate-setting')
        with self.assertRaises(ValueError):
            job.infosys.get_inference_metadata(QUEUE)
        self.external_record['inference'][0]['endpoint'] = 'later-cache.example'
        self.worker.get_inference_metadata(QUEUE)['inference'][0]['endpoint'] = 'mutation.example'
        self.assertTrue(inference.prepare_job_inference(job))
        self.assertEqual(self.read(), EXPECTED)

    def test_no_service_cannot_be_enabled_by_job(self):
        """A job cannot inject the association if the worker has none."""
        self.external_record.pop('inference')
        self.worker.init(QUEUE, self.conf, self.ext)
        job = self.make_job(metadata(GOEGRID))
        self.path.write_text('stale')
        with self.assertLogs(inference.logger, level='WARNING') as logs:
            self.assertFalse(inference.prepare_job_inference(job))
        self.assertIn('IaaS requested but no inference service', '\n'.join(logs.output))
        self.assertFalse(self.path.exists())

    def test_authenticated_service_cannot_be_downgraded(self):
        """An override cannot turn a token-required central service into an unauthenticated one."""
        self.external_record['inference'] = [copy.deepcopy(MWT2)]
        self.worker.init(QUEUE, self.conf, self.ext)
        job = self.make_job(metadata(GOEGRID))
        with self.assertLogs(inference.logger, level='WARNING') as logs:
            self.assertFalse(inference.prepare_job_inference(job))
        self.assertIn('ATLASPANDA-1730', '\n'.join(logs.output))
        self.assertFalse(self.path.exists())

    def test_config_provider_cannot_supply_association(self):
        """Generic merged configuration is not the trusted external association."""
        self.external_record.pop('inference')
        self.conf.resolve_queuedata.return_value = {QUEUE: metadata(GOEGRID)}
        self.worker.init(QUEUE, self.conf, self.ext)
        self.assertFalse(inference.prepare_job_inference(self.make_job()))
        self.assertFalse(self.path.exists())

    def test_queue_mismatch(self):
        """Do not fetch a different queue through a job value."""
        job = self.make_job()
        job.infosys.pandaqueue = 'OTHER'
        with self.assertLogs(inference.logger, level='WARNING'):
            self.assertFalse(inference.prepare_job_inference(job))
        self.assertFalse(self.path.exists())

    def test_atomic_replace_and_symlink(self):
        """Do not follow an existing symlink; replace it with a normal readable file."""
        target = self.workdir / 'do-not-touch'
        target.write_text('original')
        self.path.symlink_to(target)
        self.assertTrue(inference.prepare_job_inference(self.make_job()))
        self.assertFalse(self.path.is_symlink())
        self.assertEqual(target.read_text(), 'original')
        self.assertEqual(stat.S_IMODE(self.path.stat().st_mode), 0o644)
        self.assertEqual(self.read(), EXPECTED)
        self.assertEqual(list(self.workdir.glob('.inference_service-*')), [])

    def test_two_jobs_and_retry(self):
        """Separate jobs get separate files; retry without a service removes a stale file."""
        self.assertTrue(inference.prepare_job_inference(self.make_job()))
        first = self.path
        second_dir = self.workdir / 'job2'
        second_dir.mkdir()
        job = self.make_job()
        job.workdir = str(second_dir)
        self.assertTrue(inference.prepare_job_inference(job))
        second = second_dir / inference.FILENAME
        self.assertEqual(json.loads(second.read_text()), EXPECTED)
        job.use_iaas = False
        self.assertFalse(inference.prepare_job_inference(job))
        self.assertFalse(second.exists())
        self.assertTrue(inference.prepare_job_inference(self.make_job()))
        job.use_iaas = True
        self.assertTrue(inference.prepare_job_inference(job))
        self.external_record.pop('inference')
        self.worker.init(QUEUE, self.conf, self.ext)
        self.assertFalse(inference.prepare_job_inference(job))
        self.assertFalse(second.exists())
        self.assertEqual(json.loads(first.read_text()), EXPECTED)

    def test_secrets_and_auth_fallback(self):
        """No credential values or fields are written or logged by new code."""
        secret = 'DO-NOT-LOG-OR-SERIALIZE'
        configured = dict(GOEGRID, token=secret, client_secret=secret, token_file=secret)
        with self.assertLogs(inference.logger, level='INFO') as logs:
            self.assertTrue(inference.prepare_inference_file(str(self.workdir), metadata(configured)))
        self.assertEqual(self.read(), EXPECTED)
        self.assertNotIn(secret, '\n'.join(logs.output))
        with self.assertLogs(inference.logger, level='WARNING') as logs:
            self.assertFalse(inference.prepare_inference_file(str(self.workdir), metadata(dict(MWT2, token=secret))))
        self.assertFalse(self.path.exists())
        self.assertNotIn(secret, '\n'.join(logs.output))
        self.assertIn('ATLASPANDA-1730', '\n'.join(logs.output))

    def test_invalid_metadata_logged_and_clears_stale_file(self):
        """Bad configurations do not silently select insecure transport."""
        self.path.write_text('stale')
        with self.assertLogs(inference.logger, level='WARNING') as logs:
            self.assertFalse(inference.prepare_inference_file(str(self.workdir), metadata(dict(GOEGRID, use_ssl='false'))))
        self.assertIn('explicit boolean', '\n'.join(logs.output))
        self.assertFalse(self.path.exists())

    def test_replace_failure_cleans_temp_and_blocks_launch(self):
        """A failed atomic replacement never leads to a payload launch."""
        job = self.make_job()
        executor = generic.Executor(Mock(), job, None, None, Mock())
        with patch.dict(os.environ, {'PILOT_USER': 'atlas'}), patch.object(executor, 'pre_payload'), \
                patch.object(inference.os, 'replace', side_effect=OSError('denied')), patch.object(generic, 'execute') as execute:
            with self.assertRaises(generic.InferencePreparationFailure):
                executor.run_payload(job, '/bin/true', None, None)
            execute.assert_not_called()
        self.assertFalse(self.path.exists())
        self.assertEqual(list(self.workdir.glob('.inference_service-*')), [])

    def test_reserved_input_collision_not_deleted(self):
        """Protect explicitly declared job files from accidental deletion."""
        job = self.make_job()
        job.indata = [SimpleNamespace(lfn=inference.FILENAME)]
        self.path.write_text('declared input')
        with self.assertRaises(OSError):
            inference.prepare_job_inference(job)
        self.assertEqual(self.path.read_text(), 'declared input')

    def test_generic_plugin_unchanged(self):
        """Non-ATLAS payloads do not touch the reserved name."""
        self.external_record['catchall'] = 'iaas_validation'
        self.worker.init(QUEUE, self.conf, self.ext)
        self.path.write_text('generic job file')
        with patch.dict(os.environ, {'PILOT_USER': 'generic'}):
            self.assertFalse(generic.Executor.prepare_payload_inference(self.make_job()))
        self.assertEqual(self.path.read_text(), 'generic job file')

    def test_eventservice_activation_before_start(self):
        """The ES executor uses the same activation gate before WorkExecutor.start()."""
        for requested in (True, False):
            job = self.make_job(requested=requested)
            executor = eventservice.Executor(Mock(), job, None, None, Mock())
            with patch.dict(os.environ, {'PILOT_USER': 'atlas'}), patch.object(executor, 'pre_setup'), \
                    patch.object(executor, 'post_setup'), patch.object(executor, 'utility_before_payload'), \
                    patch.object(executor, 'utility_with_payload'), patch.object(executor, 'get_executor_type'), \
                    patch.object(executor, 'utility_after_payload_started'), \
                    patch('pilot.user.atlas.common.get_payload_command', return_value='/bin/true'), \
                    patch.object(eventservice, 'WorkExecutor') as work:
                work.return_value.get_pid.return_value = None
                work.return_value.start.side_effect = lambda: self.assertEqual(self.path.exists(), requested)
                self.assertIs(executor.run_payload(job, '', None, None), work.return_value)
                work.return_value.start.assert_called_once()
            if requested:
                self.assertEqual(self.read(), EXPECTED)

    def test_native_payload_reads_json_at_launch(self):
        """Actual subprocess in job CWD sees the JSON via the real run_payload path."""
        for validation in (False, True):
            self.external_record['catchall'] = 'iaas_validation' if validation else ''
            self.worker.init(QUEUE, self.conf, self.ext)
            job = self.make_job(requested=not validation)
            job.imagename = ''
            job.usecontainer = False
            job.state = 'starting'
            executor = generic.Executor(Mock(), job, None, None, Mock())
            reader = ('import json; d=json.load(open("inference_service.json")); '
                      'assert d["inference_service"]["port"]==8001; '
                      'assert d["inference_service"]["authentication_method"]=="none"')
            command = shlex.quote(sys.executable) + ' -c ' + shlex.quote(reader)
            with patch.dict(os.environ, {'PILOT_USER': 'atlas'}), patch.object(executor, 'pre_payload'), \
                    patch.object(executor, 'utility_after_payload_started'), patch.object(generic, 'set_pilot_state'), \
                    patch.object(generic.pilot_cache, 'use_cgroups', False):
                proc = executor.run_payload(job, command, None, None)
                self.assertIsNotNone(proc)
                self.assertEqual(proc.wait(timeout=10), 0)
            self.assertEqual(self.read(), EXPECTED)

    def test_native_disabled_payload_has_no_json(self):
        """Ordinary native jobs launch normally and cannot inherit an IaaS file."""
        job = self.make_job(requested=False)
        job.imagename = ''
        job.usecontainer = False
        job.state = 'starting'
        self.path.write_text('stale')
        executor = generic.Executor(Mock(), job, None, None, Mock())
        reader = 'import os; assert not os.path.lexists("inference_service.json")'
        command = shlex.quote(sys.executable) + ' -c ' + shlex.quote(reader)
        with patch.dict(os.environ, {'PILOT_USER': 'atlas'}), patch.object(executor, 'pre_payload'), \
                patch.object(executor, 'utility_after_payload_started'), patch.object(generic, 'set_pilot_state'), \
                patch.object(generic.pilot_cache, 'use_cgroups', False):
            proc = executor.run_payload(job, command, None, None)
            self.assertIsNotNone(proc)
            self.assertEqual(proc.wait(timeout=10), 0)
        self.assertFalse(self.path.exists())


class TestContainerHandoff(unittest.TestCase):
    """Exercise actual wrapper generation and a local emulation of bind mapping."""

    def setUp(self):
        """Create a job with the configuration in its real work directory."""
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.workdir = Path(self.temp.name)
        self.job = _make_job(str(self.workdir))
        inference.prepare_inference_file(str(self.workdir), metadata(GOEGRID))
        reader = 'import json; assert json.load(open("inference_service.json"))["inference_service"]["port"]==8001'
        self.command = shlex.quote(sys.executable) + ' -c ' + shlex.quote(reader)

    def test_alrb_wrapper_script(self):
        """Actual ALRB-generated script reads the file using a simulated /srv bind."""
        command = container.alrb_wrapper(self.command, str(self.workdir), self.job, inference_file_prepared=True)
        self.assertIn('/srv/' + config.Container.container_script, command)
        script = (self.workdir / config.Container.container_script).read_text()
        self.assertIn('cd /srv && test -r inference_service.json || exit 1;', script)
        # Emulate ALRB's documented /srv mapping without requiring CVMFS/Apptainer.
        mapped = script.replace('cd /srv &&', 'cd ' + shlex.quote(str(self.workdir)) + ' &&', 1)
        subprocess.run(['/bin/bash', '-c', mapped], cwd='/', check=True, timeout=10)
        (self.workdir / inference.FILENAME).unlink()
        result = subprocess.run(['/bin/bash', '-c', mapped], cwd='/', timeout=10)
        self.assertNotEqual(result.returncode, 0)

    def test_alrb_setup_or_no_service_unchanged(self):
        """Setup verification and ordinary payloads have no inference-specific guard."""
        container.alrb_wrapper(self.command, str(self.workdir), self.job)
        script = (self.workdir / config.Container.container_script).read_text()
        self.assertNotIn('test -r inference_service.json', script)

    def test_raw_apptainer_wrapper(self):
        """Use a runtime shim to check the actual bind option and execute in mapped CWD."""
        self.job.imagename = 'fixture.sif'
        shim = self.workdir / 'apptainer'
        shim.write_text('#!/bin/bash\n[[ "$1 $2 $3" == "--verbose exec -B" ]] || exit 40\n'
                        '[[ "$4" == *"$workdir"* ]] || exit 41\nshift 5\nexec "$@"\n')
        shim.chmod(0o755)
        wrapped = container.container_wrapper(self.command, str(self.workdir), self.job, inference_file_prepared=True)
        env = dict(os.environ, PATH=str(self.workdir) + ':' + os.environ['PATH'])
        subprocess.run(['/bin/bash', '-c', wrapped], cwd='/', env=env, check=True, timeout=10)
        (self.workdir / inference.FILENAME).unlink()
        result = subprocess.run(['/bin/bash', '-c', wrapped], cwd='/', env=env, timeout=10)
        self.assertNotEqual(result.returncode, 0)


if __name__ == '__main__':
    unittest.main()
