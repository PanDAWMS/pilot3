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

from pilot.control.payloads import generic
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
    'type': 'triton', 'endpoint': '10.255.1.95', 'port': 8001, 'use_ssl': False, 'timeout': 0.0}}


def metadata(service):
    """Construct the provisional CRIC association shape from the handover."""
    return {'inference': [copy.deepcopy(service)]}


class TestResolver(unittest.TestCase):
    """Strict schema validation; no connection/auth guessing or credential delivery."""

    def test_exact_baseline(self):
        """Normalize the complete unauthenticated GoeGrid fixture."""
        self.assertEqual(inference.resolve_inference_service(metadata(GOEGRID)).as_athena_json(), EXPECTED)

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
        for key in ('flavour', 'endpoint', 'port', 'use_ssl', 'auth'):
            incomplete = dict(GOEGRID)
            incomplete.pop(key)
            with self.subTest(key=key), self.assertRaises(inference.InferenceConfigurationError):
                inference.resolve_inference_service(metadata(incomplete))

    def test_invalid_field_types_and_values(self):
        """Reject coercion, malformed endpoints, conflicts and non-finite numerics."""
        cases = {'flavour': ['KServe', None], 'endpoint': ['https://user:secret@host', 'host:443', 'host/path',
                 'host\nsecret', '999.1.1.1', '', 3, '::1'], 'port': [0, -1, 65536, '8001', True, 8001.0],
                 'use_ssl': ['false', 0, None], 'timeout': [-1, True, '0', float('nan'), float('inf'), 10**400],
                 'auth': [[], None, 'none', ['token', 'x509'], ['none', 'token'], ['none', 'none'], ['bogus'], [{}]],
                 'authentication_method': ['token', 'bogus', None]}
        for field, values in cases.items():
            for value in values:
                with self.subTest(field=field, value=value), self.assertRaises(inference.InferenceConfigurationError):
                    inference.resolve_inference_service(metadata(dict(GOEGRID, **{field: value})))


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

    def make_job(self, override=None):
        """Use actual JobData parsing of --overwriteQueueData, not manual injection."""
        params = '--overwriteQueueData ' + shlex.quote(repr(override or {}))
        job = JobData({'jobPars': params})
        job.workdir = str(self.workdir)
        job.infosys = InfoService()
        job.infosys.init(QUEUE, self.conf, self.ext, JobInfoProvider(job))
        return job

    def read(self):
        """Read the generated Athena document."""
        return json.loads(self.path.read_text())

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
        self.assertFalse(inference.prepare_job_inference(job))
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
        self.path.write_text('generic job file')
        with patch.dict(os.environ, {'PILOT_USER': 'generic'}):
            self.assertFalse(generic.Executor.prepare_payload_inference(self.make_job()))
        self.assertEqual(self.path.read_text(), 'generic job file')

    def test_native_payload_reads_json_at_launch(self):
        """Actual subprocess in job CWD sees the JSON via the real run_payload path."""
        job = self.make_job()
        job.imagename = ''
        job.usecontainer = False
        job.state = 'starting'
        executor = generic.Executor(Mock(), job, None, None, Mock())
        reader = 'import json; d=json.load(open("inference_service.json")); assert d["inference_service"]["port"]==8001'
        command = shlex.quote(sys.executable) + ' -c ' + shlex.quote(reader)
        with patch.dict(os.environ, {'PILOT_USER': 'atlas'}), patch.object(executor, 'pre_payload'), \
                patch.object(executor, 'utility_after_payload_started'), patch.object(generic, 'set_pilot_state'), \
                patch.object(generic.pilot_cache, 'use_cgroups', False):
            proc = executor.run_payload(job, command, None, None)
            self.assertIsNotNone(proc)
            self.assertEqual(proc.wait(timeout=10), 0)
        self.assertEqual(self.read(), EXPECTED)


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
