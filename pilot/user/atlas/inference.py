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
"""ATLAS inference service configuration (ATLASPANDA-1912, P1/P2 only)."""

import ipaddress
import json
import logging
import math
import os
import re
import tempfile
from dataclasses import dataclass
from typing import Any, Optional

from pilot.info import infosys

logger = logging.getLogger(__name__)
FILENAME = 'inference_service.json'


class InferenceConfigurationError(ValueError):
    """Invalid or ambiguous inference configuration (diagnostics contain no values)."""


@dataclass(frozen=True)
class InferenceService:
    """Validated connection settings; credentials are deliberately not represented."""

    type: str
    endpoint: str
    port: int
    use_ssl: bool
    timeout: float
    authentication_method: str

    def as_athena_json(self) -> dict:
        """Serialize the Athena configuration; authenticated services require P3."""
        if self.authentication_method != 'none':
            raise InferenceConfigurationError('authenticated inference requires ATLASPANDA-1730')
        return {'schema_version': 1, 'inference_service': {
            'type': self.type, 'endpoint': self.endpoint, 'port': self.port,
            'use_ssl': self.use_ssl, 'timeout': self.timeout,
            'authentication_method': self.authentication_method}}


def _valid_endpoint(value: Any) -> bool:
    """Accept bare IPv4 or DNS names, not URLs, paths, credentials or ports."""
    if not isinstance(value, str) or not value or len(value) > 253:
        return False
    try:
        return ipaddress.ip_address(value).version == 4
    except ValueError:
        # Do not reinterpret a malformed dotted IPv4 address as a DNS name.
        if re.fullmatch(r'[0-9.]+', value):
            return False
        return all(re.fullmatch(r'[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?', label)
                   for label in value.rstrip('.').split('.')) and not value.endswith('..')


def _resolve_endpoint(service: dict) -> tuple[str, int]:
    """Normalize a bare host plus port, or CRIC's host:port format."""
    endpoint = service.get('endpoint')
    if not isinstance(endpoint, str):
        raise InferenceConfigurationError('inference endpoint must be a DNS name or IPv4 address')
    port = service.get('port')
    if ':' in endpoint:
        endpoint, _, embedded = endpoint.partition(':')
        if not re.fullmatch(r'[0-9]{1,5}', embedded):
            raise InferenceConfigurationError('invalid inference endpoint port')
        embedded_port = int(embedded)
        if 'port' in service and (type(port) is not int or port != embedded_port):
            raise InferenceConfigurationError('conflicting inference endpoint and explicit port')
        port = embedded_port
    if not _valid_endpoint(endpoint):
        raise InferenceConfigurationError('inference endpoint must be a bare DNS name or IPv4 address')
    if type(port) is not int or not 1 <= port <= 65535:
        raise InferenceConfigurationError('inference port must be an integer in 1..65535')
    return endpoint, port


def resolve_inference_service(metadata: dict) -> Optional[InferenceService]:
    """Convert a trusted external PQ record into a single validated service.

    The CRIC port/TLS/auth policy fields are provisional until verified against
    deployment metadata. Never infer TLS from the port or select the first service.
    """
    if 'inference' not in metadata:
        return None
    services = metadata['inference']
    if not isinstance(services, list):
        raise InferenceConfigurationError('inference association must be a list')
    if not services:
        return None
    if len(services) != 1:
        raise InferenceConfigurationError('multiple inference services require an authorized selection policy')
    service = services[0]
    if not isinstance(service, dict):
        raise InferenceConfigurationError('inference service must be an object')
    flavour = service.get('flavour')
    if not isinstance(flavour, str) or flavour.lower() != 'triton':
        raise InferenceConfigurationError('unsupported inference service flavour')
    endpoint, port = _resolve_endpoint(service)
    use_ssl = service.get('use_ssl')
    if type(use_ssl) is not bool:
        raise InferenceConfigurationError('inference use_ssl must be an explicit boolean')
    timeout = service.get('timeout', 0.0)  # agreed baseline, interpreted by Athena
    if type(timeout) not in (int, float) or not 0 <= timeout <= 1.7976931348623157e308 or not math.isfinite(timeout):
        raise InferenceConfigurationError('inference timeout must be a finite nonnegative number')
    method = _resolve_authentication_method(service)
    return InferenceService('triton', endpoint, port, use_ssl, float(timeout), method)


def _resolve_authentication_method(service: dict) -> str:
    """Validate the advertised authentication policy and select its explicit method."""
    auth = service.get('auth', [])
    allowed = ('none', 'token', 'x509')
    if not isinstance(auth, list) or any(not isinstance(item, str) or item not in allowed for item in auth):
        raise InferenceConfigurationError('unsupported inference authentication policy')
    if len(set(auth)) != len(auth) or ('none' in auth and len(auth) > 1):
        raise InferenceConfigurationError('conflicting inference authentication policy')
    if 'authentication_method' in service:
        method = service['authentication_method']
        if method not in allowed or (auth and method not in auth):
            raise InferenceConfigurationError('conflicting or unsupported selected inference authentication method')
    elif len(auth) == 1:
        method = auth[0]
    else:
        raise InferenceConfigurationError('inference authentication requires an explicit selection')
    return method


def _remove_inference_file(path: str) -> None:
    """Remove a reserved stale file without following a staged symlink."""
    try:
        os.unlink(path)
    except FileNotFoundError:
        pass


def prepare_inference_file(workdir: str, metadata: dict) -> bool:
    """Replace the reserved per-job file atomically, or remove it on fallback.

    Invalid or unavailable services are diagnosed; the existing fallback policy
    is retained until the behavior for explicitly requested IaaS is agreed.
    I/O failures propagate: a stale or partially prepared file must not be used.
    """
    path = os.path.join(workdir, FILENAME)
    try:
        service = resolve_inference_service(metadata)
        if service is None:
            logger.warning('IaaS requested but no inference service is configured for the worker queue; continuing without IaaS')
        document = service.as_athena_json() if service is not None else None
    except InferenceConfigurationError as exc:
        logger.warning('IaaS requested but inference service not configured for payload: %s; continuing without IaaS', exc)
        document = None
    if document is None:
        _remove_inference_file(path)
        return False
    temp_path = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=workdir,
                                         prefix='.inference_service-', delete=False) as handle:
            temp_path = handle.name
            json.dump(document, handle, indent=2, allow_nan=False)
            handle.write('\n')
            handle.flush()
            os.fsync(handle.fileno())
            os.fchmod(handle.fileno(), 0o644)
        os.replace(temp_path, path)
        temp_path = None
    finally:
        if temp_path is not None:
            os.unlink(temp_path)
    logger.info('prepared %s for %s inference service', FILENAME, service.type)
    return True


def prepare_job_inference(job: Any) -> bool:
    """Prepare configuration only for requested jobs using trusted worker metadata."""
    # The filename is reserved by the Pilot/Athena interface. Never delete or
    # overwrite an explicitly declared job input/output with that name.
    if any(getattr(fspec, 'lfn', None) == FILENAME
           for field in ('indata', 'outdata', 'logdata') for fspec in (getattr(job, field, None) or [])):
        raise OSError('reserved inference configuration filename conflicts with job file')
    if getattr(job, 'use_iaas', False) is not True:
        _remove_inference_file(os.path.join(job.workdir, FILENAME))
        return False
    try:
        metadata = infosys.get_inference_metadata(getattr(getattr(job, 'infosys', None), 'pandaqueue', None))
    except ValueError:
        logger.warning('IaaS requested but worker queue provenance is unavailable; continuing without IaaS')
        _remove_inference_file(os.path.join(job.workdir, FILENAME))
        return False
    return prepare_inference_file(job.workdir, metadata)
