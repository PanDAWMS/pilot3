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
# - Daniel Drizhuk, d.drizhuk@gmail.com, 2017
# - Mario Lassnig, mario.lassnig@cern.ch, 2017
# - Paul Nilsson, paul.nilsson@cern.ch, 2017-26


"""HTTPS communication layer for the PanDA Pilot.

This module provides all network I/O between the pilot and the PanDA server,
including:

- SSL/TLS context management (:func:`https_setup`, :func:`get_ssl_context`)
- Low-level HTTP request helpers (:func:`request`, :func:`request2`,
  :func:`request3`) supporting both curl and urllib backends
- OIDC token management (:func:`get_local_oidc_token_info`,
  :func:`refresh_oidc_token`, :func:`locate_token`)
- Server update dispatch (:func:`send_update`, :func:`send_request`)
- Job and worker-pilot status queries (:func:`get_job_status_from_server`)
- Tracing and memory-limit endpoint helpers
"""

from __future__ import annotations

import ast
import base64
try:
    import certifi
except ImportError:
    certifi = None
import datetime
import json
import logging
import os
import platform
import random
try:
    import requests
except ImportError:
    requests = None
import shlex
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import urllib.request
import urllib.error
import urllib.parse

from collections.abc import Callable
from collections import namedtuple
from dataclasses import dataclass
from gzip import GzipFile
from http import client as http_client
from io import BytesIO
from re import (
    findall,
    sub
)
from time import (
    ctime,
    sleep,
    time
)
from typing import (
    TYPE_CHECKING,
    Any,
)

from pilot.common.errorcodes import ErrorCodes
from pilot.common.pilotcache import get_pilot_cache

# JobData is only referenced in type annotations. The TYPE_CHECKING guard means
# this import is evaluated by static analysis tools and Sphinx but never executed
# at runtime, which breaks the circular import:
#   pilot.util.https -> pilot.info.jobdata -> pilot.info -> pilot.info.dataloader
#                    -> pilot.util.https
if TYPE_CHECKING:
    from pilot.info.jobdata import JobData

from .auxiliary import (  # pylint: disable=wrong-import-position
    is_kubernetes_resource,
    mask_sensitive_response,
    set_pilot_state
)
from .common import get_maxtime_diag  # pylint: disable=wrong-import-position
from .config import config  # pylint: disable=wrong-import-position
from .constants import get_pilot_version  # pylint: disable=wrong-import-position
from .filehandling import (  # pylint: disable=wrong-import-position
    get_modification_time,
    read_file,
    rename,
)

logger = logging.getLogger(__name__)
errors = ErrorCodes()
pilot_cache = get_pilot_cache()

# Appended to the error string returned by request2() when the PanDA server rejected the
# authentication (and no X.509 failover rescued the request). Callers use is_token_rejection()
# to recognise it, e.g. to skip the curl fallback, which would only resend the same token.
TOKEN_REJECTED = "authentication rejected by server"

# Part of the error raised by Python's ssl module when a TLS handshake times out (see note_tls_failure())
TLS_HANDSHAKE_TIMEOUT = "handshake operation timed out"

_ctx = namedtuple('_ctx', 'ssl_context user_agent capath cacert')
_ctx.ssl_context = None
_ctx.user_agent = "Pilot3"  # default value (must be string not None)
_ctx.capath = None
_ctx.cacert = None

# anisyonk: public copy of `_ctx` to avoid logic break since ssl_context is reset inside the request() -- FIXME
# anisyonk: public instance, should be properly initialized by `https_setup()`
# anisyonk: use lightweight class definition instead of namedtuple since tuple is immutable and we don't need/use any tuple features here
ctx = type('ctx', (object,), {'ssl_context': None, 'user_agent': 'Pilot3 client', 'capath': None, 'cacert': None})


def _tester(func: Callable[..., Any], *args: Any) -> Any:
    """Apply *func* to each argument and return the first one for which it is truthy.

    >>> _tester(lambda x: x%3 == 0, 1, 2, 3, 4, 5, 6)
    3
    >>> _tester(lambda x: x%3 == 0, 1, 2)

    Args:
        func: Predicate to test each argument against.
        *args: Candidate values to test in order; ``None`` entries are skipped.

    Returns:
        The first non-``None`` argument for which ``func`` returns a truthy
        value, or ``None`` if no argument passes.
    """
    for arg in args:
        if arg is not None and func(arg):
            return arg

    return None


def capath(args: object = None) -> str | None:
    """Return the CA certificate directory path.

    Tries the following sources in order, returning the first that is an
    existing directory:

    1. ``--capath`` command-line argument (``args.capath``)
    2. ``X509_CERT_DIR`` environment variable
    3. ``/etc/grid-security/certificates``

    Args:
        args: Parsed argparse namespace, or ``None``.

    Returns:
        Path to an existing CA directory, or ``None`` if none is found.
    """
    return _tester(os.path.isdir,
                   args and args.capath,
                   os.environ.get('X509_CERT_DIR'),
                   '/etc/grid-security/certificates')


def cacert_default_location() -> str | None:
    """Return the default POSIX path for the X.509 user proxy certificate.

    Constructs the conventional path ``/tmp/x509up_u<uid>`` using
    :func:`os.getuid`.  On non-POSIX systems where ``getuid`` is not
    available the function logs a warning and returns ``None``.

    Returns:
        Default proxy path string, or ``None`` on non-POSIX systems.
    """
    try:
        return f'/tmp/x509up_u{os.getuid()}'
    except AttributeError:
        logger.warning('no UID available? System not POSIX-compatible... trying to continue')

    return None


def is_proxy_certificate(path: str) -> bool:
    """Return ``True`` if *path* is a GSI proxy certificate rather than an end-entity certificate.

    A GSI proxy PEM file contains **more than one** ``BEGIN CERTIFICATE`` block
    (the proxy certificate followed by its issuer chain).  An ordinary end-entity
    certificate file contains exactly one such block.  If the file cannot be read
    the function returns ``False`` so callers behave conservatively (i.e. they
    still attempt to use the file as a cert).

    Args:
        path: Filesystem path to a PEM certificate or proxy file.

    Returns:
        ``True`` when *path* contains multiple PEM certificate blocks (proxy),
        ``False`` when it contains exactly one block (end-entity) or cannot be
        read.
    """
    if not path or not os.path.isfile(path):
        return False
    try:
        with open(path, 'r', encoding='ascii', errors='ignore') as fh:
            content = fh.read()
        count = content.count('-----BEGIN CERTIFICATE-----')
        # A proxy has at least 2 certs; an EEC file has exactly 1.
        return count >= 2
    except Exception:  # pylint: disable=broad-exception-caught
        return False


def cacert(args: object = None) -> str:
    """Return the path to the CA certificate or X.509 user proxy.

    Tries the following sources in order, returning the first that is an
    existing regular file:

    1. ``--cacert`` command-line argument (``args.cacert``)
    2. ``X509_USER_PROXY`` environment variable
    3. Default POSIX proxy path ``/tmp/x509up_u<uid>``

    Args:
        args: Parsed argparse namespace, or ``None``.

    Returns:
        Path to an existing certificate file, or an empty string if none
        is found.
    """
    cert_path = _tester(os.path.isfile,
                        args and args.cacert,
                        os.environ.get('X509_USER_PROXY'),
                        cacert_default_location())

    return cert_path if cert_path else ""


def https_setup(args: object = None, version: str = "") -> None:
    """Set up the global SSL/TLS context for all subsequent HTTPS requests.

    Performs three steps:

    1. Resolves CA directory and certificate paths via :func:`capath` and
       :func:`cacert`, storing them on the module-level ``_ctx`` and ``ctx``
       objects.
    2. Builds the ``User-Agent`` header string from the pilot version and
       Python/OS information.
    3. Attempts to create an :class:`ssl.SSLContext`; on failure the context
       is set to ``None`` and the curl fallback path is used instead.

    Args:
        args: Parsed argparse namespace used to resolve certificate paths, or
            ``None`` to rely solely on environment variables and defaults.
        version: Pilot version string embedded in the ``User-Agent`` header.
            Defaults to the value returned by :func:`~pilot.util.constants.get_pilot_version`.
    """
    logger.debug('https_setup: resolving certificate paths and user-agent string')
    version = version or get_pilot_version()

    _ctx.user_agent = f'pilot/{version} (Python {sys.version.split()[0]}; {platform.system()} {platform.machine()})'
    _ctx.capath = capath(args)
    _ctx.cacert = cacert(args)
    logger.debug('https_setup: resolving CA directory and user-agent string')
    logger.debug(f'_ctx.capath={_ctx.capath}, _ctx.cacert={_ctx.cacert}, _ctx.user_agent={_ctx.user_agent}')
    try:
        _ctx.ssl_context = ssl.create_default_context(capath=_ctx.capath,
                                                      cafile=_ctx.cacert)
    except Exception as exc:  # pylint: disable=broad-exception-caught
        logger.info(f"capath={_ctx.capath}, cacert={_ctx.cacert}")
        logger.warning(f'SSL communication is impossible due to SSL error: {exc}')
        _ctx.ssl_context = None

    # anisyonk: clone `_ctx` to avoid logic break since ssl_context is reset inside the request() -- FIXME
    ctx.capath = _ctx.capath
    ctx.cacert = _ctx.cacert
    ctx.user_agent = _ctx.user_agent

    try:
        ctx.ssl_context = ssl.create_default_context(capath=ctx.capath)
        # Only load a client certificate chain when the file is a genuine end-entity
        # certificate.  A GSI proxy certificate (multiple PEM blocks) must NOT be
        # passed to load_cert_chain: unpatched OpenSSL rejects proxy extensions and
        # the server will deny the TLS handshake.  Anonymous TLS (server-auth only)
        # is correct for the vast majority of pilot HTTP calls.
        if ctx.cacert and not is_proxy_certificate(ctx.cacert):
            ctx.ssl_context.load_cert_chain(ctx.cacert)
        elif ctx.cacert:
            logger.debug('https_setup: cacert is a GSI proxy - skipping load_cert_chain (anonymous TLS)')
    except Exception as exc:  # pylint: disable=broad-exception-caught
        logger.warning(f'Failed to initialize SSL context .. skipped, error: {exc}')


def _get_request_timeouts() -> tuple[int, int]:
    """Return ``(connect_timeout, total_timeout)`` from the pilot config.

    Falls back to ``(100, 120)`` seconds if either config value is absent or
    cannot be converted to an integer.

    Returns:
        Two-element tuple ``(connect_timeout, total_timeout)`` in seconds.
    """
    try:
        connect_timeout = int(config.Pilot.http_connect_timeout)
    except Exception:  # pylint: disable=broad-exception-caught
        connect_timeout = 100
    try:
        total_timeout = int(config.Pilot.http_maxtime)
    except Exception:  # pylint: disable=broad-exception-caught
        total_timeout = 120
    return connect_timeout, total_timeout


def _format_request_response(res: Any, plain: bool) -> Any:
    """Normalise a raw curl response for return from :func:`request`.

    Args:
        res: Raw value returned by :func:`send_request_with_token_via_curl_config`.
        plain: If ``True``, return a string representation regardless of type.

    Returns:
        Parsed ``dict`` when the response is JSON, the raw string when it is
        not parseable, a JSON-serialised string when *plain* is ``True`` and
        *res* is a ``dict``, or the string representation of any other type.
    """
    if plain:
        if isinstance(res, dict):
            try:
                return json.dumps(res)
            except Exception:  # pylint: disable=broad-exception-caught
                return str(res)
        return res

    if isinstance(res, dict):
        return res

    if isinstance(res, str):
        try:
            return json.loads(res)
        except Exception:  # pylint: disable=broad-exception-caught
            logger.warning("json.loads() failed to parse curl output=%r", res[:2000])
            return res

    logger.warning("curl fallback returned unexpected type %s", type(res))
    return str(res)


def request(url: str,
            data: dict[str, Any] | None = None,
            plain: bool = False,
            secure: bool = True,
            ipv: str | None = None,
            *,
            method: str = "POST",
            x509: bool = False) -> Any:
    """Curl-based HTTP request fallback.

    Delegates to :func:`send_request_with_token_via_curl_config` which writes
    the JSON payload and a curl config file, executes curl with ``--config``,
    and returns either a parsed dict, a raw string, or an error string prefixed
    with ``"failed to send request:"``.

    Args:
        url: Full URL to call (including scheme and port).
        data: Payload dictionary to send (JSON body). If ``None``, an empty
            dict is used.
        plain: If ``True``, return the raw string response (or JSON-dumped
            string for dict).
        secure: Kept for API compatibility; currently only logged.
        ipv: Preferred IP family (``"IPv4"`` or ``"IPv6"``).  When
            ``"IPv4"``, ``-4`` is passed to curl so that connections are
            forced over IPv4.  Required on sites such as Karolina HPC where
            only the IPv4 path is routed through the HTTP proxy and IPv6
            connections are unreachable.  ``None`` (default) means the value
            of ``PILOT_IP_VERSION`` (set from ``PQ.params.internet_protocol_version``).
        method: ``"POST"`` (default) sends *data* as the JSON body; ``"GET"``
            sends *data* as query parameters.
        x509: If ``True``, authenticate with the pilot's X.509 proxy only (no
            token, no ``Origin`` header), passing the proxy to curl even when
            it is a GSI proxy.

    Returns:
        Parsed dict on JSON success, raw string on parse failure, or failure
        string beginning with ``"failed to send request:"``.
    """
    ipv = ipv or os.environ.get("PILOT_IP_VERSION") or "IPv6"
    logger.info("curl fallback request: url=%s, method=%s, secure=%s, ipv=%s, x509=%s", url, method, secure, ipv, x509)
    logger.debug("curl fallback payload preview (first 1024 chars): %s", json.dumps(data or {})[:1024])

    connect_timeout, total_timeout = _get_request_timeouts()

    try:
        _cacert = _ctx.cacert or ""
        if x509:
            auth_token_content = None
            extra_headers = None
            use_token_only = False
            certfile = _cacert or None
        else:
            auth_token, _auth_origin = get_local_oidc_token_info()
            auth_token_content = get_auth_token_content(auth_token)
            extra_headers = {"Origin": _auth_origin or "atlas.pilot"}

            # A GSI proxy must not be passed as --cert/--key to curl (unpatched OpenSSL
            # rejects proxy-cert extensions).  When the cacert is a proxy, suppress
            # client-certificate injection so the request uses server-auth-only TLS.
            use_token_only = is_proxy_certificate(_cacert)
            if use_token_only:
                logger.debug("request(): cacert is a GSI proxy - suppressing --cert/--key in curl call")
            certfile = None if use_token_only else _cacert or None

        res = send_request_with_token_via_curl_config(
            url=url,
            payload=data,
            cacertfile=_ctx.capath or "/etc/grid-security/certificates",
            use_capath=bool(_ctx.capath),
            token=auth_token_content,
            extra_headers=extra_headers,
            use_token_only=use_token_only,
            certfile=certfile,
            keyfile=certfile,
            connect_timeout=connect_timeout,
            total_timeout=total_timeout,
            verify=True,
            force_ipv4=(ipv == "IPv4"),
            method=method,
            allow_proxy_cert=x509,
        )
    except Exception as exc:  # pylint: disable=broad-exception-caught
        logger.exception("curl fallback raised unexpected exception: %s", exc)
        return f"failed to send request: {exc}"

    return _format_request_response(res, plain)


def update_ctx() -> None:
    """Refresh ``_ctx`` certificate paths from the environment.

    Re-reads ``X509_USER_PROXY`` and ``X509_CERT_DIR`` and updates
    ``_ctx.cacert`` / ``_ctx.capath`` if the environment variables point to
    paths that now exist and differ from the stored values.  Called at the
    start of each :func:`request` invocation to pick up proxy renewals.
    """
    cert = str(_ctx.cacert)  # to bypass pylint W0143 warning
    x509 = os.environ.get('X509_USER_PROXY', cert)
    if x509 != cert and os.path.exists(x509):
        _ctx.cacert = x509

    path = str(_ctx.capath)  # to bypass pylint W0143 warning
    certdir = os.environ.get('X509_CERT_DIR', path)
    if certdir != path and os.path.exists(certdir):
        _ctx.capath = certdir


def get_local_oidc_token_info() -> tuple[str | None, str | None]:
    """Return the local OIDC auth token path and its origin string.

    Checks for a refreshed token first (``OIDC_REFRESHED_AUTH_TOKEN``), then
    falls back to the initial long-lasting token (``OIDC_AUTH_TOKEN`` or
    ``PANDA_AUTH_TOKEN``).  The origin is read from ``OIDC_AUTH_ORIGIN`` or
    ``PANDA_AUTH_ORIGIN``.

    Returns:
        A two-element tuple ``(auth_token, auth_origin)`` where each element
        is either a string value or ``None`` if the corresponding environment
        variable is not set.
    """
    # first check if there is a token that was downloaded by the pilot
    logger.debug('checking for refreshed OIDC token in environment variable OIDC_REFRESHED_AUTH_TOKEN')
    refreshed_auth_token = os.environ.get('OIDC_REFRESHED_AUTH_TOKEN')
    if refreshed_auth_token and os.path.exists(refreshed_auth_token):
        auth_token = refreshed_auth_token
    else:  # no refreshed token, try to get the initial longlasting token
        auth_token = os.environ.get('OIDC_AUTH_TOKEN', os.environ.get('PANDA_AUTH_TOKEN'))

    # origin of the token (panda_dev.pilot, ..)
    auth_origin = os.environ.get('OIDC_AUTH_ORIGIN', os.environ.get('PANDA_AUTH_ORIGIN'))

    return auth_token, auth_origin


def _format_curl_headers(plain: bool,  # pylint: disable=too-many-positional-arguments
                         use_oidc: bool,
                         auth_token_content: str,
                         auth_origin: str,
                         user_agent: str,
                         ca_path: str,
                         ca_cert: str) -> tuple[str, str]:
    """Return a safe shell fragment of curl header/cert flags and the bearer token for redaction.

    Uses :func:`shlex.quote` on each header value.

    Args:
        plain: If ``True``, omit ``Accept`` and ``Content-Type`` headers.
        use_oidc: If ``True``, emit ``Authorization: Bearer`` and ``Origin``
            headers instead of client-certificate options.
        auth_token_content: Raw bearer token string (used when *use_oidc* is
            ``True``).
        auth_origin: Token origin string for the ``Origin`` header.
        user_agent: Value for the ``User-Agent`` header.
        ca_path: CA certificate directory path.
        ca_cert: Client certificate/CA certificate file path.

    Returns:
        A two-element tuple ``(fragment, redaction_token)`` where *fragment*
        is a shell-safe string of curl flags ready to embed in a command, and
        *redaction_token* is the bearer token content that should be replaced
        in any log output (empty string when OIDC is not used).
    """
    parts = []
    redaction_token = ''

    # common capath
    parts.append(f'--capath {shlex.quote(ca_path or "")}')

    if use_oidc:
        # Authorization header (quote whole header string)
        parts.append('-H ' + shlex.quote(f'Authorization: Bearer {auth_token_content}'))
        redaction_token = auth_token_content
        if not plain:
            parts.append('-H ' + shlex.quote('Accept: application/json'))
            parts.append('-H ' + shlex.quote('Content-Type: application/json'))
        parts.append('-H ' + shlex.quote(f'Origin: {auth_origin}'))
    else:
        # Only pass --cert/--key when ca_cert is a genuine end-entity certificate.
        # A GSI proxy (multiple PEM blocks) must not be used as a curl client cert:
        # stock OpenSSL rejects the proxy extensions and the TLS handshake fails.
        if ca_cert and not is_proxy_certificate(ca_cert):
            parts.append(f'--cert {shlex.quote(ca_cert)}')
            parts.append(f'--cacert {shlex.quote(ca_cert)}')
            parts.append(f'--key {shlex.quote(ca_cert)}')
        elif ca_cert:
            logger.debug('_format_curl_headers: ca_cert is a GSI proxy - omitting --cert/--key')
        parts.append('-H ' + shlex.quote(f'User-Agent: {user_agent}'))
        if not plain:
            parts.append('-H ' + shlex.quote('Accept: application/json'))
            parts.append('-H ' + shlex.quote('Content-Type: application/json'))

    return ' '.join(parts), redaction_token


def get_curl_command(plain: bool, dat: str, ipv: str) -> tuple[object, str]:
    """Build the curl command string, delegating header construction to :func:`_format_curl_headers`.

    Args:
        plain: If ``True``, omit ``Accept``/``Content-Type`` headers.
        dat: Curl data/config option string to append to the command.
        ipv: Preferred IP family; ``'IPv4'`` adds ``-4`` to the command.

    Returns:
        A two-element tuple ``(command, redaction_token)`` where *command* is
        the full curl command string ready for execution (or ``None`` on
        error), and *redaction_token* is the bearer token string to redact
        from log output.
    """
    auth_token_content = ''
    auth_token, auth_origin = get_local_oidc_token_info()

    command = 'curl'
    if ipv == 'IPv4':
        command += ' -4'

    use_oidc = bool(auth_token and auth_origin)
    if use_oidc:
        path = locate_token(auth_token)
        if os.path.exists(path):
            auth_token_content = read_file(path)
            if not auth_token_content:
                logger.warning(f'failed to read file {path}')
                return None, ''
        else:
            logger.warning(f'path does not exist: {path}')
            return None, ''

    headers_fragment, redact_token = _format_curl_headers(
        plain=plain,
        use_oidc=use_oidc,
        auth_token_content=auth_token_content,
        auth_origin=auth_origin or "",
        user_agent=_ctx.user_agent,
        ca_path=_ctx.capath or "",
        ca_cert=_ctx.cacert or ""
    )

    req = (
        f'{command} -sS --compressed --connect-timeout {config.Pilot.http_connect_timeout} '
        f'--max-time {config.Pilot.http_maxtime} {headers_fragment} {dat}'
    )

    return req, redact_token


def get_vars(url: str, data: dict) -> tuple[str, str]:
    """Build the curl config file path and its URL-encoded content string.

    Args:
        url: Target URL; its basename is used as part of the config filename.
        data: Key/value payload to encode as ``data="key=value"`` lines.

    Returns:
        A two-element tuple ``(filename, strdata)`` where *filename* is the
        absolute path for the temporary curl config file under ``PILOT_HOME``
        and *strdata* is the file content to write.
    """
    strdata = ""
    for key in data:
        strdata += f'data="{urllib.parse.urlencode({key: data[key]})}"\n'
    jobid = f"_{data['job_id']}" if 'job_id' in list(data.keys()) else ""

    # write data to temporary config file
    filename = f"{os.getenv('PILOT_HOME')}/curl_{os.path.basename(url)}{jobid}.config"

    return filename, strdata


def get_curl_config_option(writestatus: bool, url: str, data: dict, filename: str) -> str:
    """Return the curl data option string for use in the curl command.

    When *writestatus* is truthy (the config file was written successfully),
    returns ``--config <filename> <url>``.  Otherwise falls back to inlining
    the URL-encoded data directly in the command string.

    Args:
        writestatus: ``True`` if the curl config file was written successfully.
        url: Target URL.
        data: Payload dict used for the URL-encoded fallback.
        filename: Path to the temporary curl config file.

    Returns:
        The ``dat`` string to append to the curl command.
    """
    if not writestatus:
        logger.warning('failed to create curl config file (will attempt to send JSON body inline)')
        try:
            json_payload = json.dumps(data) if data else ''
            dat = f"--data-raw {shlex.quote(json_payload)} {url}"
        except Exception:  # pylint: disable=broad-exception-caught
            dat = shlex.quote(url + ('?' + urllib.parse.urlencode(data) if data else ''))
    else:
        dat = f'--config {filename} {url}'

    return dat


def execute_urllib(url: str, data: dict, plain: bool, secure: bool) -> urllib.request.Request:
    """Build a :class:`urllib.request.Request` object for the given URL and data.

    Args:
        url: Target URL.
        data: Payload dict to URL-encode and attach as the request body.
        plain: If ``True``, omit the ``Accept: application/json' \
              f'-H {shlex.quote("Content-Type: application/json")}`` header.
        secure: If ``True``, attach the ``User-Agent`` header from ``_ctx``.

    Returns:
        Configured :class:`urllib.request.Request` ready to be passed to
        :func:`~urllib.request.urlopen`.
    """
    req = urllib.request.Request(url, urllib.parse.urlencode(data).encode('ascii'))
    if not plain:
        req.add_header('Accept', 'application/json')
    if secure:
        req.add_header('User-Agent', _ctx.user_agent)

    return req


def get_urlopen_output(req: urllib.request.Request, context: ssl.SSLContext, timeout: float | None = None) -> tuple[int, Any]:
    """Open *req* with :func:`~urllib.request.urlopen` and return the response.

    The caller owns the returned response object: it must read and close it, and
    must be prepared for the read to fail (e.g. ``TimeoutError``), since only the
    connection phase and the response headers are handled here.

    Args:
        req: Prepared :class:`urllib.request.Request` to send.
        context: SSL context to use, or ``None`` for no TLS verification.
        timeout: Socket timeout in seconds for the connection and for each later
            read on the response; defaults to ``config.Pilot.http_maxtime``.

    Returns:
        A two-element tuple ``(exitcode, output)`` where *exitcode* is ``0``
        on success or ``-1`` on any network/HTTP error, and *output* is the
        open response object (or an empty string on error).
    """
    exitcode = -1
    output = ""
    if timeout is None:
        timeout = int(config.Pilot.http_maxtime)
    logger.debug('ok about to open url')
    # note: HTTPError must be caught first since it is a subclass of URLError (and so of OSError).
    # OSError covers URLError, ssl.SSLError, TimeoutError/socket.timeout and connection resets,
    # and HTTPException covers the http.client protocol errors (incl. RemoteDisconnected)
    try:
        output = open_url(req, context=context, timeout=timeout)
    except urllib.error.HTTPError as exc:
        try:
            body = exc.read()
        except (OSError, http_client.HTTPException) as read_exc:
            body = f'(could not read error body: {read_exc})'
        logger.warning(f'server error ({exc.code}): {body}')
    except (OSError, http_client.HTTPException) as exc:
        logger.warning(f'connection error ({type(exc).__name__}): {getattr(exc, "reason", exc)}')
        note_tls_failure(exc)
    else:
        exitcode = 0
    logger.debug(f'ok url opened: exitcode={exitcode}')

    return exitcode, output


@dataclass(frozen=True)
class UpdateResult:
    """Normalized result from a server update attempt."""
    ok: bool
    attempts: int
    response: dict[str, Any | None]
    success: bool | None
    status_code: int | None
    command: str | None
    message: str
    error_type: str | None = None  # e.g. "transport", "protocol", "server"


def _parse_update_response(res: dict[str, Any]) -> tuple[bool, int | None, str | None, str]:
    """Parse a PanDA server update response into a normalised tuple.

    Args:
        res: Response dict from the server (must be a ``dict``).

    Returns:
        A four-element tuple ``(ok, status_code, command, message)`` where
        *ok* is ``True`` only when ``success`` is ``True`` and
        ``StatusCode`` is absent or zero.
    """
    success = res.get("success")
    message = res.get("message") or ""
    data = res.get("data")
    if data is None:
        # the api/v1 envelope sends 'data': None when there is nothing to return, e.g.
        # {'success': False, 'message': 'Pilot attributes for PandaID=.. were already inserted ..', 'data': None},
        # which is the same as a missing data field (and must not hide the server message as a malformed response)
        data = {}

    if success and not data:
        logger.debug(f"Server response success=True, message={message!r} (data not returned)")
        return True, None, None, message

    if not isinstance(data, dict):
        return False, None, None, f"Malformed response: data is {type(data)}"

    status_code = data.get("StatusCode")
    command = data.get("command")

    # Application-level success rule:
    # - success must be True
    # - StatusCode should be 0 (if present)
    if success is True and (status_code is None or status_code == 0):
        return True, status_code, command, message

    # Construct a meaningful message for caller/logging
    if success is False:
        return False, status_code, command, message or "Server returned success=False"
    if status_code is not None and status_code != 0:
        return False, status_code, command, message or f"Server returned StatusCode={status_code}"
    return False, status_code, command, message or "Server response indicated failure"


def send_update(update_function: str, data: dict[str, Any], url: str, port: int, job: Any | None = None, ipv: str = "IPv6", max_attempts: int = 2) -> UpdateResult:  # noqa  # pylint: disable=too-many-positional-arguments
    """Send an update to the PanDA server and validate the response.

    This function distinguishes:
      - transport success: got a response dict back
      - application success: response has success=True and StatusCode==0 (if present)

    It also preserves the existing behavior around REACHED_MAXTIME and delayed
    heartbeats after completion.

    Args:
        update_function: Server endpoint/function name, e.g. 'api/v1/pilot/update_job'.
        data: Payload dict to send.
        url: Server URL (host or base).
        port: Server port.
        job: Job object (optional; used for completion logic and error annotations).
        ipv: 'IPv4' or 'IPv6'.
        max_attempts: Maximum number of attempts for retryable failures.

    Returns:
        UpdateResult with ok=True only when the server accepted the update.
    """
    attempt = 0
    last_res: dict[str, Any | None] = None

    # Preserve REACHED_MAXTIME behavior (as in your current code)
    if os.environ.get("REACHED_MAXTIME") and update_function.endswith("update_job"):
        data["job_status"] = "failed"
        if job:
            set_pilot_state(job=job, state="failed")
            job.completed = True
            msg = "the max batch system time limit has been reached"
            logger.warning(msg)
            job.piloterrorcodes, job.piloterrordiags = errors.add_error_code(errors.REACHEDMAXTIME, msg=get_maxtime_diag(msg))
            add_error_codes(data, job)

    # Prevent delayed heartbeats after completion (as in your current code)
    if job:
        if getattr(job, "completed", False) and getattr(job, "state", None) in {"running", "starting"}:
            logger.warning(f"Will not send job update for {job.state} since the job has already completed")
            return UpdateResult(
                ok=False,
                attempts=0,
                response=None,
                success=None,
                status_code=None,
                command=None,
                message="Job already completed; dropping delayed heartbeat",
                error_type="client",
            )

    while attempt < max_attempts:
        attempt += 1
        logger.info(f"Server update attempt {attempt}/{max_attempts}")

        try:
            pandaserver = get_panda_server(url, port)
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.warning(f"Exception in get_panda_server(): {exc}")
            # retryable (local/transient)
            if attempt < max_attempts:
                sleep(5)
            continue

        # Transport call
        res = send_request(pandaserver, update_function, data, job, ipv)
        last_res = res

        if res is None:
            # transport failed; retry
            logger.warning("No server response (None)")
            if attempt < max_attempts:
                sleep(config.Pilot.update_sleep)
            continue

        if not isinstance(res, dict):
            logger.warning(f"Malformed server response type: {type(res)}")
            if attempt < max_attempts:
                sleep(config.Pilot.update_sleep)
            continue

        ok, status_code, command, msg = _parse_update_response(res)
        if ok:
            return UpdateResult(
                ok=True,
                attempts=attempt,
                response=res,
                success=res.get("success"),
                status_code=status_code,
                command=command if isinstance(command, str) else None,
                message=msg or "",
                error_type=None,
            )

        # Not ok: decide retry behavior
        # If server explicitly says success=False or StatusCode!=0, usually retrying
        # may or may not help; we keep current behavior and retry up to max_attempts.
        logger.warning(
            f"Server update rejected: success={res.get('success')} StatusCode={status_code} message={msg!r}"
        )
        if attempt < max_attempts:
            sleep(config.Pilot.update_sleep)

    # Exhausted attempts
    # If we have a dict response, include parsed fields for caller
    if isinstance(last_res, dict):
        ok, status_code, command, msg = _parse_update_response(last_res)
        return UpdateResult(
            ok=False,
            attempts=max_attempts,
            response=last_res,
            success=last_res.get("success"),
            status_code=status_code,
            command=command if isinstance(command, str) else None,
            message=msg,
            error_type="server" if last_res.get("success") is False or (status_code not in (None, 0)) else "protocol",
        )

    return UpdateResult(
        ok=False,
        attempts=max_attempts,
        response=None,
        success=None,
        status_code=None,
        command=None,
        message="No valid server response after retries",
        error_type="transport",
    )


def _write_payload_file(payload: dict[str, Any], tmpdir: str) -> str:
    """Write JSON payload to a temporary file.

    Args:
        payload: JSON-serializable dictionary.
        tmpdir: Directory where the file should be created.

    Returns:
        Path to the created payload file.
    """
    payload_path = os.path.join(tmpdir, "payload.json")
    with open(payload_path, "w", encoding="utf-8") as pf:
        json.dump(payload, pf, ensure_ascii=False)
        pf.flush()
        os.fsync(pf.fileno())
    return payload_path


def _build_curl_config(  # pylint: disable=too-many-positional-arguments
    url: str,
    payload_path: str,
    user_agent: str,
    token: str | None,
    extra_headers: dict[str, str | None],
    tmpdir: str,
) -> str:
    """Create a curl config file for JSON POST.

    Args:
        url: Target URL.
        payload_path: Path to JSON payload file.
        user_agent: User-Agent string.
        token: Optional OIDC bearer token.
        extra_headers: Additional HTTP headers.
        tmpdir: Directory for config file.

    Returns:
        Path to the curl config file.
    """
    config_lines: list[str] = [f'url = "{url}"']
    config_lines.append(f'header = "User-Agent: {user_agent}"')
    config_lines.append('header = "Accept: application/json"')
    config_lines.append('header = "Content-Type: application/json"')

    headers = (extra_headers.copy() if extra_headers else {})

    if token:
        headers.setdefault("Authorization", f"Bearer {token}")

    for key, value in headers.items():
        safe_value = value.replace('"', '\\"')
        config_lines.append(f'header = "{key}: {safe_value}"')

    config_lines.append(f'data = @{payload_path}')
    config_lines.append("request = POST")

    config_path = os.path.join(tmpdir, "curl_request.config")

    with open(config_path, "w", encoding="utf-8") as cf:
        cf.write("\n".join(config_lines))
        cf.flush()
        os.fsync(cf.fileno())

    # Log config preview (mask token)
    try:
        with open(config_path, "r", encoding="utf-8", errors="replace") as f:
            preview = f.read()[:4096]
        if token:
            preview = preview.replace(token, "<TOKEN_REDACTED>")
        logger.debug(
            "curl config file (%s) contents (first 4096 chars): %s",
            config_path,
            preview,
        )
    except Exception:  # pylint: disable=broad-exception-caught
        logger.debug("could not read back curl config file for logging")

    return config_path


def _build_curl_command(  # pylint: disable=too-many-positional-arguments
    config_path: str,
    cacertfile: str,
    certfile: str | None,
    keyfile: str | None,
    connect_timeout: int,
    total_timeout: int,
    verify: bool,
    use_capath: bool,
    use_token_only: bool,
) -> list[str]:
    """Construct curl command list.

    Args:
        config_path: Path to curl config file.
        cacertfile: CA bundle file or directory.
        certfile: Client certificate file.
        keyfile: Client key file.
        connect_timeout: Curl connection timeout.
        total_timeout: Curl total timeout.
        verify: Whether to verify server certificate.
        use_capath: Use --capath instead of --cacert.
        use_token_only: If True, omit client certificate.

    Returns:
        List of curl command arguments.
    """
    cmd: list[str] = [
        "curl",
        "-sS",
        "--compressed",
        "--connect-timeout",
        str(connect_timeout),
        "--max-time",
        str(total_timeout),
    ]

    if not verify:
        cmd.append("--insecure")

    if use_capath:
        cmd.extend(["--capath", cacertfile])
    else:
        cmd.extend(["--cacert", cacertfile])

    # Never pass a GSI proxy as --cert/--key; unpatched OpenSSL rejects proxy
    # certificate extensions and the TLS handshake will fail on stock worker nodes.
    _certfile_is_proxy = is_proxy_certificate(certfile or "")
    if not use_token_only and certfile and not _certfile_is_proxy:
        cmd.extend(["--cert", certfile])

    if not use_token_only and keyfile and not _certfile_is_proxy:
        cmd.extend(["--key", keyfile])

    cmd.extend(["--config", config_path])

    return cmd


def _run_curl(cmd: list[str]) -> tuple[int, str, str]:
    """Execute curl command.

    Args:
        cmd: Curl command as list.

    Returns:
        Tuple of (return_code, stdout, stderr).
    """
    try:
        logger.info(
            "executing curl fallback: %s",
            " ".join(shlex.quote(x) for x in cmd),
        )
    except Exception:  # pylint: disable=broad-exception-caught
        logger.info("executing curl fallback (command hidden)")

    proc = subprocess.run(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        check=False,
    )

    stdout = proc.stdout or ""
    stderr = proc.stderr or ""

    logger.debug("curl stdout (truncated): %s", stdout[:8192])
    logger.debug("curl stderr (truncated): %s", stderr[:8192])

    return proc.returncode, stdout, stderr


def _parse_curl_json(stdout: str) -> str | dict[str, Any]:
    """Parse JSON output from curl, handling concatenated JSON.

    Args:
        stdout: Raw stdout string from curl.

    Returns:
        Parsed dictionary if JSON detected, otherwise raw string.
    """
    try:
        return json.loads(stdout)
    except json.JSONDecodeError:
        try:
            decoder = json.JSONDecoder()
            obj, idx = decoder.raw_decode(stdout)
            leftover = stdout[idx:].strip()
            if leftover:
                logger.debug(
                    "extra data after first JSON object: %s",
                    leftover[:512],
                )
            return obj
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.warning(
                "failed to parse curl output as JSON: %s",
                exc,
            )
            return stdout


def _curl_config_lines(url: str, headers: dict[str, str], payload_path: str | None) -> list[str]:
    """Return the lines of a curl config file for a request.

    Args:
        url: Full URL, including any query parameters.
        headers: Request headers.
        payload_path: JSON body file for a POST request, or ``None`` for a GET request.

    Returns:
        The config file lines.
    """
    config_lines = [f'url = "{url}"']
    for key, value in headers.items():
        # Escape any double quotes in header values for the config file
        safe_val = value.replace('"', '\\"')
        config_lines.append(f'header = "{key}: {safe_val}"')

    if payload_path:
        config_lines.append(f'data = @{payload_path}')
        config_lines.append("request = POST")
    else:
        config_lines.append("request = GET")

    return config_lines


def _curl_cert_options(certfile: str | None, keyfile: str | None, use_token_only: bool,
                       allow_proxy_cert: bool) -> tuple[list[str], dict[str, str] | None]:
    """Return the curl client-certificate options and the environment for the curl process.

    A GSI proxy is not passed to curl (unpatched OpenSSL rejects proxy-certificate extensions,
    causing TLS handshake errors), unless *allow_proxy_cert* is set, in which case it is passed
    and ``OPENSSL_ALLOW_PROXY_CERTS=1`` is set in the environment of the curl process.

    Args:
        certfile: Client certificate (or proxy) file, or ``None``.
        keyfile: Client key file, or ``None``.
        use_token_only: If ``True``, no client certificate is used.
        allow_proxy_cert: If ``True``, a GSI proxy is passed to curl.

    Returns:
        A tuple ``(options, env)``: the ``--cert``/``--key`` options, and the environment for
        the curl process (``None`` to inherit the pilot's environment).
    """
    if use_token_only:
        return [], None

    certfile_is_proxy = is_proxy_certificate(certfile or "")
    if certfile_is_proxy and not allow_proxy_cert:
        return [], None

    options = []
    if certfile:
        options.extend(["--cert", certfile])
    if keyfile:
        options.extend(["--key", keyfile])
    env = dict(os.environ, OPENSSL_ALLOW_PROXY_CERTS="1") if certfile_is_proxy else None

    return options, env


def send_request_with_token_via_curl_config(  # noqa: C901  # pylint: disable=too-many-arguments,too-many-locals,too-many-branches
    url: str,
    payload: dict[str, Any],
    *,
    token: str | None = None,
    extra_headers: dict[str, str | None] = None,
    use_token_only: bool = False,
    certfile: str | None = None,
    keyfile: str | None = None,
    cacertfile: str | None = None,
    use_capath: bool = False,
    connect_timeout: int = 100,
    total_timeout: int = 120,
    config_dir: str | None = None,
    verify: bool = True,
    force_ipv4: bool = False,
    method: str = "POST",
    allow_proxy_cert: bool = False,
) -> str | dict[str, Any]:
    """Send JSON via curl using a curl config file and return parsed JSON or raw stdout.

    This function writes a payload.json and a curl_request.config in a temporary directory,
    invokes curl with `--config` (so the config contains the URL), and returns either:
      * a parsed dict (the first JSON object), or
      * the raw stdout string if parsing fails, or
      * an error string starting with "failed to send request:" on failure.

    Notes:
      - Do NOT add a default `Origin` header here; callers may add it if required by their server.
      - If `use_token_only` is True we do not add client cert/key options to the curl command.
      - If `token` is supplied it is added as Authorization header. Ensure the token is valid
        for the server and the expected VO (some servers require specific VO information).

    Args:
        url: Full target URL (including scheme and port).
        payload: JSON-serializable dict to send as body.
        token: Optional OIDC bearer token. If provided an 'Authorization: Bearer ...' header is added.
        extra_headers: Optional extra headers to include (dict).
        use_token_only: If True, do NOT pass client cert/key to curl (token-only mode).
        certfile: Path to client certificate (if using X.509).
        keyfile: Path to client key (if separate).
        cacertfile: Path to CA bundle file to use with curl (or directory if use_capath True).
        use_capath: If True, use `--capath` instead of `--cacert`.
        connect_timeout: curl --connect-timeout seconds.
        total_timeout: curl --max-time seconds.
        config_dir: Directory where temporary files should be created (defaults to PILOT_HOME or tmp dir).
        verify: Whether to verify server certificate. If False, pass --insecure to curl.
        force_ipv4: If True, pass ``-4`` to curl to force IPv4. Required on sites (e.g. Karolina HPC)
            where only IPv4 is routed through the HTTP proxy and IPv6 connections are unreachable.
        method: ``"POST"`` (default) sends *payload* as the JSON body. ``"GET"`` sends no body and
            adds *payload* to the URL as query parameters (``None`` values are left out).
        allow_proxy_cert: If True, a GSI proxy given as *certfile* is passed to curl (``--cert``/``--key``)
            with ``OPENSSL_ALLOW_PROXY_CERTS=1`` set, instead of being suppressed.

    Returns:
        dict parsed from server JSON, raw stdout string on parse failure, or error string
        beginning with "failed to send request:" on errors.
    """
    is_get = method.upper() == "GET"
    if is_get:
        url = _merge_query(url, payload)

    tmpdir = None
    payload_path = None
    config_path = None

    try:
        base_tmpdir = config_dir or os.getenv("PILOT_HOME") or tempfile.gettempdir()
        tmpdir = tempfile.mkdtemp(prefix="curl_cfg_", dir=base_tmpdir)

        # Write payload JSON (a GET request has no body)
        if not is_get:
            payload_path = os.path.join(tmpdir, "payload.json")
            with open(payload_path, "w", encoding="utf-8") as pf:
                json.dump(payload, pf, ensure_ascii=False)
                pf.flush()
                os.fsync(pf.fileno())

        # Determine user agent (prefer _ctx if present, then config.Pilot)
        try:
            user_agent = getattr(_ctx, "user_agent", None) or getattr(config.Pilot, "user_agent", "pilot/unknown")
        except Exception:  # pylint: disable=broad-exception-caught
            user_agent = "pilot/unknown"

        # Build headers dictionary (avoid duplicates; extra_headers takes precedence)
        headers: dict[str, str] = {}
        headers["User-Agent"] = user_agent
        headers["Accept"] = "application/json"
        if not is_get:
            headers["Content-Type"] = "application/json"
        # NOTE: Do NOT add a default Origin header here. If the server requires an Origin header,
        # the caller should pass it explicitly in extra_headers.

        if extra_headers:
            # Normalize header keys and values to strings
            for k, v in extra_headers.items():
                if v is None:
                    continue
                headers[str(k)] = str(v)

        if token:
            # Authorization header added, but caller must ensure token is valid for the server
            headers["Authorization"] = f"Bearer {token}"

        # Build curl config lines (use --config so url is inside the config)
        config_lines = _curl_config_lines(url, headers, payload_path)

        # Write curl config
        config_path = os.path.join(tmpdir, "curl_request.config")
        with open(config_path, "w", encoding="utf-8") as cf:
            cf.write("\n".join(config_lines))
            cf.flush()
            os.fsync(cf.fileno())

        # Log preview of config (redact token)
        try:
            with open(config_path, "r", encoding="utf-8", errors="replace") as _cfg_fh:
                cfg_preview = _cfg_fh.read()[:4096]
            if token:
                cfg_preview = cfg_preview.replace(token, "<TOKEN_REDACTED>")
            logger.debug(f"curl config file ({config_path}) contents (first 4096 chars): {cfg_preview}")
        except Exception:  # pylint: disable=broad-exception-caught
            logger.debug("could not read back curl config file for logging")

        # Construct curl command: use --config only
        curl_cmd = [
            "curl",
            "-sS",
            "--compressed",
            "--connect-timeout",
            str(connect_timeout),
            "--max-time",
            str(total_timeout),
        ]

        if force_ipv4:
            curl_cmd.insert(1, "-4")

        if not verify:
            curl_cmd.append("--insecure")

        # CA verification choice
        if use_capath and cacertfile:
            curl_cmd.extend(["--capath", cacertfile])
        elif cacertfile:
            curl_cmd.extend(["--cacert", cacertfile])

        # Include client cert/key unless explicitly token-only or the file is a
        # GSI proxy (unless allow_proxy_cert) - see _curl_cert_options()
        cert_options, curl_env = _curl_cert_options(certfile, keyfile, use_token_only, allow_proxy_cert)
        curl_cmd.extend(cert_options)

        curl_cmd.extend(["--config", config_path])

        # Log command (redact token)
        try:
            safe_cmd = " ".join(shlex.quote(s) for s in curl_cmd)
            if token:
                safe_cmd = safe_cmd.replace(token, "<TOKEN_REDACTED>")
            logger.info(f"executing curl fallback: {safe_cmd}")
        except Exception:  # pylint: disable=broad-exception-caught
            logger.info("executing curl fallback (command hidden)")

        proc = subprocess.run(curl_cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, check=False, env=curl_env)
        stdout = proc.stdout or ""
        stderr = proc.stderr or ""
        retcode = proc.returncode

        logger.debug(f"curl stdout (truncated): {stdout[:8192]}")
        logger.debug(f"curl stderr (truncated): {stderr[:8192]}")

        if retcode != 0:
            if verify and ("self-signed" in stderr.lower() or "certificate" in stderr.lower() or "ssl certificate" in stderr.lower()):
                logger.warning(f"curl failed with certificate verification error. stderr (head): {'; '.join(stderr.splitlines()[:8])}")
            return f"failed to send request: curl exit {retcode}: {stderr[:2000]!s}"

        # Parse first JSON object robustly
        try:
            return json.loads(stdout)
        except json.JSONDecodeError:
            try:
                decoder = json.JSONDecoder()
                obj, idx = decoder.raw_decode(stdout)
                leftover = stdout[idx:].strip()
                if leftover:
                    logger.debug(f"extra data after first JSON object (first 512 chars): {leftover[:512]}")
                return obj
            except Exception as exc:  # pylint: disable=broad-exception-caught
                logger.warning(f"json.loads() failed to parse output={stdout[:2000]!s}; raw_decode also failed: {exc}")
                return stdout

    except Exception as exc:  # pylint: disable=broad-exception-caught
        logger.exception(f"unexpected exception while running curl config fallback: {exc}")
        return f"failed to send request: {exc}"

    finally:
        # Clean up temporary files/dir
        try:
            if payload_path and os.path.exists(payload_path):
                os.remove(payload_path)
        except Exception:  # pylint: disable=broad-exception-caught
            pass
        try:
            if config_path and os.path.exists(config_path):
                os.remove(config_path)
        except Exception:  # pylint: disable=broad-exception-caught
            pass
        try:
            if tmpdir and os.path.isdir(tmpdir):
                shutil.rmtree(tmpdir, ignore_errors=True)
        except Exception:  # pylint: disable=broad-exception-caught
            pass


def make_cacert_with_server_cert(host: str, port: int, orig_cacert: str, out_dir: str | None = None) -> str:
    """Create a new CA bundle by appending the server certificate chain to *orig_cacert*.

    Uses ``openssl s_client -showcerts`` to retrieve the server certificate
    chain and appends each PEM block to a copy of *orig_cacert*.  The
    original file is never modified.

    Note:
        Requires the ``openssl`` command-line tool to be available.  The
        caller should inspect the returned file path for security auditing.

    Args:
        host: Hostname to connect to for certificate retrieval.
        port: Port number for the TLS connection.
        orig_cacert: Path to the existing CA bundle to copy and extend.
        out_dir: Directory for the temporary output files; defaults to
            :func:`tempfile.gettempdir` when ``None``.

    Returns:
        Absolute path to the newly created CA bundle file.

    Raises:
        RuntimeError: If ``openssl s_client`` produces no output or no PEM
            certificate blocks are found in the output.
    """
    base_tmp = out_dir or tempfile.gettempdir()
    tmpdir = tempfile.mkdtemp(prefix="cacert_append_", dir=base_tmp)
    server_chain = os.path.join(tmpdir, "server-chain.pem")
    new_cacert = os.path.join(tmpdir, "cacert_with_server.pem")

    # Run openssl s_client to get the server chain
    cmd = f"openssl s_client -connect {shlex.quote(host)}:{int(port)} -showcerts"
    proc = subprocess.run(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, input="", check=False)
    stdout = proc.stdout or ""
    stderr = proc.stderr or ""
    if not stdout:
        # raise so caller can log and decide
        raise RuntimeError(f"openssl s_client produced no output: {stderr[:2000]!s}")

    # Extract PEM blocks
    pem_blocks = []
    in_block = False
    block_lines = []
    for line in stdout.splitlines():
        if "-----BEGIN CERTIFICATE-----" in line:
            in_block = True
            block_lines = [line]
        elif "-----END CERTIFICATE-----" in line and in_block:
            block_lines.append(line)
            pem_blocks.append("\n".join(block_lines) + "\n")
            in_block = False
        elif in_block:
            block_lines.append(line)

    if not pem_blocks:
        raise RuntimeError("no certificates found in server chain output")

    # Write server-chain.pem
    with open(server_chain, "w", encoding="utf-8") as f:
        for b in pem_blocks:
            f.write(b)

    # Copy orig cacert and append the server chain (binary append)
    shutil.copy(orig_cacert, new_cacert)
    with open(new_cacert, "ab") as out_f, open(server_chain, "rb") as in_f:
        out_f.write(b"\n")
        out_f.write(in_f.read())

    # Secure permissions
    try:
        os.chmod(new_cacert, 0o600)
    except Exception:  # pylint: disable=broad-exception-caught
        pass

    # Log path for inspection by caller
    logger.info("created temporary cacert with server cert appended: %s", new_cacert)
    return new_cacert


def _send_request2(path: str, data: dict) -> Any:
    """Send a PanDA server request with request2(), catching any exception.

    Args:
        path: Full server URL of the endpoint.
        data: Payload dict.

    Returns:
        The return value of :func:`request2`, or ``None`` on an exception.
    """
    try:
        return request2(f'{path}', json_body=data, panda=True)
    except Exception as exc:  # pylint: disable=broad-exception-caught
        logger.warning(f'exception caught in https.request2(): {exc}')
        return None


def send_request(pandaserver: str, update_function: str, data: dict, job: JobData, ipv: str) -> dict | None:
    """Send a single request to the PanDA server and return the response.

    Tries :func:`request2` (urllib) first; falls back to :func:`request`
    (curl) for legacy endpoints.  Sensitive fields in the response are masked
    before logging.

    Args:
        pandaserver: Fully-qualified PanDA server URL (e.g.
            ``'https://pandaserver.cern.ch'``).
        update_function: Endpoint path, e.g. ``'api/v1/pilot/update_job'``.
        data: Payload dict to send.
        job: Job object used to annotate log messages, or ``None``.
        ipv: Internet-protocol version passed to the curl fallback.

    Returns:
        Server response dict, or ``None`` if both backends failed.
    """
    res = None
    time_before = int(time())

    # adjust the server path if the new server API is being used
    if "api/v" in update_function:  # e.g. api/v1
        path = f"{pandaserver}/{update_function}"
    else:
        path = f'{pandaserver}/server/panda/{update_function}'

    logger.debug(f"update_function = {update_function}, path = {path}")

    # first try the new request2 method based on urllib. If that fails, revert to the old request method using curl
    # (directly, if urllib TLS is known not to work on this node)
    if urllib_tls_broken():
        logger.info("urllib TLS does not work on this node - will send the request with curl")
        res = None
    else:
        res = _send_request2(path, data)

    # The server rejected the authentication (and any X.509 failover failed). The curl fallback
    # would only resend the same token, so it is skipped.
    if is_token_rejection(res):
        logger.warning(f'request2() failed since the server rejected the authentication (curl fallback skipped): {res}')
        return None

    # A non-empty error string from request2() is a transport failure, not a
    # successful response.  Treat it the same as None so the curl fallback fires.
    if isinstance(res, str):
        logger.warning(f'request2() returned error string (will try curl fallback): {res}')
        res = None

    if not res:
        logger.warning('failed to send request using urllib based request2(), will try curl based request()')
        try:
            res = request(f'{pandaserver}/{update_function}', data=data, ipv=ipv)
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.warning(f'exception caught in https.request(): {exc}')

    if isinstance(res, str):
        logger.warning(f"panda server returned a string instead of a dictionary: {res}")
        return None

    if res:
        txt = f'server {update_function} request completed in {int(time()) - time_before}s'
        if job:
            txt += f' for job {job.jobid}'
        logger.info(txt)

        # hide sensitive info
        # Determine the nested dict that contains 'pilotSecrets'
        #logger.debug(f"res={res}")
        log_res, _ = mask_sensitive_response(res)
        logger.info(f'server responded with: res = {log_res}')
    else:
        logger.warning(f'server {update_function} request failed both with urllib and curl')

    return res


def get_panda_server(url: str, port: int, update_server: bool = True) -> str:
    """Resolve and optionally randomise the PanDA server URL.

    When *url* is non-empty it is parsed and normalised; otherwise the value
    from the pilot config is used.  The hostname ``pandaserver.cern.ch`` is
    then replaced with the host name of a randomly chosen server behind that
    DNS alias, providing basic load balancing.  The randomisation is skipped
    if *update_server* is ``False``, or if it has been disabled with the
    pilot option ``--no-server-randomization`` (e.g. for sites where an
    outbound proxy only allows ``pandaserver.cern.ch``).

    Args:
        url: Server URL from pilot options (port may be embedded or supplied
            separately); pass an empty string to use the config default.
        port: Port number to embed in the URL when not already present in
            *url*.
        update_server: ``False`` if the pilot does not update the server
            (pilot option ``--noserverupdate``), in which case no DNS
            randomisation is attempted.

    Returns:
        Fully-qualified server URL string ready for use in requests.
    """
    if url != '':
        parsedurl = url.split('://')
        scheme = None
        if len(parsedurl) == 2:
            scheme = parsedurl[0]
            loc = parsedurl[1]
        else:
            loc = parsedurl[0]

        parsedloc = loc.split(':')
        loc = parsedloc[0]

        # if a port is provided in the url, then override the port argument
        if len(parsedloc) == 2:
            port = parsedloc[1]
        # default scheme to https
        if not scheme:
            scheme = "https"
        portstr = f":{port}" if port else ""
        pandaserver = f"{scheme}://{loc}{portstr}"
    else:
        pandaserver = config.Pilot.pandaserver
        if not pandaserver.startswith('http'):
            pandaserver = 'https://' + pandaserver

    if not update_server:
        return pandaserver

    if not pilot_cache.randomize_server:
        logger.debug(f'server randomization is disabled - will use {pandaserver}')
        return pandaserver

    return randomize_panda_server(pandaserver)


def randomize_panda_server(pandaserver: str) -> str:
    """Replace ``pandaserver.cern.ch`` in *pandaserver* with the host name of a randomly chosen server behind it.

    The servers are found via DNS.  If the lookup fails, *pandaserver* is returned unchanged.  A URL that does
    not contain ``pandaserver.cern.ch`` is also returned unchanged.

    Args:
        pandaserver: Fully-qualified server URL, e.g. ``'https://pandaserver.cern.ch:25443'``.

    Returns:
        The server URL with the alias replaced, e.g. ``'https://aipanda094.cern.ch:25443'``.
    """
    # set a timeout to prevent potential hanging due to problems with DNS resolution, or if the DNS
    # server is slow to respond
    socket.setdefaulttimeout(config.Pilot.http_maxtime)

    # add randomization for PanDA server
    default = 'pandaserver.cern.ch'
    if default in pandaserver:
        try:
            rnd = random.choice([socket.getfqdn(vv) for vv in {v[-1][0] for v in socket.getaddrinfo(default, 25443, socket.AF_INET)}])
        except (socket.herror, socket.gaierror) as exc:
            logger.warning(f'failed to get address from socket: {exc} - will use default server ({pandaserver})')
        else:
            pandaserver = pandaserver.replace(default, rnd)
            logger.debug(f'updated {default} to {pandaserver}')

    return pandaserver


def add_error_codes(data: dict, job: JobData) -> None:
    """Populate *data* with error-code fields from *job*.

    Extracts pilot error codes/diagnostics, transaction exit code, and
    executable error code from the job object and writes them into *data*
    ready for submission to the PanDA server.  Timestamps are stripped from
    diagnostic strings.  SIGTERM errors on Kubernetes resources are remapped
    to ``PREEMPTION``.

    Args:
        data: Mutable payload dict to update in-place.
        job: Job object providing error codes and diagnostics.
    """
    # error codes
    pilot_error_code = job.piloterrorcode
    pilot_error_codes = job.piloterrorcodes
    if pilot_error_codes != []:
        logger.warning(f'pilot_error_code(s) = {pilot_error_codes} (will report primary/first error code)')
        data['pilot_error_code'] = int(pilot_error_codes[0])
    else:
        data['pilot_error_code'] = int(pilot_error_code)

    def remove_timestamp(log_entry: str) -> str:
        """Strip a ``YYYY-MM-DD HH:MM:SS[,mmm]`` timestamp from a log entry.

        Args:
            log_entry: Log entry string that may contain a leading timestamp.

        Returns:
            The entry with the timestamp removed and surrounding whitespace
            stripped.
        """
        return sub(r'\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(?:,\d{1,3})?', '', log_entry).strip()

    # add error info
    pilot_error_diag = job.piloterrordiag
    pilot_error_diags = job.piloterrordiags
    if pilot_error_diags != []:
        # filter out any timestamps that might mess up monitoring (https://its.cern.ch/jira/browse/ATLASPANDA-1324)
        # pilot_error_diags = [remove_timestamp(diag) for diag in pilot_error_diags]
        pilot_error_diags_cleaned = []
        for diag in pilot_error_diags:
            if isinstance(diag, str):
                pilot_error_diags_cleaned.append(remove_timestamp(diag))
            else:
                # Optionally log or convert to string
                pilot_error_diags_cleaned.append(remove_timestamp(str(diag)))
                logger.warning(f'pilot_error_diag(s) contains non-string value: {diag} (converted to string)')
        pilot_error_diags = pilot_error_diags_cleaned

        logger.warning(f'pilot_error_diag(s) = {pilot_error_diags} (will report primary/first error diag)')
        data['pilot_error_diag'] = pilot_error_diags[0]
    else:
        data['pilot_error_diag'] = pilot_error_diag

    # special case for SIGTERM failures on Kubernetes resources
    if data.get('pilot_error_code') == errors.SIGTERM:
        if is_kubernetes_resource():
            logger.warning('resetting SIGTERM error to PREEMPTION for Kubernetes resource')
            data['pilot_error_code'] = errors.PREEMPTION
            data['pilot_error_diag'] = errors.get_error_code(errors.PREEMPTION)

    data['trans_exit_code'] = job.transexitcode
    data['exe_error_code'] = job.exeerrorcode
    data['exe_error_diag'] = job.exeerrordiag


def get_server_command(url: str, port: int, cmd: str = 'api/v1/pilot/acquire_jobs') -> str:
    """Build the full URL for a PanDA server API command.

    Appends *port* to *url* when it is not already present, ensures an
    ``https://`` scheme, applies DNS randomisation via :func:`get_panda_server`,
    and returns the endpoint URL.

    Args:
        url: PanDA server base URL from pilot options, or empty string to use
            the config default.
        port: Server port number.
        cmd: API path to append (default ``'api/v1/pilot/acquire_jobs'``).

    Returns:
        Fully-qualified URL string for the requested API endpoint.
    """
    if url != "":
        port_pattern = '.:([0-9]+)'
        if not findall(port_pattern, url):
            url = url + f':{port}'
        else:
            logger.debug(f'URL already contains port: {url}')
    else:
        url = config.Pilot.pandaserver
    if url == "":
        logger.fatal('PanDA server url not set (either as pilot option or in config file)')
    elif not url.startswith("http"):
        url = 'https://' + url
        logger.warning('detected missing protocol in server url (added)')

    # randomize server name
    url = get_panda_server(url, port)

    if "api/v" in cmd:
        return f'{url}/{cmd}'
    return f'{url}/server/panda/{cmd}'


def get_headers(use_oidc_token: bool, auth_token_content: str | None = None,
                auth_origin: str | None = None,
                content_type: str = "application/json", accept: bool = False) -> dict:
    """Build the HTTP request headers dict.

    Always includes ``User-Agent``.  When *use_oidc_token* is ``True``, adds
    ``Authorization: Bearer <token>`` and ``Origin`` headers.  When
    *content_type* is non-empty, adds ``Content-Type`` (and optionally
    ``Accept`` when *accept* is ``True``).

    Args:
        use_oidc_token: If ``True``, include OIDC bearer-token auth headers.
        auth_token_content: Raw bearer token string (required when
            *use_oidc_token* is ``True``).
        auth_origin: Token origin string for the ``Origin`` header (required
            when *use_oidc_token* is ``True``).
        content_type: Value for the ``Content-Type`` header; pass an empty
            string to omit it.
        accept: If ``True`` and *content_type* is non-empty, also set
            ``Accept`` to *content_type*.

    Returns:
        Dict of HTTP header name/value pairs ready to pass to
        :class:`urllib.request.Request`.
    """
    if use_oidc_token:
        headers = {
            "Authorization": f"Bearer {auth_token_content}",
            # "Accept": "application/json",  # what is the difference with "Content-Type"? See else: below
            "Origin": auth_origin,
        }
    else:
        headers = {}

    # always add the user agent
    headers["User-Agent"] = _ctx.user_agent

    # only add the content type if there is a body to send (that is of type application/json)
    if content_type:
        headers["Content-Type"] = content_type
        if accept:
            headers["Accept"] = content_type

    return headers


def get_ssl_context() -> ssl.SSLContext:
    """Create and return a bare :class:`ssl.SSLContext`.

    Uses ``ssl.SSLContext(protocol=None)`` on Python 3.10+ and falls back to
    the no-argument form on older ssl versions.  The caller is responsible for
    configuring certificate verification and loading cert chains.

    Returns:
        A new, unconfigured :class:`ssl.SSLContext`.
    """
    # should be
    # ssl_context = ssl.SSLContext(protocol=ssl.PROTOCOL_TLS_CLIENT)
    # but it doesn't work, so use this for now even if it throws a deprecation warning
    # logger.info(f'ssl.OPENSSL_VERSION_INFO={ssl.OPENSSL_VERSION_INFO}')
    try:  # for ssl version 3.0 and python 3.10+
        # ssl_context = ssl.SSLContext(protocol=ssl.PROTOCOL_TLS_CLIENT)
        ssl_context = ssl.SSLContext(protocol=None)
    except Exception:  # for ssl version 1.0  # pylint: disable=broad-exception-caught
        ssl_context = ssl.SSLContext()

    return ssl_context


def get_auth_token_content2(auth_token: str, key: bool = False) -> str:
    """Read and return the content of an OIDC token file.

    Locates the token via :func:`locate_token` and reads its content.  Returns
    an empty string and logs a warning if the file cannot be found or read.

    Args:
        auth_token: Token file name or path to locate and read.
        key: If ``True``, locate the token key file rather than the token
            itself.

    Returns:
        File content as a string, or an empty string on failure.
    """
    path = locate_token(auth_token, key=key)
    if os.path.exists(path):
        auth_token_content = read_file(path)
        if not auth_token_content:
            logger.warning(f'failed to read file {path}')
            return ""
        logger.info(f'read contents from file {path} (length = {len(auth_token_content)})')
    else:
        if not path:
            logger.warning('token could not be located (path is not set - make sure OIDC env vars are set)')
        else:
            logger.warning(f'path does not exist: {path}')
        return ""

    return auth_token_content


def create_ipv4_connection(address: tuple[str, int], timeout: Any = socket._GLOBAL_DEFAULT_TIMEOUT,
                           source_address: tuple[str, int] | None = None, **_kwargs: Any) -> socket.socket:
    """Connect to *address* over IPv4 only; a drop-in replacement for :func:`socket.create_connection`.

    All IPv4 addresses of the host are tried in turn, as :func:`socket.create_connection` does for
    all address families.

    Args:
        address: ``(host, port)`` tuple.
        timeout: Socket time-out in seconds (the global default when not given).
        source_address: Optional ``(host, port)`` to bind to before connecting.
        **_kwargs: Ignored (e.g. ``all_errors`` in Python >= 3.11).

    Returns:
        The connected socket.

    Raises:
        OSError: If the host has no IPv4 address or no connection could be made.
    """
    host, port = address
    error = None
    for family, socktype, proto, _, sockaddr in socket.getaddrinfo(host, port, socket.AF_INET, socket.SOCK_STREAM):
        sock = None
        try:
            sock = socket.socket(family, socktype, proto)
            if timeout is not socket._GLOBAL_DEFAULT_TIMEOUT:
                sock.settimeout(timeout)
            if source_address:
                sock.bind(source_address)
            sock.connect(sockaddr)
            return sock
        except OSError as exc:
            error = exc
            if sock is not None:
                sock.close()

    raise error if error else OSError(f"no IPv4 address found for {host}")


class _IPv4HTTPConnection(http_client.HTTPConnection):
    """HTTP connection that connects over IPv4 only."""

    def __init__(self, *args: Any, **kwargs: Any):
        """Initialise the connection and replace its connect function."""
        super().__init__(*args, **kwargs)
        self._create_connection = create_ipv4_connection


class _IPv4HTTPSConnection(http_client.HTTPSConnection):
    """HTTPS connection that connects over IPv4 only (also to an HTTP proxy, for CONNECT tunnels)."""

    def __init__(self, *args: Any, **kwargs: Any):
        """Initialise the connection and replace its connect function."""
        super().__init__(*args, **kwargs)
        self._create_connection = create_ipv4_connection


class IPv4HTTPHandler(urllib.request.HTTPHandler):
    """urllib HTTP handler that forces connections to use IPv4 (``AF_INET``).

    Used by :func:`install_ipv4_opener` and :func:`open_url` when the environment
    variable ``PILOT_IP_VERSION`` is ``'IPv4'``.
    """

    def http_open(self, req: urllib.request.Request) -> Any:
        """Open an HTTP connection over IPv4.

        Args:
            req: urllib request object.

        Returns:
            HTTP response object.
        """
        return self.do_open(_IPv4HTTPConnection, req)


class IPv4HTTPSHandler(urllib.request.HTTPSHandler):
    """urllib HTTPS handler that forces connections to use IPv4 (``AF_INET``).

    Used by :func:`install_ipv4_opener` and :func:`open_url` when the environment
    variable ``PILOT_IP_VERSION`` is ``'IPv4'``.
    """

    def https_open(self, req: urllib.request.Request) -> Any:
        """Open an HTTPS connection over IPv4, using the handler's SSL context.

        Args:
            req: urllib request object.

        Returns:
            HTTP response object.
        """
        return self.do_open(_IPv4HTTPSConnection, req, context=self._context)


def ipv4_forced() -> bool:
    """Return ``True`` if server communication must use IPv4 (``PILOT_IP_VERSION=IPv4``).

    Returns:
        ``True`` if IPv4 is forced, ``False`` if the system's address selection is used.
    """
    return os.environ.get("PILOT_IP_VERSION") == "IPv4"


def open_url(req: urllib.request.Request | str, context: ssl.SSLContext | None = None, timeout: Any = None) -> Any:
    """Open *req* like :func:`urllib.request.urlopen`, over IPv4 only when :func:`ipv4_forced`.

    ``urlopen(req, context=...)`` builds a fresh opener and ignores any opener installed with
    :func:`urllib.request.install_opener`, so IPv4 must be forced per request.

    Args:
        req: Request object or URL.
        context: SSL context for HTTPS, or ``None`` for the default.
        timeout: Socket time-out in seconds; ``None`` means the global default.

    Returns:
        The response object (the caller must close it, e.g. with ``with``).
    """
    _timeout = socket._GLOBAL_DEFAULT_TIMEOUT if timeout is None else timeout
    if ipv4_forced():
        opener = urllib.request.build_opener(IPv4HTTPSHandler(context=context), IPv4HTTPHandler())
        return opener.open(req, timeout=_timeout)

    return urllib.request.urlopen(req, context=context, timeout=_timeout)


def _merge_query(url: str, params: dict[str, Any]) -> str:
    """Merge *params* into the query string of *url*.

    Existing query parameters are preserved; *params* values override them.
    ``None`` values are skipped.  Lists and tuples produce repeated query
    arguments (``doseq=True``).

    Args:
        url: Base URL that may already contain a query string.
        params: Additional query parameters to merge in.

    Returns:
        URL with the merged query string.
    """
    if not params:
        return url

    parts = urllib.parse.urlsplit(url)
    existing = urllib.parse.parse_qs(parts.query, keep_blank_values=True)

    # Add/override with new params
    for k, v in params.items():
        if v is None:
            continue
        if isinstance(v, (list, tuple)):
            existing[k] = [str(x) for x in v]
        else:
            existing[k] = [str(v)]

    new_query = urllib.parse.urlencode(existing, doseq=True)
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc, parts.path, new_query, parts.fragment))


# --- small helpers to reduce complexity in request2() ---

def _decide_method(json_body: dict[str, Any | None] | list[dict[str, Any]], method: str | None) -> str:
    """Return the HTTP method to use for a request.

    Args:
        json_body: Request body dict; its presence implies ``POST``.
        method: Caller-supplied method string, or ``None`` to infer.

    Returns:
        Upper-cased HTTP method string: ``'GET'`` when *json_body* is ``None``
        and *method* is unset, ``'POST'`` when *json_body* is provided, or the
        upper-cased *method* string if explicitly given.
    """
    if method:
        return method.upper()
    return "GET" if json_body is None else "POST"


def _get_auth_and_headers(url: str, panda: bool) -> tuple[dict[str, str], bool]:
    """Build request headers and determine whether OIDC auth is active.

    Reads the local OIDC token info, optionally reads the token content, and
    delegates to :func:`get_headers` to assemble the final header dict.  Never
    raises; logs a warning if the token content cannot be read.

    Args:
        url: Target URL; used to decide whether to include ``Accept`` header
            (present when the path contains ``'api/v'``).
        panda: If ``True``, OIDC auth is enabled when a token and origin are
            both available.

    Returns:
        A two-element tuple ``(headers, use_oidc_token)`` where *headers* is
        ready for use in a :class:`urllib.request.Request` and
        *use_oidc_token* indicates whether OIDC auth was applied.
    """
    auth_token, auth_origin = get_local_oidc_token_info()
    use_oidc_token = bool(auth_token and auth_origin and panda)

    auth_token_content = get_auth_token_content(auth_token) if use_oidc_token else ""
    if not auth_token_content and use_oidc_token:
        logger.warning("OIDC_AUTH_TOKEN/PANDA_AUTH_TOKEN content could not be read")
        # calling function will decide what to do (we return headers but caller may bail)
    accept = "api/v" in url
    headers = get_headers(use_oidc_token, auth_token_content, auth_origin, accept=accept)
    return headers, use_oidc_token


def _prepare_body_and_headers(url: str, json_body: dict[str, Any | None] | list[dict[str, Any]], compressed: bool, headers: dict[str, str]) -> bytes | None:
    """Prepare request body bytes and adjust headers for the outgoing request.

    Behaviour:
    - Returns ``None`` when *json_body* is ``None`` (GET-style request).
    - Gzip-compresses the JSON body and sets ``Content-Encoding: gzip`` when
      *compressed* is ``True`` and the URL contains ``'api/v'``.
    - Otherwise returns plain UTF-8-encoded JSON bytes.

    Args:
        url: Target URL; controls whether compression is applied.
        json_body: Request body dict to JSON-serialise, or ``None``.
        compressed: If ``True``, apply gzip compression for API endpoints.
        headers: Mutable headers dict; updated in-place (``Content-Type`` and
            optionally ``Content-Encoding`` are set).

    Returns:
        Encoded body bytes, or ``None`` for requests without a body.
    """
    if json_body is None:
        return None

    headers.setdefault("Content-Type", "application/json")
    payload = json.dumps(json_body).encode("utf-8")
    if compressed and "api/v" in url:
        headers["Content-Encoding"] = "gzip"
        rdata_out = BytesIO()
        with GzipFile(fileobj=rdata_out, mode="w") as f_gzip:
            f_gzip.write(payload)
        return rdata_out.getvalue()
    return payload


def _get_ssl_context(use_oidc_token: bool) -> ssl.SSLContext:
    """Create an :class:`ssl.SSLContext` configured with the module CA directory.

    Server-certificate verification is always enabled.  Client certificate
    loading is left to the caller when X.509 mTLS is required.  Falls back
    to :func:`ssl.create_default_context` with no arguments if the grid CA
    directory is unavailable.

    Args:
        use_oidc_token: Unused; present for API symmetry with callers that
            pass the OIDC flag.

    Returns:
        A configured :class:`ssl.SSLContext` ready for use with
        :func:`urllib.request.urlopen`.
    """
    if use_oidc_token:
        pass  # to bypass pylint error
    capath_val = getattr(_ctx, "capath", None)
    # cacert_val = getattr(_ctx, "cacert", None)

    try:
        # Pass capath (grid CA dir) AND cafile together — matches https_setup()
        context = ssl.create_default_context(
            capath=capath_val or None,
            cafile=None,  # user proxy is NOT a CA file; don't pass it here
        )
        # Optionally also load certifi as a fallback if the grid CA dir is absent
        if not capath_val:
            try:
                if certifi:
                    context.load_verify_locations(cafile=certifi.where())
            except Exception:  # pylint: disable=broad-exception-caught
                pass
    except Exception as exc:  # pylint: disable=broad-exception-caught
        logger.warning(f"failed to create SSL context with capath={capath_val}: {exc}, falling back to default")
        context = ssl.create_default_context()

    return context


def _parse_response_text(text: str) -> str | dict[str, Any]:
    """Parse a textual server response into a dict where possible.

    Tries three strategies in order: JSON, query-string (``key=val&…``), and
    Python-literal :func:`ast.literal_eval`.  Returns the raw string when all
    strategies fail.  The special value ``"Succeeded"`` is normalised to
    ``{"StatusCode": "0"}``.

    Args:
        text: Raw response text from the server.

    Returns:
        Parsed :class:`dict` on success, or the original string on failure.
    """
    text = (text or "").strip()
    if text == "Succeeded":
        return {"StatusCode": "0"}

    # Try JSON first (most common)
    if text.startswith("{") and text.endswith("}"):
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            pass

    # Try query-string style: "a=1&b=2"
    try:
        query_dict = urllib.parse.parse_qs(text)
        if query_dict:
            return {k: v[0] if len(v) == 1 else v for k, v in query_dict.items()}
    except Exception:  # pylint: disable=broad-exception-caught
        pass

    # Try to salvage python dict-like text
    try:
        maybe = ast.literal_eval(text)
        if isinstance(maybe, dict):
            return maybe
    except Exception:  # pylint: disable=broad-exception-caught
        pass

    # Last resort: return raw string
    return text


def _ensure_numeric_fields(payload: dict[str, Any | None]) -> None:
    """Normalise common numeric payload fields from strings to integers in-place.

    Best-effort: fields that cannot be converted are left unchanged.  This
    prevents server-side type errors for fields such as ``memory`` or
    ``disk_space`` that occasionally arrive as strings.

    Args:
        payload: Mutable request payload dict to update, or ``None`` (no-op).
    """
    if not isinstance(payload, dict):
        return
    for key in ("memory", "disk_space", "core_count", "attempt_nr", "attempt_number", "worker_id"):
        if key in payload:
            v = payload.get(key)
            if isinstance(v, str):
                try:
                    # try to remove commas and plus signs if present
                    cleaned = v.replace(",", "").split("+")[0]
                    payload[key] = int(cleaned)
                except Exception:  # pylint: disable=broad-exception-caught
                    # leave as-is if conversion fails
                    pass


def request2(url: str = "", *, params: dict[str, Any | None] = None, json_body: dict[str, Any | None] | list[dict[str, Any]] = None, secure: bool = True, compressed: bool = True, panda: bool = False, method: str | None = None, timeout: int | None = None) -> str | dict[str, Any]:  # noqa  # pylint: disable=too-many-locals
    """Send an HTTPS request supporting both OIDC token and X.509 client-certificate auth.

    The method is inferred from *json_body* (``POST`` when present, ``GET``
    otherwise) unless *method* is given explicitly.  Query parameters are
    merged into the URL.  JSON bodies are gzip-compressed for ``api/v``
    endpoints when *compressed* is ``True``, with a single uncompressed retry
    on HTTP 5xx.  Response text is parsed into a dict where possible.

    Args:
        url: Target URL.
        params: Query-string parameters merged into *url*.
        json_body: Dict (or list, e.g. bulk Rucio traces) to JSON-serialise
            as the request body; implies ``POST`` when present.
        secure: If ``False``, TLS certificate verification is disabled.
        compressed: If ``True``, gzip JSON bodies for API endpoints.
        panda: If ``True``, use OIDC token authentication when available.
        method: Explicit HTTP method override (case-insensitive).
        timeout: Request time-out in seconds; ``None`` means
            ``config.Pilot.http_maxtime``.

    Returns:
        Parsed :class:`dict` when the response is valid JSON, otherwise the
        raw response string.  Returns an error string beginning with
        ``"failed to send request:"`` on network or HTTP errors.
    """
    params = params or {}
    method = _decide_method(json_body, method)
    request_timeout = timeout if timeout is not None else config.Pilot.http_maxtime

    ipv = os.environ.get("PILOT_IP_VERSION")
    logger.info(f"url = {url}, secure = {secure}, compressed = {compressed}, ipv = {ipv}, method = {method}")

    # Ensure HTTPS setup is available
    if not getattr(_ctx, "cacert", None):
        logger.debug('calling https_setup to ensure SSL context is configured')
        https_setup(None, get_pilot_version())

    # Determine OIDC usage (x509_mode: the token is configured but X.509 is used instead, see _select_auth())
    auth_token_name, auth_origin, use_oidc_token, x509_mode = _select_auth(panda)
    token_configured = use_oidc_token or x509_mode

    auth_token_content = ""
    if use_oidc_token:
        auth_token_content = get_auth_token_content(auth_token_name)
        if not auth_token_content:
            logger.warning(f"OIDC token requested but token content unreadable for token '{auth_token_name}'")
            return ""

    # Only add Accept if new API is used
    accept = "api/v" in url
    headers = get_headers(use_oidc_token, auth_token_content, auth_origin, accept=accept)

    # Merge params into URL
    url = _merge_query(url, params)

    # Disallow GET with body: explicit error (prevents silent misuse)
    if method and method.upper() == "GET" and json_body is not None:
        raise ValueError("GET requests must not include json_body; use 'params=' instead")

    # Normalize some numeric fields to ints when possible (best-effort)
    try:
        _ensure_numeric_fields(json_body)
    except Exception:  # pylint: disable=broad-exception-caught
        logger.debug("numeric field normalization skipped or failed")

    # Log preview of outgoing JSON body for debugging
    if json_body is not None:
        try:
            logger.debug(f"outgoing JSON payload preview: {json.dumps(json_body, ensure_ascii=False)[:1024]}")
        except Exception:  # pylint: disable=broad-exception-caught
            logger.debug("failed to create outgoing payload preview")

    # Prepare body bytes and headers (helper will set Content-Encoding if gzipped)
    data_bytes = _prepare_body_and_headers(url, json_body, compressed, headers)

    logger.info(f"params = {params}")
    logger.info(f"json_body = {json_body}")
    logger.info(f"headers = {hide_token(headers.copy())}")
    logger.debug(f"data_bytes length = {len(data_bytes) if data_bytes is not None else 0}")

    # Build urllib request
    req = urllib.request.Request(url, data=data_bytes, headers=headers, method=method)

    # SSL context and certificate handling
    ssl_context = _get_ssl_context(use_oidc_token)

    # If not using OIDC token, attempt to load X.509 client cert (mTLS) into context
    if not use_oidc_token:
        try:
            if getattr(_ctx, "cacert", None):
                ssl_context.load_cert_chain(certfile=_ctx.cacert, keyfile=_ctx.cacert)
                logger.debug(f"loaded X.509 client cert/key from '{_ctx.cacert}'")
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.warning(f"failed to load X.509 client cert/key ('{getattr(_ctx, 'cacert', None)}'): {exc}")

    if not secure:
        ssl_context.check_hostname = False
        ssl_context.verify_mode = ssl.CERT_NONE

    # IP family handling (open_url() forces IPv4 when PILOT_IP_VERSION is IPv4)
    if ipv == "IPv4":
        logger.info("will use IPv4 in server communication")
    else:
        logger.info("will use the system default IP version in server communication (IPv4 not forced)")

    # Send request
    ret_text: str | None = None
    try:
        logger.debug("sending request to server")
        with open_url(req, context=ssl_context, timeout=request_timeout) as response:
            logger.info(f"response.status={response.status}, response.reason={response.reason}")
            ret_text = response.read().decode("utf-8")
        logger.debug("sent request to server")
    except urllib.error.HTTPError as http_exc:
        # HTTPError may include body - attempt to read it for diagnostics
        try:
            body = http_exc.read().decode("utf-8", errors="replace")
        except Exception:  # pylint: disable=broad-exception-caught
            body = "<no body available>"

        code = getattr(http_exc, "code", "<no-code>")
        reason = getattr(http_exc, "reason", "<no-reason>")
        logger.warning(f"failed to send request: HTTP Error {code}: {reason}. Server response body: {body[:2048]}")

        # Retry once without gzip if server-side 5xx and we originally sent gzip
        try:
            code_int = int(code)
        except Exception:  # pylint: disable=broad-exception-caught
            code_int = 0

        # the server rejected the authentication of a PanDA server request
        if token_configured and is_token_auth_failure(code_int, body):
            failure = f"failed to send request: HTTP Error {code}: {reason} ({TOKEN_REJECTED})"
            return _handle_auth_rejection(req, data_bytes, x509_mode, failure, secure)

        if 500 <= code_int < 600 and json_body is not None and compressed:
            logger.info("server returned 5xx -> retrying once without gzip compression")
            try:
                headers_retry = dict(headers)
                headers_retry.pop("Content-Encoding", None)
                payload_retry = json.dumps(json_body).encode("utf-8")
                logger.debug(f"retry JSON payload preview: {payload_retry.decode('utf-8', errors='replace')[:1024]}")
                req_retry = urllib.request.Request(url, data=payload_retry, headers=headers_retry, method=method)
                with open_url(req_retry, context=ssl_context, timeout=request_timeout) as response:
                    logger.info(f"[retry no-gzip] response.status={response.status}, response.reason={response.reason}")
                    ret_text = response.read().decode("utf-8")
                logger.debug("sent retry (no-gzip) to server")
            except Exception as retry_exc:  # pylint: disable=broad-exception-caught
                logger.warning(f"retry without gzip failed: {retry_exc}")
                return f"failed to send request: HTTP Error {code}: {reason}"
        else:
            return f"failed to send request: HTTP Error {code}: {reason}"

    # a read time-out raises socket.timeout, which only became an alias of TimeoutError in Python 3.10
    except (urllib.error.URLError, http_client.RemoteDisconnected, TimeoutError, socket.timeout,  # pylint: disable=overlapping-except
            ssl.SSLError) as exc:
        ret = f"failed to send request: {exc}"
        logger.warning(ret)
        note_tls_failure(exc)
        return ret

    # any response means that the server accepted the authentication
    if token_configured:
        pilot_cache.token_rejected = False

    # Parse textual response into dict when possible
    if secure and isinstance(ret_text, str):
        return _parse_response_text(ret_text)

    return ret_text


def _select_auth(panda: bool) -> tuple[str | None, str | None, bool, bool]:
    """Select the authentication for a request and log the choice.

    The OIDC token is used for PanDA server requests when a token and origin are configured.
    Once the server has rejected the token and an X.509 retry succeeded, X.509 is used instead
    until a newer token has been downloaded (see :func:`_retry_with_x509`).

    Args:
        panda: ``True`` for PanDA server requests.

    Returns:
        A tuple ``(auth_token_name, auth_origin, use_oidc_token, x509_mode)`` where *x509_mode*
        is ``True`` when X.509 replaces a configured token.
    """
    auth_token_name, auth_origin = get_local_oidc_token_info()
    use_oidc_token = bool(auth_token_name and auth_origin and panda)
    x509_mode = use_oidc_token and pilot_cache.token_x509_mode and x509_failover_available()
    if x509_mode:
        use_oidc_token = False
        logger.info("will use X.509 authentication (the OIDC token was rejected by the server earlier)")
    else:
        logger.info("will use OIDC token authentication" if use_oidc_token else "will not use OIDC token authentication")

    return auth_token_name, auth_origin, use_oidc_token, x509_mode


def _handle_auth_rejection(req: urllib.request.Request, data_bytes: bytes | None, x509_mode: bool,
                           failure: str, secure: bool) -> str | dict[str, Any]:
    """Handle a PanDA server request whose authentication was rejected.

    A rejected token is followed by an X.509 retry. A rejected X.509 request (in X.509 mode)
    ends X.509 mode, so that the next request tries the token again.

    Args:
        req: The rejected request.
        data_bytes: The request body that was sent.
        x509_mode: ``True`` if the request used X.509 in place of a configured token.
        failure: Error string to return when the request cannot be rescued.
        secure: If ``True``, parse a successful response text into a dict where possible.

    Returns:
        The response of a successful X.509 retry, otherwise *failure*.
    """
    if x509_mode:
        logger.warning("the server rejected the X.509 authentication - will try the OIDC token again for the next request")
        pilot_cache.token_x509_mode = False
        pilot_cache.token_rejected = True
        return failure

    return _retry_with_x509(req, data_bytes, failure, secure)


def is_token_auth_failure(code: int, body: str) -> bool:
    """Return ``True`` if an HTTP error means that the server rejected the request's authentication.

    A 401 is always an authentication failure. A 403 is only treated as one when the response
    body refers to the token, e.g. ``ERROR : Token authentication failed. Invalid token.
    Signature has expired`` (PanDA ID 7367714395), so that a 403 for an unrelated reason does
    not trigger an authentication failover.

    Args:
        code: HTTP status code.
        body: Response body (may be empty).

    Returns:
        ``True`` for an authentication failure, ``False`` otherwise.
    """
    if code == 401:
        return True
    return code == 403 and "token" in (body or "").lower()


def is_token_rejection(res: Any) -> bool:
    """Return ``True`` if *res* is the error string request2() returns for a rejected authentication.

    Args:
        res: Return value from :func:`request2`.

    Returns:
        ``True`` if the server rejected the authentication, ``False`` otherwise.
    """
    return isinstance(res, str) and TOKEN_REJECTED in res


def note_tls_failure(exc: BaseException) -> None:
    """Remember that urllib's TLS does not work on this node if *exc* is a TLS handshake time-out.

    Seen at LRZ with a Python built against its own OpenSSL (PanDA ID 7454468472): every TLS
    handshake made by urllib timed out, while curl (system OpenSSL) reached the same servers in
    under a second. Once set, requests that have a curl fallback go straight to curl (see
    :func:`request2_with_curl_fallback`), instead of losing the full time-out on every request.
    Requests without a curl fallback still use urllib. Only a handshake time-out sets the flag.

    Args:
        exc: Exception raised by urllib.
    """
    if pilot_cache.urllib_tls_broken:
        return

    text = f"{getattr(exc, 'reason', '')} {exc}".lower()
    if TLS_HANDSHAKE_TIMEOUT in text:
        pilot_cache.urllib_tls_broken = True
        logger.warning(f"TLS handshake timed out in urllib (Python {platform.python_version()}, {ssl.OPENSSL_VERSION}) - "
                       "server requests that have a curl fallback will now use curl directly")


def urllib_tls_broken() -> bool:
    """Return ``True`` if a urllib TLS handshake has timed out earlier (see :func:`note_tls_failure`).

    Returns:
        ``True`` if requests with a curl fallback should go straight to curl.
    """
    return bool(pilot_cache.urllib_tls_broken)


def is_transport_failure(res: Any) -> bool:
    """Return ``True`` if *res* from :func:`request2` means the request did not get a usable response.

    An empty response or an error string (``"failed to send request: ..."``) is a failure that a
    curl retry may fix. A rejected authentication is not, since curl would resend the same token.

    Args:
        res: Return value from :func:`request2`.

    Returns:
        ``True`` if a curl fallback should be tried.
    """
    if is_token_rejection(res):
        return False
    if not res:
        return True

    return isinstance(res, str) and res.startswith("failed to send request")


def request2_with_curl_fallback(url: str, *, params: dict[str, Any] | None = None, json_body: dict[str, Any] | None = None,
                                method: str | None = None, panda: bool = True, ipv: str | None = None,
                                plain: bool = False) -> Any:
    """Send a request with :func:`request2` (urllib) and retry it with curl if it failed in transport.

    If urllib TLS is known to be broken on this node (:func:`urllib_tls_broken`), the request is
    sent with curl directly. A rejected authentication is returned as is (no curl retry).

    Args:
        url: Full URL.
        params: Query parameters (for GET requests).
        json_body: JSON body (implies POST unless *method* says otherwise).
        method: HTTP method; inferred from *json_body* when ``None``.
        panda: If ``True``, urllib uses OIDC token authentication when available. curl always
            uses the token when one is configured.
        ipv: IP version for curl; ``None`` means ``PILOT_IP_VERSION``.
        plain: If ``True``, a dict returned by curl is returned as a JSON string.

    Returns:
        The response from :func:`request2`, or from :func:`request` after a fallback.
    """
    if urllib_tls_broken():
        logger.info("urllib TLS does not work on this node - will send the request with curl")
    else:
        try:
            res = request2(url, params=params, json_body=json_body, method=method, panda=panda)
        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.warning(f"exception caught in request2(): {exc}")
            res = None

        if is_token_rejection(res):
            logger.warning(f"the server rejected the authentication (curl fallback skipped): {res}")
            return res
        if not is_transport_failure(res):
            return res
        logger.warning(f"request2() failed - will try curl: {res}")

    _method = (method or ("POST" if json_body is not None else "GET")).upper()
    data = params if _method == "GET" else json_body

    return request(url, data=data, plain=plain, ipv=ipv, method=_method)


def x509_failover_available(min_lifetime: int = 0) -> bool:
    """Return ``True`` if the pilot's X.509 proxy can be used instead of the OIDC token.

    The proxy is the one resolved at pilot startup (``_ctx.cacert``), which is the pilot's own
    proxy also when a payload proxy is used. Its lifetime is taken from the proxy verification
    cache when available; if the proxy has not been verified, an existing proxy file is assumed
    to be usable.

    Args:
        min_lifetime: Minimum remaining proxy lifetime in seconds.

    Returns:
        ``True`` if the proxy exists and (if known) outlasts *min_lifetime*, ``False`` otherwise.
    """
    proxy = getattr(_ctx, "cacert", None)
    if not proxy or not os.path.isfile(proxy):
        return False

    if pilot_cache.proxy_validity_end:
        return pilot_cache.proxy_validity_end - int(time()) >= min_lifetime

    return True


def send_x509_request(url: str, data_bytes: bytes | None = None, headers: dict[str, str] | None = None,
                      method: str = "GET", timeout: float | None = None) -> tuple[bool, str]:
    """Send a request authenticated with the pilot's X.509 proxy (mutual TLS) and no token.

    Any ``Authorization`` and ``Origin`` headers are removed, since the PanDA server
    authenticates with the token whenever an ``Authorization`` header is present.

    Args:
        url: Full URL, including query parameters.
        data_bytes: Request body (already encoded, possibly gzipped), or ``None``.
        headers: Request headers; ``Content-Encoding`` must match *data_bytes*.
        method: HTTP method.
        timeout: Socket time-out in seconds; ``None`` means ``[Pilot] http_maxtime``.

    Returns:
        A tuple ``(ok, text)`` where *text* is the response body when *ok* is ``True``,
        and an error description otherwise.
    """
    proxy = getattr(_ctx, "cacert", None)
    if not proxy or not os.path.isfile(proxy):
        return False, "no X.509 proxy available"

    # header names are compared case-insensitively since urllib normalises them (e.g. 'User-agent')
    _headers = {key: value for key, value in (headers or {}).items() if key.lower() not in {"authorization", "origin"}}
    if not any(key.lower() == "user-agent" for key in _headers):
        _headers["User-Agent"] = _ctx.user_agent

    ssl_context = _get_ssl_context(False)
    try:
        ssl_context.load_cert_chain(certfile=proxy, keyfile=proxy)
    except (ssl.SSLError, OSError) as exc:
        return False, f"failed to load X.509 proxy {proxy}: {exc}"

    req = urllib.request.Request(url, data=data_bytes, headers=_headers, method=method)
    try:
        with open_url(req, context=ssl_context, timeout=timeout or config.Pilot.http_maxtime) as response:
            text = response.read().decode("utf-8")
    except urllib.error.HTTPError as exc:
        try:
            body = exc.read().decode("utf-8", errors="replace")
        except Exception:  # pylint: disable=broad-exception-caught
            body = "<no body available>"
        return False, f"HTTP Error {exc.code}: {exc.reason}. Server response body: {body[:512]}"
    except OSError as exc:  # includes URLError, RemoteDisconnected, TimeoutError and SSLError
        note_tls_failure(exc)
        return False, f"{exc}"

    return True, text


def _retry_with_x509(req: urllib.request.Request, data_bytes: bytes | None, failure: str, secure: bool) -> str | dict[str, Any]:
    """Resend a PanDA server request with X.509 authentication after the server rejected the token.

    On success, X.509 is used directly for subsequent PanDA server requests until a newer token
    has been downloaded (see :mod:`pilot.util.tokenlifetime`).

    Args:
        req: The request that was rejected (URL, method and headers are reused).
        data_bytes: The request body that was sent.
        failure: Error string to return if the failover is not possible or fails.
        secure: If ``True``, parse the response text into a dict where possible.

    Returns:
        The parsed response on success, otherwise *failure*.
    """
    if not x509_failover_available():
        logger.warning("the server rejected the OIDC token and no X.509 proxy is available for a failover")
        pilot_cache.token_rejected = True
        return failure

    logger.warning("the server rejected the OIDC token - will retry the request with X.509 authentication")
    ok, text = send_x509_request(req.full_url, data_bytes, dict(req.header_items()), req.get_method())
    if not ok:
        logger.warning(f"X.509 failover failed: {text}")
        pilot_cache.token_rejected = True
        return failure

    logger.info("X.509 failover succeeded - will use X.509 for PanDA server requests until a newer token has been downloaded")
    pilot_cache.token_x509_mode = True
    pilot_cache.token_rejected = False

    return _parse_response_text(text) if secure else text


def install_ipv4_opener() -> None:
    """Install a urllib opener that forces all connections to use IPv4.

    Builds an opener with :class:`IPv4HTTPHandler` and :class:`IPv4HTTPSHandler`
    (and a proxy handler if ``http_proxy``/``all_proxy`` are set in the environment)
    and registers it as the global default opener via :func:`urllib.request.install_opener`.

    Note: the global opener only applies to ``urlopen()`` calls without an SSL
    context; requests with a context must use :func:`open_url`.
    """
    http_proxy = os.environ.get("http_proxy")
    all_proxy = os.environ.get("all_proxy")
    if http_proxy and all_proxy:
        logger.info(f"using http_proxy={http_proxy}, all_proxy={all_proxy}")
        proxy_handler = urllib.request.ProxyHandler({
            'http': http_proxy,
            'https': http_proxy,
            'all': all_proxy
        })
        opener = urllib.request.build_opener(proxy_handler, IPv4HTTPHandler(), IPv4HTTPSHandler())
    else:
        logger.info("no http_proxy found, will use IPv4 without proxy")
        opener = urllib.request.build_opener(IPv4HTTPHandler(), IPv4HTTPSHandler())
    urllib.request.install_opener(opener)


def hide_token(headers: dict) -> dict:
    """Replace the bearer token value in *headers* with a redaction placeholder.

    Modifies the dict in-place and also returns it so callers can use it
    inline (e.g. ``logger.info(f"headers={hide_token(headers.copy())}")``.
    Always pass a *copy* of the real headers to avoid permanently redacting
    the live dict.

    Args:
        headers: Copy of the request headers dict.

    Returns:
        The same dict with ``Authorization`` replaced by
        ``'Bearer ********'`` if present.
    """
    if 'Authorization' in headers:
        headers['Authorization'] = 'Bearer ********'

    return headers


def request3(url: str, data: dict = None) -> str:
    """Send an HTTPS POST request using the ``requests`` library.

    Requires both the ``requests`` and ``certifi`` optional packages; returns
    an empty string with a warning if either is unavailable.  Uses
    ``_ctx.cacert`` for the server certificate and ``certifi.where()`` for the
    client certificate.

    Args:
        url: Target URL.
        data: Payload dict to serialise as JSON.

    Returns:
        Response text on success, or an empty string on failure.
    """
    if data is None:
        data = {}
    if not requests:
        logger.warning('cannot use requests module (not available)')
        return ""
    if not certifi:
        logger.warning('cannot use certifi module (not available)')
        return ""

        # https might not have been set up if running in a [middleware] container
    if not _ctx.cacert:
        logger.debug('setting up unset https')
        https_setup(None, get_pilot_version())

    # define additional headers
    headers = {
        "Content-Type": "application/json",
        "User-Agent": _ctx.user_agent,
    }

    # Convert the dictionary to a JSON string
    data_json = json.dumps(data)

    # Use the requests module to make the HTTP request
    try:
        # certifi.where() = /cvmfs/atlas.cern.ch/repo/ATLASLocalRootBase/x86_64/python/3.11.7-x86_64-el9/
        #                    lib/python3.11/site-packages/certifi/cacert.pem
        # _ctx.cacert = /alrb/x509up_u25606_prod
        response = requests.post(url, data=data_json, headers=headers, verify=_ctx.cacert, cert=certifi.where(), timeout=120)
        response.raise_for_status()  # Raise an error for bad responses (4xx and 5xx)

        # Handle the response as needed
        ret = response.text
    except requests.exceptions.RequestException as exc:
        logger.warning(f'failed to send request: {exc}')
        ret = ""

    return ret


def upload_file(url: str, path: str, timeout: float = 20) -> bool:
    """Upload the contents of a local file to *url* via HTTP POST.

    Reads the file as raw bytes and sends it with ``Content-Type:
    application/json``.  Returns ``True`` only when the server responds with
    the literal string ``'ok'``.

    Args:
        url: Destination URL for the POST request.
        path: Local filesystem path of the file to upload.
        timeout: Socket timeout in seconds, applied to the connection and to
            each later send/receive on it (default 20).

    Returns:
        ``True`` if the server responded with ``'ok'``, ``False`` otherwise.
    """
    status = False
    # Define headers
    headers = {
        "Content-Type": "application/json"
    }

    # Read file contents
    with open(path, 'rb') as file:
        file_content = file.read()

    # Define request object
    req = urllib.request.Request(url, data=file_content, headers=headers, method='POST')

    # Perform the request
    # note: the timeout must be passed to urlopen() - attributes set on the Request object (e.g. req.timeout)
    # are ignored. OSError covers URLError (incl. HTTPError), ssl.SSLError, TimeoutError/socket.timeout and
    # connection resets, and HTTPException covers the http.client protocol errors (incl. RemoteDisconnected)
    ret = 'notok'
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            response_data = response.read()
            # Handle response
            ret = response_data.decode('utf-8', errors='replace')
    except (OSError, http_client.HTTPException) as e:
        # Handle URL errors
        logger.warning(f"exception caught in urlopen ({type(e).__name__}): {e}")
        ret = str(e)

    if ret == 'ok':
        status = True
    else:
        logger.warning(f'failed to send data to {url}: response={ret}')

    return status


def download_file(url: str, timeout: int = 20, headers: dict = None) -> str:
    """Download the content at *url* and return it as a string.

    Uses the ``ctx`` SSL context for server certificate verification.  Client
    certificate authentication is **not** applied: the ``ctx`` SSL context is
    intentionally built without ``load_cert_chain`` when the configured cacert
    is a GSI proxy, so anonymous TLS (server-auth only) is used.  This avoids
    TLS handshake failures on worker nodes whose unpatched OpenSSL rejects GSI
    proxy-certificate extensions.

    Args:
        url: URL to fetch.
        timeout: Socket timeout in seconds (default 20).
        headers: Optional HTTP headers dict; defaults to ``{'User-Agent': …}``
            when ``None``.

    Returns:
        Response body as a string, or an empty string on failure.
    """
    # define the request headers
    if headers is None:
        headers = {"User-Agent": _ctx.user_agent}
    logger.debug(f"headers = {hide_token(headers.copy())}")

    req = urllib.request.Request(url, headers=headers)

    # download the file
    # note: urlopen() wraps connection-phase failures in URLError, but failures while reading the
    # response body are raised unwrapped: a socket read time-out raises TimeoutError (socket.timeout
    # on Python < 3.10), a dropped connection raises ConnectionResetError, and a short body raises
    # http.client.IncompleteRead. OSError covers URLError, ssl.SSLError and all socket-level errors,
    # and HTTPException covers the http.client protocol errors (incl. RemoteDisconnected)
    try:
        with open_url(req, context=ctx.ssl_context, timeout=timeout) as response:
            content = response.read()
    except (OSError, http_client.HTTPException) as exc:
        logger.warning(f"error occurred with urlopen ({type(exc).__name__}): {getattr(exc, 'reason', exc)}")
        note_tls_failure(exc)
        # Handle the error, set content to None or handle as needed
        content = ""

    return content


def get_token_refresh_command(url: str, port: int) -> str:
    """Return the server command used to download a new OIDC token.

    The token key is read from the file named by the ``PANDA_AUTH_TOKEN_KEY`` environment
    variable and added to the URL together with the client name.

    Args:
        url: PanDA server base URL.
        port: PanDA server port.

    Returns:
        The full ``api/v1/creds/get_access_token`` URL, or an empty string if the token key is
        not available.
    """
    token_key = os.environ.get("PANDA_AUTH_TOKEN_KEY")
    if not token_key:
        logger.warning("PANDA_AUTH_TOKEN_KEY is not set - will not be able to download a new token")
        return ""

    panda_token_key = get_auth_token_content(token_key, key=True)
    if not panda_token_key:
        logger.warning("failed to get panda_token_key - will not be able to download a new token")
        return ""

    logger.info(f"read token key: {token_key}")
    server_command = get_server_command(url, port, cmd="api/v1/creds/get_access_token")

    # the client name and token key should be added to the URL as parameters
    return f"{server_command}?client_name=pilot_server&token_key={panda_token_key}"


def download_token_with_x509(server_command: str) -> str:
    """Download a new OIDC token authenticating with the pilot's X.509 proxy instead of the token.

    Used when the token itself can no longer authenticate the refresh request, e.g. once it has
    expired (the refresh request is otherwise rejected with 403, as for PanDA ID 7367714395).

    Args:
        server_command: Full ``get_access_token`` URL (see :func:`get_token_refresh_command`).

    Returns:
        The response text, or an empty string on failure.
    """
    if not x509_failover_available():
        logger.warning("no X.509 proxy available - cannot download a new token with X.509 authentication")
        return ""

    logger.info("will download a new token with X.509 authentication")
    ok, text = send_x509_request(server_command, headers=get_headers(False, content_type=None))
    if not ok:
        logger.warning(f"failed to download a new token with X.509 authentication: {text}")
        return ""

    return text


def refresh_oidc_token(auth_token: str, auth_origin: str, url: str, port: int) -> bool:
    """Refresh the OIDC access token by downloading a replacement from the PanDA server.

    The refresh request is authenticated with the current token. If that fails (e.g. because
    the token has expired, or the token cannot be read), the request is repeated with X.509
    authentication. The downloaded token overwrites the existing token file via
    :func:`handle_file_content`.

    Args:
        auth_token: Path or filename of the local token file to overwrite.
        auth_origin: Token origin string used in authentication headers.
        url: PanDA server base URL.
        port: PanDA server port.

    Returns:
        ``True`` if a new token was downloaded and stored successfully,
        ``False`` otherwise.
    """
    server_command = get_token_refresh_command(url, port)
    if not server_command:
        return False
    logger.info(f"server_command: {server_command}")

    # now get the actual token content (used to authenticate the refresh call)
    content = ""
    auth_token_content = get_auth_token_content(auth_token)
    if not auth_token_content:
        logger.warning(f"failed to get auth token content for {auth_token}")
    elif not urllib_tls_broken():
        headers = get_headers(True, auth_token_content, auth_origin, content_type=None)
        content = download_file(server_command, headers=headers)
        if not content:
            logger.warning(f'failed to download data from "{url}" resource')

    # the token could not authenticate the refresh (e.g. it has expired) - try X.509 instead
    # (download_file() above may have found that urllib TLS does not work - then use curl)
    if not content and not urllib_tls_broken():
        content = download_token_with_x509(server_command)
    if not content and urllib_tls_broken():
        content = download_token_with_curl(server_command, use_token=bool(auth_token_content))
    if not content:
        return False

    return handle_file_content(content, auth_token)


def download_token_with_curl(server_command: str, use_token: bool = True) -> str:
    """Download a new OIDC token with curl, used when urllib TLS does not work on this node.

    The request is authenticated with the current token first (if *use_token*), then with the
    pilot's X.509 proxy.

    Args:
        server_command: Full ``get_access_token`` URL (see :func:`get_token_refresh_command`).
        use_token: If ``True``, try token authentication before X.509.

    Returns:
        The response text, or an empty string on failure.
    """
    attempts = [False, True] if use_token else [True]
    for x509 in attempts:
        if x509 and not x509_failover_available():
            logger.warning("no X.509 proxy available - cannot download a new token with curl and X.509 authentication")
            break
        res = request(server_command, data={}, plain=True, method="GET", x509=x509)
        # only accept a response that holds a token, so that a rejected token is retried with X.509
        if isinstance(res, str) and not res.startswith("failed to send request") and _parse_token_response(res):
            return res
        logger.warning(f"failed to download a new token with curl ({'X.509' if x509 else 'token'} authentication): {res}")

    return ""


def _extract_token_from_refresh_response(payload: dict[str, Any]) -> str:
    """Extract the refreshed token string from a PanDA token-refresh response dict.

    Supports two response shapes:

    - **New-style**: ``{"success": true, "data": {"access_token": "<TOKEN>"}}``
    - **Old-style**: ``{"StatusCode": 0, "userProxy": "<TOKEN>"}``

    Args:
        payload: Parsed response dictionary from the PanDA server.

    Returns:
        The raw token string.

    Raises:
        ValueError: If the response indicates an error, uses an unrecognised
            format, or does not contain a token field.
    """
    # Old-style
    if "StatusCode" in payload:
        statuscode = payload.get("StatusCode", 0)
        diagnostics = payload.get("ErrorDialog", "")
        if statuscode != 0:
            raise ValueError(f"failed to get new token: StatusCode={statuscode}, ErrorDialog={diagnostics!r}")
        token = payload.get("userProxy") or payload.get("access_token") or payload.get("token")
        if not token:
            raise ValueError("old-style response missing token field (expected userProxy)")
        return str(token)

    # New-style
    if "success" in payload:
        if payload.get("success") is not True:
            msg = payload.get("message", "unknown error")
            raise ValueError(f"failed to get new token: success=False, message={msg!r}")

        data = payload.get("data") or {}
        if not isinstance(data, dict):
            raise ValueError(f"unexpected 'data' type in response: {type(data)}")

        token = data.get("access_token") or data.get("token") or data.get("user_proxy") or data.get("userProxy")
        if not token:
            raise ValueError("new-style response missing token field in data (expected access_token/token)")
        return str(token)

    raise ValueError("unrecognized token refresh response format")


def _resolve_token_path(auth_token: str) -> str:
    """Resolve a token name or path to an absolute filesystem path.

    Uses :func:`locate_token` so the same candidate-directory search used
    when *reading* a token is also used when *writing* one.  This prevents
    a bare filename (e.g. ``"panda_token"``) from being resolved relative to
    the pilot's CWD rather than the directory that actually holds the token.

    Args:
        auth_token: Token filename or path as supplied by the caller.

    Returns:
        Absolute path if found, otherwise the original value unchanged.
    """
    resolved = locate_token(auth_token)
    if resolved:
        if resolved != auth_token:
            logger.debug(f'resolved token path: {auth_token!r} -> {resolved!r}')
        return resolved
    # locate_token already logs a warning; fall back to the original value
    # (may still work if auth_token is already a valid absolute path)
    logger.warning(f'could not resolve token path for {auth_token!r} - will use as-is')
    return auth_token


def _parse_token_response(content: bytes | str) -> str | None:
    """Parse a PanDA token-refresh response and return the raw token string.

    Accepts both the new JSON API format and the legacy Python-dict-string
    format returned by very old endpoints.

    Args:
        content: Raw response bytes or text from the PanDA server.

    Returns:
        The token string on success, or ``None`` if parsing fails.
    """
    text = content.decode("utf-8", errors="replace") if isinstance(content, bytes) else content

    payload: dict[str, Any | None] = None
    try:
        payload = json.loads(text)
    except Exception:  # pylint: disable=broad-exception-caught
        try:
            maybe = ast.literal_eval(text)
            if isinstance(maybe, dict):
                payload = maybe
        except Exception:  # pylint: disable=broad-exception-caught
            pass

    if not isinstance(payload, dict):
        logger.warning(f"failed to parse token refresh response as dict; raw={text!r}")
        return None

    try:
        return _extract_token_from_refresh_response(payload)
    except ValueError as exc:
        logger.warning(str(exc))
        return None


def _atomic_write_token(token: str, auth_token: str) -> bool:
    """Write *token* to disk, atomically replacing *auth_token*.

    The token is written to a sibling temp file first and then renamed over
    the destination so readers never see a partial write.  The temp file is
    placed in the same directory as the destination to guarantee both are on
    the same filesystem (a requirement for ``os.rename`` atomicity).

    On success, sets ``OIDC_REFRESHED_AUTH_TOKEN`` to *auth_token* and logs
    the file size and modification time.

    Args:
        token: Token string to persist.
        auth_token: Absolute path of the token file to overwrite.

    Returns:
        ``True`` on success, ``False`` otherwise.
    """
    token_dir = os.path.dirname(auth_token) or os.environ.get("PILOT_HOME", "")
    tmp_path = os.path.join(token_dir, "tmp_refreshed_token")

    try:
        with open(tmp_path, "w", encoding="utf-8") as fh:
            fh.write(token)
    except IOError as exc:
        logger.warning(f"failed to write data to file {tmp_path}: {exc}")
        return False

    if not rename(tmp_path, auth_token):
        logger.warning(f"failed to rename {tmp_path} to {auth_token}")
        return False

    logger.info(f"saved token data in file {auth_token}, length={len(token) / 1024.0:.1f} kB")
    os.environ["OIDC_REFRESHED_AUTH_TOKEN"] = auth_token

    mtime = get_modification_time(auth_token)
    if mtime:
        logger.info(f"{os.path.basename(auth_token)} modification time: {ctime(mtime)}")
    else:
        logger.warning(f"failed to get modification time for {auth_token}")

    return True


def handle_file_content(content: bytes | str, auth_token: str) -> bool:
    """Handle the content of the downloaded token payload and overwrite the existing token.

    The refreshed token is written to a temporary file first and then renamed over
    the original `auth_token` (overwrite).

    Args:
        content: The raw response content (bytes or str) returned from the server.
        auth_token: Path/name of the token file to overwrite.

    Returns:
        True if the token was parsed and saved successfully, otherwise False.
    """
    auth_token = _resolve_token_path(auth_token)
    token = _parse_token_response(content)
    if token is None:
        return False
    return _atomic_write_token(token, auth_token)


def update_local_oidc_token_info(url: str, port: int) -> bool:
    """Refresh the local OIDC token if one is configured.

    Reads the current token info via :func:`get_local_oidc_token_info` and,
    when both token and origin are available, calls :func:`refresh_oidc_token`
    to download a fresh token from the PanDA server.  On success the new
    token's subject, claims and validity window are logged via
    :func:`decode_jwt_payload`.

    Note: the refresh schedule is handled by :func:`pilot.util.tokenlifetime.refresh_token`,
    which wraps this function.

    Args:
        url: PanDA server base URL.
        port: PanDA server port.

    Returns:
        ``True`` if the token was refreshed, ``False`` otherwise (including when no token is configured).
    """
    auth_token, auth_origin = get_local_oidc_token_info()
    if not (auth_token and auth_origin):
        logger.debug('no OIDC token info to update')
        return False

    logger.debug('updating OIDC token info')
    status = refresh_oidc_token(auth_token, auth_origin, url, port)
    if not status:
        logger.warning('failed to refresh OIDC token')
        return False

    logger.info('OIDC token has been refreshed')

    # print out the token expiry time and issue time
    path = locate_token(auth_token)
    try:
        _ = decode_jwt_payload(path, return_times=True)
    except ValueError as exc:
        logger.warning(f'failed to decode JWT payload: {exc}')

    return True


def get_token_expiry() -> int | None:
    """Return the expiry time of the local OIDC token, without logging its claims.

    Returns:
        The ``exp`` claim as epoch seconds, or ``None`` if no token is configured, the token
        cannot be found or decoded, or it carries no usable ``exp`` claim.
    """
    auth_token, _ = get_local_oidc_token_info()
    if not auth_token:
        return None

    path = locate_token(auth_token)
    if not path:
        return None

    try:
        payload = decode_jwt_payload(path, return_times=False)
        return int(float(payload["exp"]))
    except (ValueError, KeyError, TypeError, OSError) as exc:
        logger.debug(f'token expiry not available: {exc}')
        return None


# Claims inspected to establish the token's subject, in the order in which they are tried.
# The pilot's token is a client-credentials token: 'sub' and 'client_id' both carry the
# client UUID and there is no user identity claim at all, so 'sub' comes first. The
# remaining two are fallbacks for user tokens, which the pilot is not expected to see.
#
# Note that the subject is not the owner name that PanDA reports for a secrets lookup.
# The observed 'owner=Robot Pilot' appears nowhere in the token, so the server resolves
# that name from the subject on its own side; the pilot cannot derive it.
TOKEN_SUBJECT_CLAIMS = ("sub", "client_id", "preferred_username")

# Claims logged verbatim, in this order. Deliberately a fixed list rather than the whole
# payload: the pilot log is uploaded, so nothing is logged that has not been looked at.
# Absent claims are skipped, so this covers both client-credentials and user tokens.
# 'jti' is included because it is what server-side logs can be matched on.
TOKEN_LOGGED_CLAIMS = (
    "sub", "name", "preferred_username", "email", "client_id", "iss", "aud",
    "scope", "wlcg.groups", "groups", "jti",
)

# Maximum number of characters logged for a single claim value, since 'scope' can be long.
CLAIM_VALUE_LENGTH = 300


def _format_claim_value(value: Any) -> str:
    """Render a claim value as a single truncated log-safe line.

    Args:
        value: Claim value, which may be a scalar or a list (``aud`` and
            ``wlcg.groups`` are commonly lists).

    Returns:
        The value as a string, comma-joined if it is a list, truncated to
        :data:`CLAIM_VALUE_LENGTH` characters.
    """
    text = ", ".join(str(item) for item in value) if isinstance(value, (list, tuple)) else str(value)
    if len(text) > CLAIM_VALUE_LENGTH:
        text = f"{text[:CLAIM_VALUE_LENGTH]}... (truncated)"

    return text


def _format_epoch(value: Any) -> str:
    """Render a JWT epoch-seconds claim as a UTC timestamp.

    Args:
        value: Claim value, expected to be epoch seconds.

    Returns:
        The timestamp as ``YYYY-MM-DD HH:MM:SS UTC``, or a description of the
        raw value when it cannot be interpreted as a time.
    """
    try:
        stamp = datetime.datetime.fromtimestamp(float(value), datetime.timezone.utc)
    except (TypeError, ValueError, OSError, OverflowError):
        return f"{value} (not a valid timestamp)"

    return f"{stamp.strftime('%Y-%m-%d %H:%M:%S')} UTC"


def get_token_subject(payload: dict) -> tuple[str, str]:
    """Return the subject the token identifies its bearer by.

    This is the token's own notion of identity, not the owner name that PanDA reports for
    a user-secrets lookup. Those are different things: the pilot's token carries only a
    client UUID, while the server logs a human-readable owner that appears in no claim, so
    the server must be resolving that name from the subject on its own side. The subject
    is nevertheless the useful value to log, since it is what any server-side mapping is
    keyed on.

    Args:
        payload: Decoded JWT payload.

    Returns:
        A two-element tuple ``(subject, claim)`` naming the subject and the claim it was
        taken from, or ``('', '')`` when the payload carries none of the claims.
    """
    if not isinstance(payload, dict):
        return "", ""

    for claim in TOKEN_SUBJECT_CLAIMS:
        value = payload.get(claim)
        if value:
            return str(value), claim

    return "", ""


def _log_token_validity(payload: dict) -> None:
    """Log the validity window of a decoded token and its remaining lifetime.

    Args:
        payload: Decoded JWT payload.
    """
    for claim, description in (("iat", "issued at"), ("nbf", "not valid before"), ("exp", "expires at")):
        if claim in payload:
            logger.info(f"token {description} ({claim}): {_format_epoch(payload[claim])}")
        elif claim != "nbf":  # nbf is frequently absent and its absence is not notable
            logger.info(f"no '{claim}' field found in token")

    if "exp" not in payload:
        return

    try:
        remaining = int(float(payload["exp"]) - time())
    except (TypeError, ValueError):
        return

    if remaining > 0:
        logger.info(f"token remaining lifetime: {remaining} s ({remaining / 3600:.1f} h)")
    else:
        logger.warning(f"token expired {-remaining} s ago")


def log_token_info(payload: dict) -> None:
    """Log the identity and the validity window of a decoded OIDC token.

    Logs the subject first, since that is what any server-side identity mapping is keyed
    on, then the claims from :data:`TOKEN_LOGGED_CLAIMS` that are present, then the
    ``iat``/``nbf``/``exp`` times with the remaining lifetime. The token string itself is
    never logged.

    Args:
        payload: Decoded JWT payload.
    """
    subject, claim = get_token_subject(payload)
    if subject:
        logger.info(f"token subject: {subject} (from the '{claim}' claim)")
        logger.info("note: the PanDA owner name used for user-secrets lookups is not a token "
                    "claim - the server resolves it from the subject above, so a lookup that "
                    "returns nothing has to be matched on the subject rather than on a name")
    else:
        logger.info("token subject: unknown (no subject claim in token)")

    for claim in TOKEN_LOGGED_CLAIMS:
        if claim in payload:
            logger.info(f"token {claim}: {_format_claim_value(payload[claim])}")

    _log_token_validity(payload)


def get_local_token_subject() -> str:
    """Return the subject of the local OIDC token, if one can be read.

    Convenience wrapper for diagnostics: locates the local token, decodes it and returns
    its subject. Never raises and never logs the token; an unreadable or absent token
    simply yields an empty string.

    Returns:
        The token subject, or an empty string when no token could be read.
    """
    auth_token, _ = get_local_oidc_token_info()
    if not auth_token:
        return ""

    path = locate_token(auth_token)
    if not path:
        return ""

    try:
        payload = decode_jwt_payload(path, return_times=False)
    except ValueError as exc:
        logger.debug(f"could not decode local OIDC token: {exc}")
        return ""

    return get_token_subject(payload)[0]


def decode_jwt_payload(token_or_path: str, return_times: bool = True) -> dict:
    """Decode and return the payload section of a JWT (OIDC token).

    Accepts either a raw JWT string or a filesystem path to a file containing
    one.  Optionally logs the token's subject, claims and validity window via
    :func:`log_token_info`.

    Args:
        token_or_path: JWT string (``header.payload.signature``) or path to a
            file containing the token.
        return_times: If ``True``, log the token's subject, claims and
            ``iat``/``nbf``/``exp`` times.

    Returns:
        Decoded payload as a Python dict.

    Raises:
        ValueError: If the token does not have exactly three segments, or if
            base64 decoding or JSON parsing fails.
    """
    # Load token from file if needed
    if os.path.exists(token_or_path):
        with open(token_or_path, "r", encoding="utf-8") as f:
            token = f.read().strip()
    else:
        token = token_or_path.strip()

    # Split into header.payload.signature
    try:
        parts = token.split('.')
        if len(parts) != 3:
            raise ValueError("invalid JWT format (expecting 3 segments)")
        payload_b64url = parts[1]
    except Exception as e:
        raise ValueError(f"failed to split JWT token: {e}") from e

    # Convert base64url to base64
    payload_b64 = payload_b64url.replace('-', '+').replace('_', '/')
    padding = '=' * ((4 - len(payload_b64) % 4) % 4)
    payload_b64 += padding

    # Decode the payload
    try:
        decoded_bytes = base64.b64decode(payload_b64)
        decoded_str = decoded_bytes.decode('utf-8')
        payload = json.loads(decoded_str)
    except Exception as e:
        raise ValueError(f"failed to decode JWT payload: {e}") from e

    # Optionally log the identity and validity of the token
    if return_times:
        log_token_info(payload)

    return payload


def get_base_urls(args_base_urls: str) -> list:
    """Return a list of base URLs for transform download.

    Splits *args_base_urls* on commas if it is non-empty; otherwise falls back
    to the ``PANDA_BASE_URLS`` environment variable.

    Args:
        args_base_urls: Comma-separated URL string from command-line arguments,
            or an empty string to use the environment variable.

    Returns:
        List of URL strings, or an empty list if neither source is set.
    """
    base_urls = args_base_urls.split(",") if args_base_urls else []
    if not base_urls:
        # try to get the list from an environmental variable instead
        urls = os.getenv("PANDA_BASE_URLS", None)
        if urls:
            base_urls = urls.split(",") if urls else []

    return base_urls


def get_memory_limits(url: str, port: int) -> dict:
    """Fetch resource-type memory limits from the PanDA server.

    Queries the ``api/v1/metaconfig/get_resource_types`` endpoint and returns
    a dict keyed by resource name with core and RAM-per-core limit fields.

    Args:
        url: PanDA server base URL.
        port: PanDA server port.

    Returns:
        Dict mapping resource-type name to a sub-dict with keys
        ``mincore``, ``maxcore``, ``minrampercore``, and ``maxrampercore``.
        Returns an empty dict on any error.
    """
    cmd = get_server_command(url, port, cmd="api/v1/metaconfig/get_resource_types")

    try:
        response = request2_with_curl_fallback(cmd, method="GET", panda=True)
    except Exception as exc:  # pylint: disable=broad-exception-caught
        logger.warning(f'exception caught while getting resource types: {exc}')
        return {}

    logger.debug(f"response from {cmd} = {response}")

    # an empty response, an error string or a rejected token
    if is_transport_failure(response) or is_token_rejection(response):
        logger.warning(f'failed to get memory limits from {cmd}: {response}')
        return {}

    # Convert to dict if needed
    if isinstance(response, str):
        try:
            response = json.loads(response)
        except json.JSONDecodeError as exc:
            logger.warning(f'failed to parse response as JSON: {exc}')
            return {}

    if not isinstance(response, dict):
        logger.warning("unexpected response format (not a dict)")
        return {}

    # --- NEW SERVER FORMAT HANDLING ---
    success = response.get("success", False)
    if not success:
        message = response.get("message", "unknown error")
        logger.warning(f'PanDA server returned failure: {message}')
        return {}

    resource_types_list = response.get("data", [])
    if not isinstance(resource_types_list, list):
        logger.warning("unexpected data format in server response")
        return {}

    # Build final dictionary
    resource_types = {}

    try:
        for entry in resource_types_list:
            if not isinstance(entry, dict):
                continue

            resource_name = entry.get("resource_name")
            if not resource_name:
                continue

            resource_types[resource_name] = {
                "mincore": entry.get("mincore"),
                "maxcore": entry.get("maxcore"),
                "minrampercore": entry.get("minrampercore"),
                "maxrampercore": entry.get("maxrampercore"),
            }

    except Exception as exc:  # pylint: disable=broad-exception-caught
        logger.warning(f'failed to parse resource types: {exc}')
        return {}

    return resource_types


def extract_protocol(url: str) -> str | None:
    """Extract the protocol (scheme) from a URL.

    This function uses ``urllib.parse.urlparse`` to safely parse the URL
    and return its scheme component (e.g. ``http``, ``https``, ``root``).

    Args:
        url: The URL string to parse.

    Returns:
        The protocol (scheme) if present, otherwise ``None``.
    """
    parsed = urllib.parse.urlparse(url)
    return parsed.scheme or None


# --- helper: parse dispatcher response (module-level, small and simple) ---
def _parse_get_job_status_response(resp: Any, job_id: int) -> tuple[str, int, int]:
    """Parse the dispatcher ``get_job_status`` response into a normalised tuple.

    Looks for an exact ``job_id`` match in the ``data`` list; falls back to
    the first record if no exact match is found.

    Args:
        resp: Response value from :func:`request2`; must be a dict with
            ``success`` and ``data`` fields.
        job_id: PanDA job ID used to select the correct record from the
            ``data`` list.

    Returns:
        A three-element tuple ``(status, attempt_nr, status_code)`` where
        *status* is the job status string, *attempt_nr* is the attempt number
        (``-1`` on parse failure), and *status_code* is always ``0`` on
        success.

    Raises:
        ValueError: If the response is not a dict, ``success`` is ``False``,
            or the ``data`` list cannot be parsed.
    """
    if not isinstance(resp, dict):
        raise ValueError("response is not a dict")

    if resp.get("success") is not True:
        raise ValueError("dispatcher returned success=False")

    data = resp.get("data")
    if not isinstance(data, list) or len(data) == 0:
        # success True but no data -> notfound (not an error)
        return "notfound", 0, 0

    # look for exact match first
    for item in data:
        if isinstance(item, dict) and item.get("job_id") == job_id:
            record = item
            break
    else:
        # fallback to first dict-like record
        first = data[0]
        if not isinstance(first, dict):
            raise ValueError("data[0] is not a dict")
        record = first

    status = str(record.get("status", "unknown"))
    attempt_raw = record.get("attempt_number", 0)
    try:
        attempt_nr = int(attempt_raw)
    except (TypeError, ValueError):
        attempt_nr = -1

    return status, attempt_nr, 0


# --- main function (refactored to be low complexity) ---
def get_job_status_from_server(job_id: int, url: str, port: int) -> tuple[str, int, int]:
    """Fetch the current status of a PanDA job from the dispatcher.

    Queries ``GET /api/v1/pilot/get_job_status?job_ids=<job_id>``.  Retries
    once on transient network errors.

    Status codes returned in the third tuple element:

    - ``0``  — success (response parsed correctly)
    - ``10`` — transient error / timeout (may be retried by the caller)
    - ``20`` — response parsing error or server returned ``success=False``
    - ``-1`` — unexpected exception

    Args:
        job_id: PanDA job identifier.
        url: PanDA server base URL passed to :func:`get_panda_server`.
        port: PanDA server port.

    Returns:
        A three-element tuple ``(status, attempt_nr, status_code)`` where
        *status* is the job status string, *attempt_nr* is the attempt number
        (``-1`` on parse failure), and *status_code* indicates the outcome as
        described above.
    """
    # defaults
    status: str = "unknown"
    attempt_nr: int = 0
    status_code: int = 0

    if config.Pilot.pandajob == "fake":
        return status, attempt_nr, status_code

    pandaserver = get_panda_server(url, port)
    params = {"job_ids": str(job_id)}
    max_trials = 2

    for trial in range(1, max_trials + 1):
        ret: Any | None = None
        try:
            ret = request2(f"{pandaserver}/api/v1/pilot/get_job_status", params=params, method="GET")
            status, attempt_nr, status_code = _parse_get_job_status_response(ret, job_id)
            return status, attempt_nr, status_code

        except ValueError as parse_err:
            # Response shape or semantic error -> map to 20
            logger.warning(f"parse error getting job status (trial {trial}): {parse_err} ret={ret}")
            return "unknown", -1, 20

        except (TimeoutError, ssl.SSLError, http_client.RemoteDisconnected, urllib.error.URLError) as transient_exc:
            # Transient: map to 10 and retry if allowed
            logger.warning(f"transient error contacting dispatcher (trial {trial}/{max_trials}): {transient_exc}")
            if trial < max_trials:
                sleep(10)
                continue
            return "unknown", -1, 10

        except Exception as exc:  # pylint: disable=broad-exception-caught
            logger.warning(f"unexpected error interpreting job status: {exc} ret={ret}")
            return "unknown", -1, -1

    # fallback (shouldn't be reached, but safe default)
    return "unknown", -1, -1


def locate_token(auth_token: str, key: bool = False) -> str:
    """Find the filesystem path for an OIDC token file.

    Searches a prioritised list of candidate directories derived from
    ``OIDC_AUTH_DIR``, ``PANDA_AUTH_DIR``, ``X509_USER_PROXY``,
    ``PILOT_SOURCE_DIR``, ``PILOT_WORK_DIR``, and ``HOME``.  When *key* is
    ``False``, prepends ``OIDC_REFRESHED_AUTH_TOKEN`` (if set and the file
    exists) so the most recently refreshed token is always preferred.

    Args:
        auth_token: Token filename or path to locate.
        key: If ``True``, search for the token key file rather than the token
            itself (skips the refreshed-token prepend step).

    Returns:
        Absolute path to the first matching file, or an empty string if no
        candidate exists.
    """
    if not auth_token:
        logger.debug("locate_token(): no auth_token provided -> returning empty path")
        return ""

    primary_basedir = os.path.dirname(
        os.environ.get('OIDC_AUTH_DIR',
                       os.environ.get('PANDA_AUTH_DIR',
                                      os.environ.get('X509_USER_PROXY', '')))
    )
    paths = []
    if primary_basedir:
        paths.append(os.path.join(primary_basedir, auth_token))
    # common candidate locations
    for envvar in ('PILOT_SOURCE_DIR', 'PILOT_WORK_DIR', 'HOME'):
        base = os.environ.get(envvar, '')
        if base:
            paths.append(os.path.join(base, auth_token))

    # if the refreshed token exists, prepend it to the paths list and use it first (unless looking for key)
    if not key:
        _refreshed = os.environ.get('OIDC_REFRESHED_AUTH_TOKEN')  # full path to any refreshed token
        if _refreshed and os.path.exists(_refreshed):
            paths.insert(0, _refreshed)

    # remove duplicates while preserving order
    seen = set()
    uniq_paths = []
    for p in paths:
        if p and p not in seen:
            seen.add(p)
            uniq_paths.append(p)
    paths = uniq_paths

    path = ""
    for _path in paths:
        try:
            if _path and os.path.exists(_path):
                logger.debug(f'found {_path}')
                path = _path
                break
        except Exception:  # pylint: disable=broad-exception-caught
            logger.debug(f'failed to stat candidate path: {_path}', exc_info=True)
            continue

    if path == "":
        logger.info(f'did not find any local token file ({auth_token}) in paths={paths}')

    return path


def get_auth_token_content(auth_token: str, key: bool = False) -> str:
    """Read and return the content of an OIDC token file.

    Locates the token via :func:`locate_token` and reads its content.
    Returns an empty string and logs a warning if the token cannot be
    found or the file is empty.

    Args:
        auth_token: Token filename or path to locate and read.
        key: If ``True``, locate the token key file rather than the token
            itself.

    Returns:
        File content as a stripped string, or an empty string on failure.
    """
    if not auth_token:
        logger.debug("get_auth_token_content(): no auth_token provided -> returning empty content")
        return ""

    path = locate_token(auth_token, key=key)
    if not path:
        logger.warning('token could not be located (path is not set - make sure OIDC env vars are set)')
        return ""

    try:
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                auth_token_content = f.read().strip()
            if not auth_token_content:
                logger.warning(f'failed to read file {path} or file is empty')
                return ""
            logger.info(f'read contents from file {path} (length = {len(auth_token_content)})')
            return auth_token_content
        logger.warning(f'path does not exist: {path}')
        return ""
    except Exception as exc:  # pylint: disable=broad-exception-caught
        logger.warning(f'failed to read token file {path}: {exc}')
        return ""
