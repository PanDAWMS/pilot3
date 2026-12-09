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

"""Unit tests for the curl fallback when urllib TLS does not work, and for IP version handling.

Production incident: PanDA ID 7454468472 (ANALY_LRZ_VP, Python 3.11.15 from an LRZ spack
module built against OpenSSL 3.6.1). Every TLS handshake made by urllib timed out
(``_ssl.c:999: The handshake operation timed out``) while curl reached the same servers in
under a second. Requests with a curl fallback got through after a 120 s time-out each (about
ten minutes before acquire_jobs), and the payload proxy download, which had no working curl
fallback, failed the job. The PQ setting internet_protocol_version=IPv4 had no effect, since
IPv4 was never forced for HTTPS requests made by urllib.
"""

import http.server
import json
import os
import socket
import ssl
import threading
import unittest
import urllib.error
import urllib.request
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from pilot.common.pilotcache import get_pilot_cache
from pilot.control import job as job_module
from pilot.util import auxiliary, https, networking, proxy

HANDSHAKE_TIMEOUT = "failed to send request: <urlopen error _ssl.c:999: The handshake operation timed out>"
CURL_FAILURE = "failed to send request: curl exit 7: Failed to connect"
GOOD_PROXY = {"success": True, "message": "", "data": {"user_proxy": "-----BEGIN CERTIFICATE-----\nFAKE\n-----END CERTIFICATE-----\n"}}
PROXY_CERT = "-----BEGIN CERTIFICATE-----\nA\n-----END CERTIFICATE-----\n-----BEGIN CERTIFICATE-----\nB\n-----END CERTIFICATE-----\n"


def handshake_timeout_error() -> urllib.error.URLError:
    """Return the exception urllib raises when a TLS handshake times out (as at LRZ)."""
    return urllib.error.URLError(TimeoutError("_ssl.c:999: The handshake operation timed out"))


class _ResetCache(unittest.TestCase):
    """Reset the pilot cache flag and PILOT_IP_VERSION around each test."""

    def setUp(self):
        """Clear the urllib TLS flag and the IP version."""
        get_pilot_cache().urllib_tls_broken = False
        self._env = patch.dict(os.environ, {}, clear=False)
        self._env.start()
        os.environ.pop("PILOT_IP_VERSION", None)

    def tearDown(self):
        """Clear the urllib TLS flag and restore the environment."""
        get_pilot_cache().urllib_tls_broken = False
        self._env.stop()


class TestNoteTlsFailure(_ResetCache):
    """Only a TLS handshake time-out marks urllib TLS as broken."""

    def test_handshake_timeout_sets_flag(self):
        """The LRZ error sets the flag."""
        https.note_tls_failure(handshake_timeout_error())
        self.assertTrue(https.urllib_tls_broken())

    def test_unwrapped_timeout_sets_flag(self):
        """A handshake time-out raised while reading (not wrapped in URLError) also sets the flag."""
        https.note_tls_failure(TimeoutError("_ssl.c:999: The handshake operation timed out"))
        self.assertTrue(https.urllib_tls_broken())

    def test_other_errors_do_not_set_flag(self):
        """Connection refused, read time-outs, certificate and HTTP errors do not set the flag."""
        for exc in (urllib.error.URLError(ConnectionRefusedError(111, "Connection refused")),
                    TimeoutError("timed out"),
                    ssl.SSLError("certificate verify failed"),
                    urllib.error.HTTPError("https://x", 500, "Internal Server Error", {}, None)):
            https.note_tls_failure(exc)
            self.assertFalse(https.urllib_tls_broken(), f"flag set by {exc!r}")

    def test_flag_is_not_cleared(self):
        """Once set, a later unrelated error does not clear the flag."""
        https.note_tls_failure(handshake_timeout_error())
        https.note_tls_failure(TimeoutError("timed out"))
        self.assertTrue(https.urllib_tls_broken())

    def test_flag_logged_once(self):
        """The warning is only logged when the flag is first set."""
        with self.assertLogs("pilot.util.https", level="WARNING") as logs:
            https.note_tls_failure(handshake_timeout_error())
            https.note_tls_failure(handshake_timeout_error())
        self.assertEqual(len([line for line in logs.output if "TLS handshake timed out" in line]), 1)
        self.assertIn(ssl.OPENSSL_VERSION, logs.output[0])

    def test_request2_sets_flag(self):
        """request2() notes the handshake time-out of a failed urlopen."""
        with patch.object(https, "open_url", side_effect=handshake_timeout_error()), \
                patch.object(https._ctx, "cacert", None):
            res = https.request2("https://pandaserver.cern.ch:25443/api/v1/pilot/update_worker_node", json_body={"a": 1})
        self.assertTrue(res.startswith("failed to send request"))
        self.assertTrue(https.urllib_tls_broken())

    def test_download_file_sets_flag(self):
        """download_file() (token refresh, CRIC) notes the handshake time-out."""
        with patch.object(https, "open_url", side_effect=handshake_timeout_error()):
            self.assertEqual(https.download_file("https://atlas-cric.cern.ch/cache/ddmendpoints.json"), "")
        self.assertTrue(https.urllib_tls_broken())

    def test_send_x509_request_sets_flag(self):
        """send_x509_request() notes the handshake time-out."""
        with patch.object(https._ctx, "cacert", __file__), \
                patch.object(https, "_get_ssl_context", return_value=MagicMock()), \
                patch.object(https, "open_url", side_effect=handshake_timeout_error()):
            ok, _ = https.send_x509_request("https://pandaserver.cern.ch:25443/x")
        self.assertFalse(ok)
        self.assertTrue(https.urllib_tls_broken())


class TestIsTransportFailure(unittest.TestCase):
    """Classification of request2() return values."""

    def test_values(self):
        """Empty and error-string responses are transport failures; responses and rejections are not."""
        rejected = f"failed to send request: HTTP Error 403: Forbidden ({https.TOKEN_REJECTED})"
        cases = [(None, True), ("", True), ({}, True), (HANDSHAKE_TIMEOUT, True),
                 ({"success": False}, False), ({"success": True}, False), ("some raw text", False), (rejected, False)]
        for res, expected in cases:
            self.assertEqual(https.is_transport_failure(res), expected, res)


class TestRequest2WithCurlFallback(_ResetCache):
    """request2_with_curl_fallback() retries transport failures with curl."""

    def test_success_no_curl(self):
        """A urllib response is returned without calling curl."""
        with patch.object(https, "request2", return_value={"success": True}) as r2, \
                patch.object(https, "request") as curl:
            self.assertEqual(https.request2_with_curl_fallback("https://x/api", method="GET"), {"success": True})
        r2.assert_called_once()
        curl.assert_not_called()

    def test_transport_failure_get_uses_curl_with_params(self):
        """A GET that fails in urllib is resent with curl, with the parameters as query."""
        with patch.object(https, "request2", return_value=HANDSHAKE_TIMEOUT), \
                patch.object(https, "request", return_value={"success": True}) as curl:
            res = https.request2_with_curl_fallback("https://x/api", params={"a": 1}, method="GET", ipv="IPv4")
        self.assertEqual(res, {"success": True})
        curl.assert_called_once_with("https://x/api", data={"a": 1}, plain=False, ipv="IPv4", method="GET")

    def test_transport_failure_post_uses_curl_with_body(self):
        """A POST (inferred from the JSON body) is resent with curl as POST with the body."""
        with patch.object(https, "request2", return_value=None), \
                patch.object(https, "request", return_value={"ok": 1}) as curl:
            https.request2_with_curl_fallback("https://x/api", json_body={"b": 2})
        curl.assert_called_once_with("https://x/api", data={"b": 2}, plain=False, ipv=None, method="POST")

    def test_exception_uses_curl(self):
        """An exception in request2() is treated as a transport failure."""
        with patch.object(https, "request2", side_effect=RuntimeError("boom")), \
                patch.object(https, "request", return_value={"ok": 1}) as curl:
            self.assertEqual(https.request2_with_curl_fallback("https://x/api", method="GET"), {"ok": 1})
        curl.assert_called_once()

    def test_token_rejection_no_curl(self):
        """A rejected authentication is returned without a curl retry."""
        rejected = f"failed to send request: HTTP Error 401: Unauthorized ({https.TOKEN_REJECTED})"
        with patch.object(https, "request2", return_value=rejected), \
                patch.object(https, "request") as curl:
            self.assertEqual(https.request2_with_curl_fallback("https://x/api", method="GET"), rejected)
        curl.assert_not_called()

    def test_flag_skips_urllib(self):
        """Once urllib TLS is known to be broken, curl is used directly."""
        get_pilot_cache().urllib_tls_broken = True
        with patch.object(https, "request2") as r2, \
                patch.object(https, "request", return_value={"ok": 1}) as curl:
            self.assertEqual(https.request2_with_curl_fallback("https://x/api", method="GET", plain=True), {"ok": 1})
        r2.assert_not_called()
        curl.assert_called_once_with("https://x/api", data=None, plain=True, ipv=None, method="GET")


class TestCurlHelper(unittest.TestCase):
    """send_request_with_token_via_curl_config(): GET support and proxy certificates."""

    def _run(self, **kwargs):
        """Run the curl helper with subprocess.run mocked; return (command, env, config text)."""
        captured = {}

        def fake_run(cmd, **run_kwargs):
            config_path = cmd[cmd.index("--config") + 1]
            with open(config_path, encoding="utf-8") as fh:
                captured["config"] = fh.read()
            captured["cmd"] = cmd
            captured["env"] = run_kwargs.get("env")
            return SimpleNamespace(stdout='{"success": true}', stderr="", returncode=0)

        with patch.object(https.subprocess, "run", side_effect=fake_run):
            res = https.send_request_with_token_via_curl_config(**kwargs)
        self.assertEqual(res, {"success": True})
        return captured["cmd"], captured["env"], captured["config"]

    def test_get_sends_query_and_no_body(self):
        """GET puts the payload in the URL (None values dropped) and sends no body or Content-Type."""
        _, _, config = self._run(url="https://x:25443/api/v1/creds/get_proxy", payload={"role": "atlas", "dn": "atlpilo2", "skip": None},
                                 method="GET", token="TOKEN")
        self.assertIn('url = "https://x:25443/api/v1/creds/get_proxy?role=atlas&dn=atlpilo2"', config)
        self.assertIn("request = GET", config)
        self.assertNotIn("data = @", config)
        self.assertNotIn("Content-Type", config)
        self.assertIn("Authorization: Bearer TOKEN", config)

    def test_get_appends_to_existing_query(self):
        """GET parameters are appended to a URL that already has a query string."""
        _, _, config = self._run(url="https://x/a?client_name=pilot_server", payload={"b": 1}, method="GET")
        self.assertIn('url = "https://x/a?client_name=pilot_server&b=1"', config)

    def test_get_without_payload_keeps_url(self):
        """GET with an empty payload leaves the URL as is."""
        _, _, config = self._run(url="https://x/a?k=v", payload={}, method="GET")
        self.assertIn('url = "https://x/a?k=v"', config)

    def test_post_unchanged(self):
        """POST (default) still sends the JSON body."""
        _, env, config = self._run(url="https://x/api", payload={"a": 1})
        self.assertIn("request = POST", config)
        self.assertIn("data = @", config)
        self.assertIn("Content-Type: application/json", config)
        self.assertIsNone(env)

    def test_proxy_suppressed_by_default(self):
        """A GSI proxy is not passed to curl unless allowed."""
        with patch.object(https, "is_proxy_certificate", return_value=True):
            cmd, env, _ = self._run(url="https://x/api", payload={}, certfile="/tmp/proxy", keyfile="/tmp/proxy")
        self.assertNotIn("--cert", cmd)
        self.assertIsNone(env)

    def test_proxy_allowed(self):
        """With allow_proxy_cert, the proxy is passed and OpenSSL is told to accept proxy certificates."""
        with patch.object(https, "is_proxy_certificate", return_value=True):
            cmd, env, _ = self._run(url="https://x/api", payload={}, certfile="/tmp/proxy", keyfile="/tmp/proxy", allow_proxy_cert=True)
        self.assertEqual(cmd[cmd.index("--cert") + 1], "/tmp/proxy")
        self.assertEqual(cmd[cmd.index("--key") + 1], "/tmp/proxy")
        self.assertEqual(env["OPENSSL_ALLOW_PROXY_CERTS"], "1")

    def test_token_only_no_cert(self):
        """In token-only mode no certificate is passed, even when proxies are allowed."""
        with patch.object(https, "is_proxy_certificate", return_value=False):
            cmd, env, _ = self._run(url="https://x/api", payload={}, certfile="/tmp/cert", keyfile="/tmp/cert",
                                    use_token_only=True, allow_proxy_cert=True)
        self.assertNotIn("--cert", cmd)
        self.assertNotIn("--key", cmd)
        self.assertIsNone(env)

    def test_end_entity_cert_no_env(self):
        """An ordinary certificate is passed without changing the environment."""
        with patch.object(https, "is_proxy_certificate", return_value=False):
            cmd, env, _ = self._run(url="https://x/api", payload={}, certfile="/tmp/cert", keyfile="/tmp/cert", allow_proxy_cert=True)
        self.assertIn("--cert", cmd)
        self.assertIsNone(env)

    def test_force_ipv4(self):
        """force_ipv4 passes -4 to curl."""
        cmd, _, _ = self._run(url="https://x/api", payload={}, force_ipv4=True)
        self.assertEqual(cmd[1], "-4")


class TestRequestCurl(_ResetCache):
    """request(): IP version from PILOT_IP_VERSION, GET and X.509 mode."""

    def _request(self, **kwargs):
        """Call request() with the curl helper mocked; return the helper's keyword arguments."""
        with patch.object(https, "send_request_with_token_via_curl_config", return_value={"ok": 1}) as helper, \
                patch.object(https, "get_local_oidc_token_info", return_value=("panda_token", "atlas.pilot")), \
                patch.object(https, "get_auth_token_content", return_value="TOKEN"), \
                patch.object(https, "is_proxy_certificate", return_value=True), \
                patch.object(https._ctx, "cacert", "/tmp/x509up"):
            https.request("https://x/api", data={"a": 1}, **kwargs)
        return helper.call_args.kwargs

    def test_ipv_from_environment(self):
        """Without an explicit ipv, PILOT_IP_VERSION=IPv4 forces IPv4 in curl."""
        os.environ["PILOT_IP_VERSION"] = "IPv4"
        self.assertTrue(self._request()["force_ipv4"])

    def test_ipv_default(self):
        """Without PILOT_IP_VERSION, IPv4 is not forced."""
        self.assertFalse(self._request()["force_ipv4"])

    def test_explicit_ipv_wins(self):
        """An explicit ipv overrides the environment."""
        os.environ["PILOT_IP_VERSION"] = "IPv4"
        self.assertFalse(self._request(ipv="IPv6")["force_ipv4"])

    def test_token_mode(self):
        """Default: token authentication, proxy suppressed, GET passed through."""
        kwargs = self._request(method="GET")
        self.assertEqual(kwargs["token"], "TOKEN")
        self.assertTrue(kwargs["use_token_only"])
        self.assertIsNone(kwargs["certfile"])
        self.assertEqual(kwargs["method"], "GET")
        self.assertFalse(kwargs["allow_proxy_cert"])
        self.assertEqual(kwargs["extra_headers"], {"Origin": "atlas.pilot"})

    def test_x509_mode(self):
        """x509=True: no token or Origin, the proxy is passed to curl."""
        kwargs = self._request(method="GET", x509=True)
        self.assertIsNone(kwargs["token"])
        self.assertIsNone(kwargs["extra_headers"])
        self.assertFalse(kwargs["use_token_only"])
        self.assertEqual(kwargs["certfile"], "/tmp/x509up")
        self.assertEqual(kwargs["keyfile"], "/tmp/x509up")
        self.assertTrue(kwargs["allow_proxy_cert"])


class TestGetProxyLRZ(_ResetCache):
    """Payload proxy download for PanDA ID 7454468472: urllib handshake time-out, curl fallback."""

    def _request_proxy(self, request2_return, curl_returns, token=("panda_token", "atlas.pilot")):
        """Run proxy._request_proxy() with mocked transports; return (result, request2 mock, curl mock)."""
        with patch.object(proxy.https, "request2", return_value=request2_return) as r2, \
                patch.object(proxy.https, "request", side_effect=curl_returns) as curl, \
                patch.object(proxy.https, "get_local_oidc_token_info", return_value=token):
            res = proxy._request_proxy("https://pandaserver.cern.ch:25443", {"role": "atlas", "dn": "atlpilo2"}, "atlas")
        return res, r2, curl

    def test_handshake_timeout_curl_token(self):
        """The LRZ case: urllib times out, curl with the token returns the proxy."""
        res, r2, curl = self._request_proxy(HANDSHAKE_TIMEOUT, [GOOD_PROXY])
        self.assertEqual(res, GOOD_PROXY)
        r2.assert_called_once_with("https://pandaserver.cern.ch:25443/api/v1/creds/get_proxy", params={"role": "atlas", "dn": "atlpilo2"})
        curl.assert_called_once_with("https://pandaserver.cern.ch:25443/api/v1/creds/get_proxy",
                                     data={"role": "atlas", "dn": "atlpilo2"}, method="GET")

    def test_token_rejected_then_x509(self):
        """If the token response holds no proxy, curl retries with X.509 authentication."""
        denied = {"success": False, "message": "permission denied"}
        res, _, curl = self._request_proxy(HANDSHAKE_TIMEOUT, [denied, GOOD_PROXY])
        self.assertEqual(res, GOOD_PROXY)
        self.assertEqual(curl.call_count, 2)
        self.assertTrue(curl.call_args_list[1].kwargs["x509"])
        self.assertNotIn("x509", curl.call_args_list[0].kwargs)

    def test_no_token_goes_to_x509(self):
        """Without an OIDC token, curl uses X.509 directly."""
        res, _, curl = self._request_proxy(None, [GOOD_PROXY], token=(None, None))
        self.assertEqual(res, GOOD_PROXY)
        curl.assert_called_once()
        self.assertTrue(curl.call_args.kwargs["x509"])

    def test_both_curl_fail(self):
        """If both curl requests fail, the last error string is returned (transient for get_proxy())."""
        res, _, curl = self._request_proxy(HANDSHAKE_TIMEOUT, [CURL_FAILURE, CURL_FAILURE])
        self.assertEqual(res, CURL_FAILURE)
        self.assertEqual(curl.call_count, 2)

    def test_server_failure_no_curl(self):
        """A server-side failure from urllib is definitive: no curl."""
        denied = {"success": False, "message": "no proxy"}
        res, _, curl = self._request_proxy(denied, [])
        self.assertEqual(res, denied)
        curl.assert_not_called()

    def test_urllib_success_no_curl(self):
        """A good urllib response is returned without curl."""
        res, _, curl = self._request_proxy(GOOD_PROXY, [])
        self.assertEqual(res, GOOD_PROXY)
        curl.assert_not_called()

    def test_flag_skips_urllib(self):
        """Once urllib TLS is known to be broken, the proxy is downloaded with curl directly."""
        get_pilot_cache().urllib_tls_broken = True
        res, r2, _ = self._request_proxy(None, [GOOD_PROXY])
        self.assertEqual(res, GOOD_PROXY)
        r2.assert_not_called()

    def test_has_proxy(self):
        """_has_proxy() accepts only responses that hold a proxy."""
        self.assertTrue(proxy._has_proxy(GOOD_PROXY, "atlas"))
        self.assertTrue(proxy._has_proxy({"StatusCode": 0, "userProxy": "P"}, "atlas"))
        for res in (None, CURL_FAILURE, {"success": False}, {"success": True, "data": {}}, ["x"]):
            self.assertFalse(proxy._has_proxy(res, "atlas"), res)


class TestTokenRefreshCurl(_ResetCache):
    """OIDC token refresh falls back to curl when urllib TLS does not work."""

    url = "https://pandaserver.cern.ch:25443/api/v1/creds/get_access_token?client_name=pilot_server&token_key=K"
    token_response = json.dumps({"success": True, "data": {"access_token": "NEWTOKEN"}})

    def _refresh(self, download_side_effect, curl_side_effect=None):
        """Run refresh_oidc_token() with mocked transports; return (result, x509 mock, curl mock)."""
        with patch.object(https, "get_token_refresh_command", return_value=self.url), \
                patch.object(https, "get_auth_token_content", return_value="TOKEN"), \
                patch.object(https, "get_headers", return_value={}), \
                patch.object(https, "download_file", side_effect=download_side_effect if callable(download_side_effect) else None,
                             return_value=download_side_effect), \
                patch.object(https, "download_token_with_x509", return_value="") as x509, \
                patch.object(https, "request", side_effect=curl_side_effect) as curl, \
                patch.object(https, "x509_failover_available", return_value=True), \
                patch.object(https, "handle_file_content", return_value=True) as handle:
            ok = https.refresh_oidc_token("panda_token", "atlas.pilot", "https://pandaserver.cern.ch", 25443)
        return ok, x509, curl, handle

    def test_handshake_timeout_uses_curl(self):
        """download_file() times out in the handshake: the urllib X.509 retry is skipped, curl gets the token."""
        def timed_out(*_args, **_kwargs):
            https.note_tls_failure(handshake_timeout_error())
            return ""

        ok, x509, curl, handle = self._refresh(timed_out, [self.token_response])
        self.assertTrue(ok)
        x509.assert_not_called()
        curl.assert_called_once_with(self.url, data={}, plain=True, method="GET", x509=False)
        handle.assert_called_once_with(self.token_response, "panda_token")

    def test_curl_token_rejected_then_x509(self):
        """curl with the token returns no token: curl retries with X.509."""
        get_pilot_cache().urllib_tls_broken = True
        rejected = json.dumps({"success": False, "message": "expired"})
        ok, _, curl, _ = self._refresh("", [rejected, self.token_response])
        self.assertTrue(ok)
        self.assertEqual([c.kwargs["x509"] for c in curl.call_args_list], [False, True])

    def test_flag_skips_urllib(self):
        """With the flag set, neither urllib download is attempted."""
        get_pilot_cache().urllib_tls_broken = True

        def must_not_download(*_args, **_kwargs):
            raise AssertionError("download_file() must not be called")

        ok, x509, _, _ = self._refresh(must_not_download, [self.token_response])
        self.assertTrue(ok)
        x509.assert_not_called()

    def test_healthy_node_no_curl(self):
        """Without a handshake time-out, a failed refresh does not use curl (unchanged behaviour)."""
        ok, x509, curl, _ = self._refresh("", [])
        self.assertFalse(ok)
        x509.assert_called_once()
        curl.assert_not_called()

    def test_download_token_with_curl_failures(self):
        """download_token_with_curl() returns '' when no response holds a token."""
        with patch.object(https, "request", side_effect=[CURL_FAILURE, CURL_FAILURE]), \
                patch.object(https, "x509_failover_available", return_value=True):
            self.assertEqual(https.download_token_with_curl(self.url), "")
        with patch.object(https, "request") as curl, \
                patch.object(https, "x509_failover_available", return_value=False):
            self.assertEqual(https.download_token_with_curl(self.url, use_token=False), "")
        curl.assert_not_called()


class TestMemoryLimitsCurl(_ResetCache):
    """get_memory_limits() falls back to curl."""

    def test_curl_response_used(self):
        """A curl response after a urllib handshake time-out is parsed."""
        data = {"success": True, "data": [{"resource_name": "SCORE", "mincore": 1, "maxcore": 1,
                                           "minrampercore": 0, "maxrampercore": 2000}]}
        with patch.object(https, "request2", return_value=HANDSHAKE_TIMEOUT), \
                patch.object(https, "request", return_value=data) as curl:
            res = https.get_memory_limits("https://pandaserver.cern.ch", 25443)
        self.assertEqual(res["SCORE"]["maxrampercore"], 2000)
        self.assertEqual(curl.call_args.kwargs["method"], "GET")

    def test_both_fail(self):
        """If curl also fails, an empty dict is returned."""
        with patch.object(https, "request2", return_value=HANDSHAKE_TIMEOUT), \
                patch.object(https, "request", return_value=CURL_FAILURE):
            self.assertEqual(https.get_memory_limits("https://pandaserver.cern.ch", 25443), {})


class TestSendRequestFlag(_ResetCache):
    """send_request() (server updates) goes straight to curl once the flag is set."""

    def test_flag_skips_urllib(self):
        """No request2() call when urllib TLS is known to be broken."""
        get_pilot_cache().urllib_tls_broken = True
        with patch.object(https, "_send_request2") as r2, \
                patch.object(https, "request", return_value={"success": True}) as curl:
            res = https.send_request("https://pandaserver.cern.ch:25443", "api/v1/pilot/update_worker_node", {"a": 1}, None, "IPv4")
        self.assertEqual(res, {"success": True})
        r2.assert_not_called()
        self.assertEqual(curl.call_args.kwargs["ipv"], "IPv4")


class TestAcquireJobsCurl(_ResetCache):
    """acquire_jobs uses curl directly when urllib TLS is broken, and passes the IP version."""

    def _get_job(self, request2_return=None):
        """Call get_job_definition_from_server() with mocked transports; return (request2 mock, curl mock)."""
        args = SimpleNamespace(url="https://pandaserver.cern.ch", port=25443, internet_protocol_version="IPv4")
        with patch.object(job_module, "get_dispatcher_dictionary", return_value={}), \
                patch.object(job_module.infosys, "queuedata", SimpleNamespace(catchall="")), \
                patch.object(job_module.https, "request2", return_value=request2_return) as r2, \
                patch.object(job_module.https, "request", return_value={"jobs": []}) as curl:
            job_module.get_job_definition_from_server(args)
        return r2, curl

    def test_flag_skips_urllib(self):
        """With the flag set, acquire_jobs is sent with curl directly."""
        get_pilot_cache().urllib_tls_broken = True
        r2, curl = self._get_job()
        r2.assert_not_called()
        self.assertEqual(curl.call_args.kwargs["ipv"], "IPv4")

    def test_fallback_passes_ipv(self):
        """The curl fallback after a urllib failure uses the PQ IP version."""
        r2, curl = self._get_job(HANDSHAKE_TIMEOUT)
        r2.assert_called_once()
        self.assertEqual(curl.call_args.kwargs["ipv"], "IPv4")


class _QuietHandler(http.server.SimpleHTTPRequestHandler):
    """HTTP handler that does not log."""

    def log_message(self, format, *args):  # noqa: A002
        """Do not log requests."""


class TestIPv4Forcing(_ResetCache):
    """IPv4 is actually forced for urllib requests when PILOT_IP_VERSION=IPv4."""

    def test_ipv4_http_handler_opens_url(self):
        """Regression: the old IPv4HTTPHandler could not open any URL ('host:port' used as host name)."""
        server = http.server.HTTPServer(("127.0.0.1", 0), _QuietHandler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            opener = urllib.request.build_opener(https.IPv4HTTPHandler())
            with opener.open(f"http://127.0.0.1:{server.server_port}/", timeout=10) as response:
                self.assertEqual(response.status, 200)
        finally:
            server.shutdown()
            server.server_close()

    def test_open_url_ipv4_uses_ipv4_handlers(self):
        """With PILOT_IP_VERSION=IPv4, open_url() uses the IPv4 handlers with the given SSL context."""
        os.environ["PILOT_IP_VERSION"] = "IPv4"
        context = ssl.create_default_context()
        with patch.object(https.urllib.request, "build_opener") as build, \
                patch.object(https.urllib.request, "urlopen") as urlopen:
            https.open_url("https://x/", context=context, timeout=5)
        urlopen.assert_not_called()
        handlers = build.call_args.args
        self.assertIsInstance(handlers[0], https.IPv4HTTPSHandler)
        self.assertIs(handlers[0]._context, context)
        self.assertIsInstance(handlers[1], https.IPv4HTTPHandler)
        build.return_value.open.assert_called_once_with("https://x/", timeout=5)

    def test_open_url_default_uses_urlopen(self):
        """Without IPv4 forcing, open_url() is urlopen() (address family chosen by the system)."""
        os.environ["PILOT_IP_VERSION"] = "IPv6"
        with patch.object(https.urllib.request, "urlopen") as urlopen:
            https.open_url("https://x/", context=None, timeout=5)
        urlopen.assert_called_once_with("https://x/", context=None, timeout=5)

    def test_https_handler_uses_ipv4_connection(self):
        """IPv4HTTPSHandler opens HTTPS connections with the IPv4 connection class and its SSL context."""
        context = ssl.create_default_context()
        handler = https.IPv4HTTPSHandler(context=context)
        with patch.object(handler, "do_open") as do_open:
            handler.https_open("REQ")
        do_open.assert_called_once_with(https._IPv4HTTPSConnection, "REQ", context=context)

    def test_https_connection_connects_over_ipv4(self):
        """The IPv4 HTTPS connection resolves the host for AF_INET only."""
        conn = https._IPv4HTTPSConnection("pandaserver.cern.ch", 25443, context=ssl.create_default_context())
        self.assertIs(conn._create_connection, https.create_ipv4_connection)
        conn = https._IPv4HTTPConnection("pandaserver.cern.ch", 25085)
        self.assertIs(conn._create_connection, https.create_ipv4_connection)

    def test_create_ipv4_connection(self):
        """create_ipv4_connection() asks getaddrinfo for AF_INET and tries each address in turn."""
        good = MagicMock()
        bad = MagicMock()
        bad.connect.side_effect = OSError("unreachable")
        addresses = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.0.2.1", 443)),
                     (socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.0.2.2", 443))]
        with patch.object(https.socket, "getaddrinfo", return_value=addresses) as gai, \
                patch.object(https.socket, "socket", side_effect=[bad, good]):
            sock = https.create_ipv4_connection(("host", 443), timeout=7)
        gai.assert_called_once_with("host", 443, socket.AF_INET, socket.SOCK_STREAM)
        self.assertIs(sock, good)
        bad.close.assert_called_once()
        good.settimeout.assert_called_once_with(7)
        good.connect.assert_called_once_with(("192.0.2.2", 443))

    def test_create_ipv4_connection_all_fail(self):
        """The last error is raised if no address can be reached."""
        bad = MagicMock()
        bad.connect.side_effect = OSError("unreachable")
        addresses = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("192.0.2.1", 443))]
        with patch.object(https.socket, "getaddrinfo", return_value=addresses), \
                patch.object(https.socket, "socket", return_value=bad):
            with self.assertRaises(OSError):
                https.create_ipv4_connection(("host", 443))
        bad.settimeout.assert_not_called()

    def test_create_ipv4_connection_no_address(self):
        """An empty address list raises OSError."""
        with patch.object(https.socket, "getaddrinfo", return_value=[]):
            with self.assertRaises(OSError):
                https.create_ipv4_connection(("host", 443))

    def test_install_ipv4_opener_includes_https(self):
        """The global IPv4 opener also forces IPv4 for HTTPS."""
        os.environ.pop("http_proxy", None)
        with patch.object(https.urllib.request, "install_opener") as install:
            https.install_ipv4_opener()
        handler_types = [type(h) for h in install.call_args.args[0].handlers]
        self.assertIn(https.IPv4HTTPSHandler, handler_types)
        self.assertIn(https.IPv4HTTPHandler, handler_types)

    def test_log_message(self):
        """Without IPv4, the log no longer claims that IPv6 is used."""
        with patch.object(https, "open_url", side_effect=handshake_timeout_error()), \
                patch.object(https._ctx, "cacert", None), \
                self.assertLogs("pilot.util.https", level="INFO") as logs:
            https.request2("https://x/api", json_body={"a": 1})
        text = "\n".join(logs.output)
        self.assertIn("system default IP version", text)
        self.assertNotIn("will use IPv6", text)


class TestStartupDiagnostics(unittest.TestCase):
    """OpenSSL versions and IPv6 connectivity in the pilot log."""

    def test_tls_info_with_curl(self):
        """Python's OpenSSL and the first line of curl --version are logged."""
        with patch.object(auxiliary.shutil, "which", return_value="/usr/bin/curl"), \
                patch.object(auxiliary, "execute", return_value=(0, "curl 8.0 (x86_64) libcurl/8.0 OpenSSL/3.0.8\nRelease-Date: x\n", "")), \
                self.assertLogs("pilot.util.auxiliary", level="INFO") as logs:
            auxiliary.display_tls_info()
        text = "\n".join(logs.output)
        self.assertIn(ssl.OPENSSL_VERSION, text)
        self.assertIn("curl version: curl 8.0 (x86_64) libcurl/8.0 OpenSSL/3.0.8", text)
        self.assertNotIn("Release-Date", text)

    def test_tls_info_without_curl(self):
        """A missing curl is reported."""
        with patch.object(auxiliary.shutil, "which", return_value=None), \
                patch.object(auxiliary, "execute") as execute, \
                self.assertLogs("pilot.util.auxiliary", level="WARNING") as logs:
            auxiliary.display_tls_info()
        execute.assert_not_called()
        self.assertIn("curl is not available", "\n".join(logs.output))

    def test_tls_info_curl_fails(self):
        """A failing curl --version is reported."""
        with patch.object(auxiliary.shutil, "which", return_value="/usr/bin/curl"), \
                patch.object(auxiliary, "execute", return_value=(1, "", "boom")), \
                self.assertLogs("pilot.util.auxiliary", level="WARNING") as logs:
            auxiliary.display_tls_info()
        self.assertIn("failed to get the curl version: boom", "\n".join(logs.output))

    def test_has_global_ipv6(self):
        """Link-local addresses (the LRZ worker nodes) are not global IPv6 connectivity."""
        self.assertFalse(networking.has_global_ipv6(["fe80::8e3b:4aff:fe37:be89", "fe80::5aa2:e103:b7:7f0c%eth0"]))
        self.assertFalse(networking.has_global_ipv6(["::1", "not-an-address"]))
        self.assertFalse(networking.has_global_ipv6([]))
        self.assertTrue(networking.has_global_ipv6(["fe80::1", "2001:1458:d00:3a::100:1d9/64"]))


if __name__ == "__main__":
    unittest.main()
