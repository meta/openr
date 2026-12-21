#!/usr/bin/env python3
# Copyright (c) Meta Platforms, Inc. and affiliates.
#
# This source code is licensed under the MIT license found in the
# LICENSE file in the root directory of this source tree.

import unittest
from unittest.mock import MagicMock, patch

import bunch
from openr.py.openr.clients.openr_client import (
    get_openr_ctrl_cpp_client,
    get_openr_ctrl_cpp_sync_client,
)
from thrift.python.exceptions import TransportError, TransportErrorType

MODULE = "openr.py.openr.clients.openr_client"
REMOTE_HOST = "rsw001.p001.f01.abc1"


class TlsOptionsRejected(Exception):
    pass


def make_options(ssl: bool) -> bunch.Bunch:
    return bunch.Bunch(
        ssl=ssl,
        cert_file="/nonexistent/client.pem",
        key_file="/nonexistent/client.pem",
        ca_file="/nonexistent/ca.pem",
        cert_reqs=0,
        openr_ctrl_port=2018,
        timeout=1000,
    )


class OpenrCtrlClientRemoteTest(unittest.TestCase):
    """
    Remote host with TLS options: the client uses the ssl context and does not
    retry in plaintext.
    """

    def setUp(self) -> None:
        self.ssl_context = MagicMock(name="ssl_context")
        ssl_context_patcher = patch(
            f"{MODULE}.get_ssl_context", return_value=self.ssl_context
        )
        ssl_context_patcher.start()
        self.addCleanup(ssl_context_patcher.stop)

        validate_patcher = patch(
            f"{MODULE}.validateOpenrCtrlTlsOptions", return_value=None
        )
        self.validateOpenrCtrlTlsOptions: MagicMock = validate_patcher.start()
        self.addCleanup(validate_patcher.stop)

    @patch(f"{MODULE}.get_sync_client")
    def test_sync_client_uses_tls(self, get_sync_client: MagicMock) -> None:
        client = get_openr_ctrl_cpp_sync_client(REMOTE_HOST, make_options(ssl=True))

        self.assertIs(get_sync_client.return_value, client)
        get_sync_client.assert_called_once()
        self.assertIs(self.ssl_context, get_sync_client.call_args.kwargs["ssl_context"])
        self.validateOpenrCtrlTlsOptions.assert_called_once()

    @patch(f"{MODULE}.get_sync_client")
    def test_sync_client_tls_error_has_no_plaintext_retry(
        self, get_sync_client: MagicMock
    ) -> None:
        error = TransportError(TransportErrorType.UNKNOWN, "TLS handshake failed", 0, 0)
        get_sync_client.side_effect = error

        with self.assertRaises(TransportError) as raised:
            get_openr_ctrl_cpp_sync_client(REMOTE_HOST, make_options(ssl=True))

        self.assertIs(error, raised.exception)
        get_sync_client.assert_called_once()
        self.assertIs(self.ssl_context, get_sync_client.call_args.kwargs["ssl_context"])

    @patch(f"{MODULE}.get_client")
    def test_async_client_uses_tls(self, get_client: MagicMock) -> None:
        client = get_openr_ctrl_cpp_client(REMOTE_HOST, make_options(ssl=True))

        self.assertIs(get_client.return_value, client)
        get_client.assert_called_once()
        self.assertIs(self.ssl_context, get_client.call_args.kwargs["ssl_context"])

    @patch(f"{MODULE}.get_client")
    @patch(f"{MODULE}.get_sync_client")
    def test_rejected_tls_options_create_no_client(
        self, get_sync_client: MagicMock, get_client: MagicMock
    ) -> None:
        self.validateOpenrCtrlTlsOptions.side_effect = TlsOptionsRejected()

        with self.assertRaises(TlsOptionsRejected):
            get_openr_ctrl_cpp_sync_client(REMOTE_HOST, make_options(ssl=True))
        with self.assertRaises(TlsOptionsRejected):
            get_openr_ctrl_cpp_client(REMOTE_HOST, make_options(ssl=True))

        get_sync_client.assert_not_called()
        get_client.assert_not_called()


class OpenrCtrlClientLoopbackTest(unittest.TestCase):
    """
    Loopback host with no TLS files and SSL off: the client connects in
    plaintext.
    """

    @patch(f"{MODULE}.get_client")
    @patch(f"{MODULE}.get_sync_client")
    def test_loopback_client_uses_plaintext(
        self, get_sync_client: MagicMock, get_client: MagicMock
    ) -> None:
        for host in ("::1", "127.0.0.1", "localhost"):
            with self.subTest(host=host):
                get_openr_ctrl_cpp_sync_client(host, make_options(ssl=False))
                get_openr_ctrl_cpp_client(host, make_options(ssl=False))

                self.assertIsNone(get_sync_client.call_args.kwargs["ssl_context"])
                self.assertIsNone(get_client.call_args.kwargs["ssl_context"])
