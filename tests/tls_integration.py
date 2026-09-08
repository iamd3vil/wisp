#!/usr/bin/env python3
"""TLS and mTLS regression tests. Requires openssl; certificates are temporary."""
import contextlib
import json
import os
import pathlib
import socket
import ssl
import subprocess
import tempfile
import unittest
from compatibility_integration import Peer
from security_integration import secured
from slow_consumer_integration import server


class TlsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.folder = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.folder.cleanup)
        cls.root = pathlib.Path(cls.folder.name)
        def run(*args):
            subprocess.run(['openssl', *args], cwd=cls.root, check=True, capture_output=True)
        run('req', '-x509', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes',
            '-keyout', 'ca.key', '-out', 'ca.pem', '-subj', '/CN=Wisp Test CA', '-days', '1')
        for name, usage in [('server','serverAuth'), ('client','clientAuth')]:
            run('req', '-new', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes',
                '-keyout', name+'.key', '-out', name+'.csr', '-subj', '/CN=localhost')
            (cls.root/(name+'.ext')).write_text(f'basicConstraints=CA:FALSE\nextendedKeyUsage={usage}\nsubjectAltName=DNS:localhost,IP:127.0.0.1\n')
            run('x509', '-req', '-in', name+'.csr', '-CA', 'ca.pem', '-CAkey', 'ca.key', '-CAcreateserial',
                '-out', name+'.pem', '-days', '1', '-extfile', name+'.ext')
        run('req', '-x509', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes',
            '-keyout', 'rogue.key', '-out', 'rogue.pem', '-subj', '/CN=rogue', '-days', '1')

    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.env = dict(WISP_TLS_CERT=self.root/'server.pem', WISP_TLS_KEY=self.root/'server.key', WISP_TLS_TIMEOUT_MS=200)

    def context(self, client=None):
        ctx = ssl.create_default_context(cafile=str(self.root/'ca.pem'))
        if client:
            ctx.load_cert_chain(self.root/(client+'.pem'), self.root/(client+'.key'))
        return ctx

    def peer(self, port, **options):
        p = Peer(port, **options)
        self.stack.callback(p.close)
        return p

    def test_tls_pubsub_and_headers_with_certificate_validation(self):
        port, _ = self.stack.enter_context(server(**self.env))
        for version in (ssl.TLSVersion.TLSv1_2, ssl.TLSVersion.TLSv1_3):
            ctx = self.context(); ctx.minimum_version = ctx.maximum_version = version
            p = self.peer(port, tls_context=ctx, headers=True, tls_required=True)
            self.assertTrue(p.info['tls_required']); self.assertFalse(p.info['tls_verify'])
            p.send(b'SUB a 1\r\n'); p.flush()
            p.send(b'HPUB a 12 13\r\nNATS/1.0\r\n\r\nx\r\n')
            self.assertEqual(p.flush()[0][1], b'NATS/1.0\r\n\r\nx')

    def test_mtls_requires_trusted_client_certificate_and_application_credentials(self):
        port, _ = self.stack.enter_context(secured({'token':'test-token'}, **self.env, WISP_TLS_CLIENT_CA=self.root/'ca.pem'))
        good = self.peer(port, tls_context=self.context('client'), auth_token='test-token')
        self.assertTrue(good.info['tls_verify']); self.assertEqual(good.flush(), [])
        wrong = self.peer(port, tls_context=self.context('client'), auth_token='wrong')
        self.assertIn(b'Authorization Violation', wrong.read())
        for client in (None, 'rogue'):
            with self.assertRaises((ssl.SSLError, OSError, AssertionError)):
                p = self.peer(port, tls_context=self.context(client), auth_token='test-token')
                p.flush()

    def test_server_certificate_and_hostname_are_verified(self):
        port, _ = self.stack.enter_context(server(**self.env))
        for ctx, hostname in [(ssl.create_default_context(), 'localhost'), (self.context(), 'wrong.example')]:
            with self.assertRaises(ssl.SSLCertVerificationError):
                self.peer(port, tls_context=ctx, server_hostname=hostname)

    def test_plaintext_and_incomplete_tls_handshakes_are_closed(self):
        port, _ = self.stack.enter_context(server(**self.env))
        for data in (b'CONNECT {}\r\nPING\r\n', b'\x16\x03'):
            s = socket.create_connection(('127.0.0.1', port), timeout=3); self.stack.callback(s.close)
            f = s.makefile('rb'); self.stack.callback(f.close)
            self.assertTrue(json.loads(f.readline()[5:])['tls_required'])
            s.sendall(data)
            try:
                remaining = f.read()
                self.assertNotIn(b'PONG', remaining)
            except ConnectionResetError:
                pass

    def test_tls_required_connect_is_rejected_on_plaintext_listener(self):
        port, _ = self.stack.enter_context(server())
        p = self.peer(port, tls_required=True)
        self.assertIn(b'TLS Required', p.read())
        self.assertEqual(p.read(), b'')

    def test_incomplete_tls_configuration_fails_startup(self):
        for env in [dict(WISP_TLS_CERT=self.root/'server.pem'),
                    dict(WISP_TLS_CLIENT_CA=self.root/'ca.pem'),
                    {**self.env, 'WISP_TLS_KEY': self.root/'client.key'}]:
            with self.assertRaises(RuntimeError):
                with server(**env):
                    self.fail('invalid TLS configuration started')

    def test_nats_go_client_tls_upgrade(self):
        binary = os.environ.get('BENCH_BIN', '/tmp/wisp-bench-tools/bench')
        if not pathlib.Path(binary).exists():
            self.skipTest('Build profiling/bench to enable the NATS Go interoperability check')
        port, _ = self.stack.enter_context(server(**self.env))
        result = subprocess.run([binary, '-url', f'tls://localhost:{port}', '-msgs', '1000', '-subs', '2'],
            env={**os.environ, 'SSL_CERT_FILE': str(self.root/'ca.pem')}, capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)['errors'], 0)


if __name__ == '__main__':
    unittest.main(verbosity=2)
