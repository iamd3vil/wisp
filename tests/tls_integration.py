#!/usr/bin/env python3
"""TLS and mTLS regression tests. Requires openssl; certificates are temporary."""
import contextlib
import json
import os
import pathlib
import shutil
import socket
import ssl
import subprocess
import tempfile
import unittest
from compatibility_integration import Peer
from protocol_integration import ROOT
from security_integration import secured
from slow_consumer_integration import server


def init_ca(root):
    """Create a temporary OpenSSL CA database capable of issuing certs and CRLs."""
    def run(*args):
        subprocess.run(['openssl', *args], cwd=root, check=True, capture_output=True)
    (root / 'ca-ext.cnf').write_text(
        '[req]\ndistinguished_name=dn\nx509_extensions=v3_ca\nprompt=no\n'
        '[dn]\nCN=Wisp Test CA\n'
        '[v3_ca]\nbasicConstraints=critical,CA:TRUE\n'
        'keyUsage=critical,keyCertSign,cRLSign\n'
        'subjectKeyIdentifier=hash\n'
    )
    run('req', '-x509', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes',
        '-keyout', 'ca.key', '-out', 'ca.pem', '-config', 'ca-ext.cnf', '-days', '2')
    (root / 'index.txt').write_text('')
    (root / 'serial').write_text('1000\n')
    (root / 'crlnumber').write_text('1000\n')
    (root / 'ca.cnf').write_text(
        '[ca]\ndefault_ca = test_ca\n[test_ca]\ndir = .\ndatabase = $dir/index.txt\n'
        'new_certs_dir = $dir\ncertificate = $dir/ca.pem\nprivate_key = $dir/ca.key\n'
        'serial = $dir/serial\ncrlnumber = $dir/crlnumber\ndefault_days = 2\n'
        'default_crl_days = 2\ndefault_md = sha256\npolicy = policy_anything\n'
        'unique_subject = no\ncopy_extensions = copy\n[policy_anything]\ncommonName = supplied\n'
    )
    return run


def issue_cert(root, run, name, usage, cn='localhost', san='DNS:localhost,IP:127.0.0.1'):
    run('req', '-new', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes',
        '-keyout', f'{name}.key', '-out', f'{name}.csr', '-subj', f'/CN={cn}')
    ext = f'basicConstraints=CA:FALSE\nextendedKeyUsage={usage}\n'
    if san:
        ext += f'subjectAltName={san}\n'
    (root / f'{name}.ext').write_text(ext)
    run('ca', '-batch', '-config', 'ca.cnf', '-in', f'{name}.csr',
        '-out', f'{name}.pem', '-extfile', f'{name}.ext')


class TlsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.folder = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.folder.cleanup)
        cls.root = pathlib.Path(cls.folder.name)
        run = init_ca(cls.root)
        issue_cert(cls.root, run, 'server', 'serverAuth')
        issue_cert(cls.root, run, 'client', 'clientAuth', cn='client-good')
        issue_cert(cls.root, run, 'revoked', 'clientAuth', cn='client-revoked')
        run('ca', '-batch', '-config', 'ca.cnf', '-gencrl', '-out', 'empty.crl')
        run('ca', '-batch', '-config', 'ca.cnf', '-revoke', 'revoked.pem')
        run('ca', '-batch', '-config', 'ca.cnf', '-gencrl', '-out', 'revoked.crl')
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
                    dict(WISP_TLS_HANDSHAKE_FIRST='true'),
                    {**self.env, 'WISP_TLS_CRL': self.root/'empty.crl'},
                    {**self.env, 'WISP_TLS_KEY': self.root/'client.key'}]:
            with self.assertRaises(RuntimeError):
                with server(**env):
                    self.fail('invalid TLS configuration started')

    def test_tls_handshake_first_and_mtls(self):
        port, _ = self.stack.enter_context(server(**self.env, WISP_TLS_HANDSHAKE_FIRST='true'))
        for version in (ssl.TLSVersion.TLSv1_2, ssl.TLSVersion.TLSv1_3):
            ctx = self.context(); ctx.minimum_version = ctx.maximum_version = version
            p = self.peer(port, tls_context=ctx, tls_first=True, headers=True, tls_required=True)
            self.assertTrue(p.info['tls_required']); self.assertFalse(p.info['tls_verify'])
            p.send(b'SUB a 1\r\n'); p.flush()
            p.send(b'HPUB a 12 13\r\nNATS/1.0\r\n\r\nx\r\n')
            self.assertEqual(p.flush()[0][1], b'NATS/1.0\r\n\r\nx')
        # Standard NATS clients waiting for plaintext INFO or sending plaintext fail.
        for payload in (None, b'CONNECT {}\r\nPING\r\n'):
            s = socket.create_connection(('127.0.0.1', port), timeout=3); self.stack.callback(s.close)
            s.settimeout(2)
            if payload:
                s.sendall(payload)
            try:
                data = s.recv(4096)
                self.assertFalse(data.startswith(b'INFO '))
                self.assertNotIn(b'PONG', data)
            except (ConnectionResetError, TimeoutError):
                pass
        # mTLS also works in handshake-first mode.
        mport, _ = self.stack.enter_context(server(
            **self.env, WISP_TLS_CLIENT_CA=self.root/'ca.pem', WISP_TLS_HANDSHAKE_FIRST='true'))
        good = self.peer(mport, tls_context=self.context('client'), tls_first=True)
        self.assertTrue(good.info['tls_verify']); self.assertEqual(good.flush(), [])
        with self.assertRaises((ssl.SSLError, OSError, AssertionError)):
            bad = self.peer(mport, tls_context=self.context(None), tls_first=True); bad.flush()

    @unittest.skipUnless(shutil.which('go'), 'requires Go')
    def test_nats_go_client_tls_handshake_first(self):
        port, _ = self.stack.enter_context(server(**self.env, WISP_TLS_HANDSHAKE_FIRST='true'))
        result = subprocess.run(
            ['go', 'test', '-run', 'TestWispClientTLSHandshakeFirst', '-count=1', '-v'],
            cwd=ROOT / 'profiling/bench', capture_output=True, text=True, timeout=120,
            env={**os.environ, 'WISP_TEST_TLS_URL': f'tls://localhost:{port}',
                 'WISP_TEST_CA': str(self.root/'ca.pem')})
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_client_crl_enforcement_and_sighup_reload(self):
        from operations_integration import configured, reload
        from monitoring_integration import wait_sample
        process, path, config, port, http = self.stack.enter_context(configured({
            'tls_cert': str(self.root/'server.pem'),
            'tls_key': str(self.root/'server.key'),
            'tls_client_ca': str(self.root/'ca.pem'),
            'tls_crl': [str(self.root/'empty.crl')],
            'tls_timeout_ms': 500,
        }))
        good = self.peer(port, tls_context=self.context('client'))
        soon_revoked = self.peer(port, tls_context=self.context('revoked'))
        self.assertEqual(good.flush(), [])
        self.assertEqual(soon_revoked.flush(), [])
        # Reloading a CRL that revokes `revoked.pem` disconnects existing sessions
        # and rejects the revoked certificate on reconnect.
        config['tls_crl'] = [str(self.root/'revoked.crl')]
        reload(process, path, config)
        wait_sample(http, 'wisp_reload_success_total', 1)
        self.assertEqual(good.read(), b'')
        self.assertEqual(soon_revoked.read(), b'')
        reconnected = self.peer(port, tls_context=self.context('client'))
        self.assertEqual(reconnected.flush(), [])
        with self.assertRaises((ssl.SSLError, OSError, AssertionError)):
            rejected = self.peer(port, tls_context=self.context('revoked'))
            rejected.flush()
        # A malformed or empty CRL fails reload atomically without affecting active policy.
        bad_crl = path.parent / 'bad.crl'
        bad_crl.write_text('not a crl\n')
        config['tls_crl'] = [str(bad_crl)]
        reload(process, path, config)
        wait_sample(http, 'wisp_reload_failure_total', 1)
        self.assertEqual(reconnected.flush(), [])
        with self.assertRaises((ssl.SSLError, OSError, AssertionError)):
            rejected = self.peer(port, tls_context=self.context('revoked'))
            rejected.flush()

    def test_certificate_reload_is_atomic_and_preserves_established_sessions(self):
        from operations_integration import configured, reload
        from monitoring_integration import wait_sample
        process, path, config, port, http = self.stack.enter_context(configured({
            'tls_cert': str(self.root/'server.pem'), 'tls_key': str(self.root/'server.key')}))
        old = self.peer(port, tls_context=self.context()); old.flush()
        original = old.socket.getpeercert(binary_form=True)
        # A newly issued certificate using the same trusted CA and private key.
        rotated = path.parent/'rotated.pem'
        subprocess.run(['openssl', 'x509', '-req', '-in', str(self.root/'server.csr'),
                        '-CA', str(self.root/'ca.pem'), '-CAkey', str(self.root/'ca.key'),
                        '-set_serial', '123456', '-days', '1', '-extfile', str(self.root/'server.ext'),
                        '-out', str(rotated)], check=True, capture_output=True)
        config['tls_cert'] = str(rotated); reload(process, path, config)
        wait_sample(http, 'wisp_reload_success_total', 1)
        new = self.peer(port, tls_context=self.context()); new.flush()
        self.assertNotEqual(new.socket.getpeercert(binary_form=True), original)
        self.assertEqual(old.flush(), [])
        config['tls_key'] = str(self.root/'client.key'); reload(process, path, config)
        wait_sample(http, 'wisp_reload_failure_total', 1)
        self.assertEqual(old.flush(), [])
        latest = self.peer(port, tls_context=self.context()); latest.flush()
        self.assertEqual(latest.socket.getpeercert(binary_form=True), new.socket.getpeercert(binary_form=True))

    def test_client_ca_reload_revokes_sessions_and_shutdown_bounds_tls_handshake(self):
        from operations_integration import configured, reload
        from monitoring_integration import wait_sample
        process, path, config, port, http = self.stack.enter_context(configured({
            'tls_cert': str(self.root/'server.pem'), 'tls_key': str(self.root/'server.key'),
            'tls_client_ca': str(self.root/'ca.pem'), 'tls_timeout_ms': 60000}))
        old = self.peer(port, tls_context=self.context('client')); old.flush()
        config['tls_client_ca'] = str(self.root/'rogue.pem'); reload(process, path, config)
        wait_sample(http, 'wisp_reload_success_total', 1)
        self.assertEqual(old.read(), b'')
        with self.assertRaises((ssl.SSLError, OSError, AssertionError)):
            rejected = self.peer(port, tls_context=self.context('client')); rejected.flush()
        with socket.create_connection(('127.0.0.1', port), timeout=2) as incomplete:
            self.assertTrue(incomplete.recv(4096).startswith(b'INFO '))
            process.terminate()
            self.assertEqual(process.wait(timeout=2), 0)

    def test_nats_go_client_tls_upgrade(self):
        binary = os.environ.get('BENCH_BIN', '/tmp/wisp-bench-tools/bench')
        if not pathlib.Path(binary).exists():
            self.skipTest('Build profiling/bench to enable the NATS Go interoperability check')
        port, _ = self.stack.enter_context(server(**self.env))
        result = subprocess.run([binary, '-url', f'tls://localhost:{port}', '-msgs', '1000', '-subs', '2'],
            env={**os.environ, 'SSL_CERT_FILE': str(self.root/'ca.pem')}, capture_output=True, text=True, timeout=10)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)['errors'], 0)

    def _issue_client_cert(self, name, subj, san=None):
        def run(*args):
            subprocess.run(['openssl', *args], cwd=self.root, check=True, capture_output=True)
        run('req', '-new', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes',
            '-keyout', f'{name}.key', '-out', f'{name}.csr', '-subj', subj)
        ext = 'basicConstraints=CA:FALSE\nextendedKeyUsage=clientAuth\n'
        if san:
            ext += f'subjectAltName={san}\n'
        (self.root / f'{name}.ext').write_text(ext)
        run('x509', '-req', '-in', f'{name}.csr', '-CA', 'ca.pem', '-CAkey', 'ca.key',
            '-CAcreateserial', '-out', f'{name}.pem', '-days', '1', '-extfile', f'{name}.ext')

    def test_tls_verify_and_map_email_dns_subject_dn_and_2fa(self):
        self._issue_client_cert('c_email', '/O=Acme/CN=alice', 'email:alice@example.com,DNS:worker.example.com')
        self._issue_client_cert('c_dns', '/O=Acme/CN=bob', 'DNS:worker.example.com')
        self._issue_client_cert('c_dn', '/C=US/O=Acme/OU=Ops/CN=db-reader')
        self._issue_client_cert('c_reordered', '/O=Beta/CN=reordered')
        self._issue_client_cert('c_twofa', '/CN=twofa', 'email:twofa@example.com')
        self._issue_client_cert('c_unmapped', '/CN=stranger', 'DNS:stranger.example.com')

        sec = {'users': [
            {'user': 'alice@example.com', 'account': 'email-acc',
             'publish': {'allow': ['email.>']}, 'subscribe': {'allow': ['email.>']}},
            {'user': 'worker.example.com', 'account': 'dns-acc'},
            {'user': 'CN=db-reader, OU=Ops, O=Acme, C=US', 'account': 'dn-acc',
             'publish': {'allow': []}, 'subscribe': {'allow': ['db.>']}},
            {'user': 'O=Beta, CN=reordered', 'account': 'dn-acc'},
            {'user': 'twofa@example.com', 'password': 'extra-password', 'account': 'twofa-acc'},
        ]}
        port, _ = self.stack.enter_context(secured(
            sec,
            **self.env,
            WISP_TLS_CLIENT_CA=self.root/'ca.pem',
            WISP_TLS_VERIFY_AND_MAP='true',
        ))

        # Email SAN wins over DNS SAN and assigns account + permissions without password.
        alice = self.peer(port, tls_context=self.context('c_email'))
        self.assertTrue(alice.info['tls_verify'])
        self.assertEqual(alice.flush(), [])
        alice.send(b'SUB email.ok 1\r\n'); self.assertEqual(alice.flush(), [])
        alice.send(b'SUB other 2\r\n'); self.assertIn(b'Permissions Violation', alice.flush()[0])

        # DNS SAN maps to dns-acc, isolated from email-acc.
        bob = self.peer(port, tls_context=self.context('c_dns'))
        self.assertEqual(bob.flush(), [])
        bob.send(b'SUB email.ok 1\r\n'); bob.flush()
        alice.send(b'PUB email.ok 2\r\nhi\r\n')
        self.assertEqual([f[1] for f in alice.flush()], [b'hi'])
        self.assertEqual(bob.flush(), [])

        # Subject DN (exact order + reordered RDNs) maps to dn-acc and shares traffic.
        reader = self.peer(port, tls_context=self.context('c_dn'))
        writer = self.peer(port, tls_context=self.context('c_reordered'))
        self.assertEqual(reader.flush(), [])
        self.assertEqual(writer.flush(), [])
        reader.send(b'SUB db.rows 1\r\n'); self.assertEqual(reader.flush(), [])
        reader.send(b'PUB db.rows 1\r\nx\r\n'); self.assertIn(b'Permissions Violation', reader.flush()[0])
        writer.send(b'PUB db.rows 3\r\nrow\r\n'); writer.flush()
        self.assertEqual([f[1] for f in reader.flush()], [b'row'])

        # Cert-mapped user with password requires both cert and matching password.
        no_pw = self.peer(port, tls_context=self.context('c_twofa'))
        self.assertIn(b'Authorization Violation', no_pw.read())
        self.assertEqual(no_pw.read(), b'')
        with_pw = self.peer(port, tls_context=self.context('c_twofa'), **{'pass': 'extra-password'})
        self.assertEqual(with_pw.flush(), [])

        # Trusted CA cert that matches no configured user is rejected even with valid CONNECT user/pass.
        unmapped = self.peer(port, tls_context=self.context('c_unmapped'),
                             user='twofa@example.com', **{'pass': 'extra-password'})
        self.assertIn(b'Authorization Violation', unmapped.read())
        self.assertEqual(unmapped.read(), b'')


if __name__ == '__main__':
    unittest.main(verbosity=2)
