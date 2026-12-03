#!/usr/bin/env python3
import base64
import contextlib
import json
import pathlib
import shutil
import socket
import struct
import subprocess
import tempfile
import time
import unittest
from compatibility_integration import Peer
from slow_consumer_integration import server, logs


def _crc16_xmodem(data: bytes) -> int:
    crc = 0
    for byte in data:
        crc ^= byte << 8
        for _ in range(8):
            crc = ((crc << 1) ^ 0x1021) & 0xFFFF if crc & 0x8000 else (crc << 1) & 0xFFFF
    return crc


def _generate_nkey_pair(folder: pathlib.Path, name: str):
    key_path = folder / f'{name}.pem'
    subprocess.run(['openssl', 'genpkey', '-algorithm', 'ED25519', '-out', str(key_path)],
                   check=True, capture_output=True)
    pub_der = subprocess.run(['openssl', 'pkey', '-in', str(key_path), '-pubout', '-outform', 'DER'],
                             check=True, capture_output=True).stdout
    raw_pub = pub_der[-32:]
    payload = bytes([20 << 3]) + raw_pub
    payload += struct.pack('<H', _crc16_xmodem(payload))
    pub_nkey = base64.b32encode(payload).decode('ascii').rstrip('=')

    def sign(nonce: str) -> str:
        msg_path = folder / f'{name}.nonce'
        msg_path.write_bytes(nonce.encode('ascii'))
        sig = subprocess.run(['openssl', 'pkeyutl', '-sign', '-inkey', str(key_path),
                              '-rawin', '-in', str(msg_path)],
                             check=True, capture_output=True).stdout
        return base64.urlsafe_b64encode(sig).decode('ascii').rstrip('=')

    return pub_nkey, sign


@contextlib.contextmanager
def secured(config, **env):
    with tempfile.TemporaryDirectory() as folder:
        path = pathlib.Path(folder) / 'security.json'
        path.write_text(json.dumps(config))
        path.chmod(0o600)
        with server(WISP_SECURITY_CONFIG=path, **env) as instance:
            yield instance


class SecurityTests(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)

    def peer(self, port, **options):
        p = Peer(port, **options)
        self.stack.callback(p.close)
        return p

    def test_token_authentication_and_rejection(self):
        port, log = self.stack.enter_context(secured({'token': 'test-only-token'}))
        good = self.peer(port, auth_token='test-only-token'); self.assertEqual(good.flush(), [])
        self.assertTrue(good.info['auth_required'])
        for token in ('wrong-test-only-token', ''):
            bad = self.peer(port, auth_token=token)
            self.assertIn(b'Authorization Violation', bad.read())
            self.assertEqual(bad.read(), b'')
        self.assertNotIn('test-only-token', logs(log))

    def test_preconnect_commands_and_partial_connect_timeout(self):
        port, _ = self.stack.enter_context(secured({'token': 'token'}, WISP_AUTH_TIMEOUT_MS=60))
        for data, reason in [(b'PUB a 1\r\nx\r\n', b'Authorization Violation'),
                             (b'CONNECT {"auth_token":', b'Authentication Timeout')]:
            s = socket.create_connection(('127.0.0.1', port), timeout=3); self.stack.callback(s.close)
            f = s.makefile('rb'); self.stack.callback(f.close); f.readline()
            s.sendall(data)
            self.assertIn(reason, f.readline())
            self.assertEqual(f.readline(), b'')

    def test_accounts_isolate_broadcast_queue_and_reply_subjects(self):
        config = {'users': [{'user': u, 'password': 'password', 'account': a} for u, a in [('a1','A'), ('a2','A'), ('b','B')]]}
        port, _ = self.stack.enter_context(secured(config))
        a1, a2, b = [self.peer(port, user=u, **{'pass':'password'}, headers=True, no_responders=True) for u in ['a1','a2','b']]
        for p in (a1, a2, b):
            p.flush(); p.send(b'SUB event 1\r\nSUB work workers 2\r\nSUB inbox 3\r\n'); p.flush()
        a1.send(b'PUB event 1\r\nx\r\nPUB work 1\r\ny\r\n'); a1.flush()
        self.assertGreaterEqual(len(a2.flush()), 1)
        self.assertEqual(b.flush(), [])
        b.send(b'SUB service 4\r\n'); b.flush()
        a1.send(b'PUB service inbox 0\r\n\r\n')
        self.assertIn(b'503', a1.flush()[0][1])
        self.assertEqual(b.flush(), [])
        # Reauthentication cannot move existing subscriptions to another account.
        a1.send(b'CONNECT {"user":"b","pass":"password"}\r\n')
        self.assertIn(b'Duplicate CONNECT', a1.read()); self.assertEqual(a1.read(), b'')

    def test_permissions_cover_wildcards_and_filter_denied_deliveries(self):
        config = {'users': [
            {'user':'restricted', 'password':'pw', 'publish':{'allow':['events.>'], 'deny':['events.secret']},
             'subscribe':{'allow':['events.>'], 'deny':['events.secret']}},
            {'user':'admin', 'password':'pw'}]}
        port, _ = self.stack.enter_context(secured(config))
        r = self.peer(port, user='restricted', **{'pass':'pw'}, headers=True); r.flush()
        admin = self.peer(port, user='admin', **{'pass':'pw'}); admin.flush()
        r.send(b'SUB > 1\r\n'); self.assertIn(b'Permissions Violation', r.flush()[0])
        r.send(b'SUB events.> 2\r\n'); self.assertEqual(r.flush(), [])
        admin.send(b'SUB events.> 1\r\n'); admin.flush()
        # Both publication forms must enforce permissions and consume the body.
        r.send(b'PUB events.secret 1\r\nx\r\nHPUB events.secret 12 13\r\nNATS/1.0\r\n\r\ny\r\nPUB events.public 1\r\nz\r\n')
        frames = r.flush()
        self.assertEqual(sum(isinstance(f, bytes) and b'Permissions Violation' in f for f in frames), 2)
        self.assertEqual([f[1] for f in admin.flush()], [b'z'])
        admin.send(b'PUB events.secret 1\r\ns\r\nPUB events.public 1\r\np\r\n'); admin.flush()
        self.assertEqual([f[1] for f in r.flush()], [b'p'])

    def test_wrong_password_and_malformed_credentials_do_not_leak(self):
        port, log = self.stack.enter_context(secured({'users':[{'user':'u', 'password':'actual-secret'}]}))
        bad = self.peer(port, user='u', **{'pass':'wrong-secret'})
        self.assertIn(b'Authorization Violation', bad.read()); self.assertEqual(bad.read(), b'')
        bad = self.peer(port, user='u', **{'pass':['malformed-secret']})
        self.assertIn(b'Invalid CONNECT options', bad.read()); self.assertEqual(bad.read(), b'')
        self.assertNotIn('secret', logs(log))

    @unittest.skipUnless(shutil.which('openssl'), 'requires openssl')
    def test_nkey_authentication_permissions_and_isolation(self):
        folder = pathlib.Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        pub_a, sign_a = _generate_nkey_pair(folder, 'a')
        pub_b, sign_b = _generate_nkey_pair(folder, 'b')
        config = {'users': [
            {'nkey': pub_a, 'account': 'A',
             'publish': {'allow': ['ops.>']}, 'subscribe': {'allow': ['ops.>']}},
            {'nkey': pub_b, 'account': 'B'},
            {'user': 'pwuser', 'password': 'pw', 'account': 'A'},
        ]}
        port, log = self.stack.enter_context(secured(config))

        a = self.peer(port, nkey=pub_a, sign_nonce=sign_a)
        self.assertTrue(a.info['auth_required'])
        self.assertIn('nonce', a.info)
        self.assertEqual(a.flush(), [])

        # Same account password user shares messages with NKey user; account B is isolated.
        pw = self.peer(port, user='pwuser', **{'pass': 'pw'})
        b = self.peer(port, nkey=pub_b, sign_nonce=sign_b)
        self.assertNotEqual(a.info['nonce'], b.info['nonce'])
        self.assertEqual(pw.flush(), [])
        self.assertEqual(b.flush(), [])

        a.send(b'SUB ops.ok 1\r\n'); self.assertEqual(a.flush(), [])
        a.send(b'SUB denied 2\r\n'); self.assertIn(b'Permissions Violation', a.flush()[0])
        b.send(b'SUB ops.ok 1\r\n'); self.assertEqual(b.flush(), [])
        pw.send(b'PUB ops.ok 2\r\nhi\r\n'); pw.flush()
        self.assertEqual([f[1] for f in a.flush()], [b'hi'])
        self.assertEqual(b.flush(), [])

        # Wrong key signature, missing signature, and unknown nkey are rejected.
        for bad_opts in [
            dict(nkey=pub_a, sign_nonce=sign_b),
            dict(nkey=pub_a),
            dict(nkey=pub_a, sig='not-valid-base64!!!'),
        ]:
            bad = self.peer(port, **bad_opts)
            self.assertIn(b'Authorization Violation', bad.read())
            self.assertEqual(bad.read(), b'')
        self.assertNotIn(a.info['nonce'], logs(log))

    def test_bcrypt_passwords_and_tokens(self):
        try:
            import bcrypt as pybcrypt
        except ImportError:
            self.skipTest('requires python bcrypt')
        h2a = pybcrypt.hashpw(b'alpha-pw', pybcrypt.gensalt(rounds=4, prefix=b'2a')).decode()
        h2b = pybcrypt.hashpw(b'beta-pw', pybcrypt.gensalt(rounds=4, prefix=b'2b')).decode()
        h2y = '$2y$' + h2b[4:]
        config = {'users': [
            {'user': 'a', 'password': h2a, 'account': 'A'},
            {'user': 'b', 'password': h2b, 'account': 'B'},
            {'user': 'c', 'password': h2y, 'account': 'C'},
            {'user': 'plain', 'password': 'plain-password', 'account': 'A'},
        ]}
        port, log = self.stack.enter_context(secured(config))
        for user, pw in [('a', 'alpha-pw'), ('b', 'beta-pw'), ('c', 'beta-pw'), ('plain', 'plain-password')]:
            ok = self.peer(port, user=user, **{'pass': pw})
            self.assertEqual(ok.flush(), [])
            bad = self.peer(port, user=user, **{'pass': 'wrong-pw'})
            self.assertIn(b'Authorization Violation', bad.read())
            self.assertEqual(bad.read(), b'')
        self.assertNotIn('alpha-pw', logs(log))
        self.assertNotIn(h2b, logs(log))

    def test_queue_group_permissions_and_delivery_filtering(self):
        config = {'users': [
            {'user': 'worker', 'password': 'pw',
             'subscribe': {
                 'allow': ['jobs.> workers.*', 'events.>'],
                 'deny': ['events.secret workers', 'jobs.blocked'],
             }},
            {'user': 'pub', 'password': 'pw'},
        ]}
        port, _ = self.stack.enter_context(secured(config))
        w = self.peer(port, user='worker', **{'pass': 'pw'}); w.flush()
        pub = self.peer(port, user='pub', **{'pass': 'pw'}); pub.flush()

        # Queue-qualified allow rejects plain sub and wrong queue, permits matching wildcard queue.
        w.send(b'SUB jobs.a 1\r\n'); self.assertIn(b'Permissions Violation', w.flush()[0])
        w.send(b'SUB jobs.a other 2\r\n'); self.assertIn(b'Permissions Violation', w.flush()[0])
        w.send(b'SUB jobs.a workers.eu 3\r\n'); self.assertEqual(w.flush(), [])
        w.send(b'SUB jobs.blocked workers.eu 4\r\n'); self.assertIn(b'Permissions Violation', w.flush()[0])

        # Queue-scoped deny filters concrete deliveries for that queue only.
        w.send(b'SUB events.> workers 5\r\nSUB events.> auditors 6\r\n'); self.assertEqual(w.flush(), [])
        pub.send(b'PUB events.secret 1\r\ns\r\nPUB events.ok 1\r\no\r\n'); pub.flush()
        frames = w.flush()
        delivered = [(f[0][1], f[0][2], f[1]) for f in frames]
        self.assertIn((b'events.secret', b'6', b's'), delivered)
        self.assertNotIn((b'events.secret', b'5', b's'), delivered)
        self.assertIn((b'events.ok', b'5', b'o'), delivered)
        self.assertIn((b'events.ok', b'6', b'o'), delivered)

    def test_allow_responses_enforces_max_and_expiry(self):
        config = {'users': [
            {'user': 'unary', 'password': 'pw',
             'subscribe': {'allow': ['svc.unary']}, 'allow_responses': True},
            {'user': 'multi', 'password': 'pw',
             'subscribe': {'allow': ['svc.multi']},
             'allow_responses': {'max': 2, 'expires': '10s'}},
            {'user': 'expiring', 'password': 'pw',
             'subscribe': {'allow': ['svc.exp']},
             'allow_responses': {'max': -1, 'expires': '80ms'}},
            {'user': 'client', 'password': 'pw'},
        ]}
        port, _ = self.stack.enter_context(secured(config))
        unary = self.peer(port, user='unary', **{'pass': 'pw'}); unary.flush()
        multi = self.peer(port, user='multi', **{'pass': 'pw'}); multi.flush()
        expiring = self.peer(port, user='expiring', **{'pass': 'pw'}); expiring.flush()
        client = self.peer(port, user='client', **{'pass': 'pw'}); client.flush()

        unary.send(b'SUB svc.unary 1\r\n'); unary.flush()
        multi.send(b'SUB svc.multi 1\r\n'); multi.flush()
        expiring.send(b'SUB svc.exp 1\r\n'); expiring.flush()
        client.send(b'SUB inbox.> 1\r\n'); client.flush()

        # Unsolicited publish is denied even though publish was omitted in config.
        unary.send(b'PUB inbox.unsolicited 1\r\nx\r\n')
        self.assertIn(b'Permissions Violation', unary.flush()[0])

        # Unary allows exactly 1 response.
        client.send(b'PUB svc.unary inbox.u 1\r\nq\r\n'); client.flush()
        self.assertEqual(len(unary.flush()), 1)
        unary.send(b'PUB inbox.u 2\r\nr1\r\nPUB inbox.u 2\r\nr2\r\n')
        frames = unary.flush()
        self.assertEqual(len(frames), 1)
        self.assertIn(b'Permissions Violation', frames[0])
        self.assertEqual([f[1] for f in client.flush()], [b'r1'])

        # max=2 allows 2 responses, rejects 3rd.
        client.send(b'PUB svc.multi inbox.m 1\r\nq\r\n'); client.flush()
        self.assertEqual(len(multi.flush()), 1)
        multi.send(b'PUB inbox.m 1\r\n1\r\nPUB inbox.m 1\r\n2\r\nPUB inbox.m 1\r\n3\r\n')
        frames = multi.flush()
        self.assertEqual(len(frames), 1)
        self.assertIn(b'Permissions Violation', frames[0])
        self.assertEqual([f[1] for f in client.flush()], [b'1', b'2'])

        # Expiry blocks late responses.
        client.send(b'PUB svc.exp inbox.e 1\r\nq\r\n'); client.flush()
        self.assertEqual(len(expiring.flush()), 1)
        expiring.send(b'PUB inbox.e 2\r\nok\r\n'); self.assertEqual(expiring.flush(), [])
        time.sleep(0.12)
        expiring.send(b'PUB inbox.e 4\r\nlate\r\n')
        self.assertIn(b'Permissions Violation', expiring.flush()[0])
        self.assertEqual([f[1] for f in client.flush()], [b'ok'])

    def test_no_auth_user_assigns_account_and_permissions(self):
        config = {
            'no_auth_user': 'guest',
            'users': [
                {'user': 'admin', 'password': 'pw', 'account': 'admin'},
                {'user': 'guest', 'account': 'public',
                 'publish': {'allow': ['public.>']}, 'subscribe': {'allow': ['public.>']}},
            ],
        }
        port, _ = self.stack.enter_context(secured(config))

        anon = self.peer(port)
        self.assertFalse(anon.info['auth_required'])
        self.assertEqual(anon.flush(), [])
        anon.send(b'SUB public.news 1\r\n'); self.assertEqual(anon.flush(), [])
        anon.send(b'SUB private.news 2\r\n'); self.assertIn(b'Permissions Violation', anon.flush()[0])
        anon.send(b'PUB private.news 1\r\nx\r\n'); self.assertIn(b'Permissions Violation', anon.flush()[0])

        admin = self.peer(port, user='admin', **{'pass': 'pw'})
        self.assertEqual(admin.flush(), [])
        admin.send(b'SUB public.news 1\r\n'); admin.flush()
        anon.send(b'PUB public.news 2\r\nhi\r\n')
        # Different accounts: admin does not see guest's public account traffic.
        self.assertEqual([f[1] for f in anon.flush()], [b'hi'])
        self.assertEqual(admin.flush(), [])

        # Invalid credentials do not fall back to no_auth_user.
        bad = self.peer(port, user='admin', **{'pass': 'wrong'})
        self.assertIn(b'Authorization Violation', bad.read())
        self.assertEqual(bad.read(), b'')


if __name__ == '__main__':
    unittest.main(verbosity=2)
