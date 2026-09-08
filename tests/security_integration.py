#!/usr/bin/env python3
import contextlib
import json
import pathlib
import socket
import tempfile
import unittest
from compatibility_integration import Peer
from slow_consumer_integration import server, logs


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


if __name__ == '__main__':
    unittest.main(verbosity=2)
