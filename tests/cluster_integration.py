#!/usr/bin/env python3
"""Full-mesh routing between real Wisp processes over the NATS route protocol."""
import contextlib
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import ssl
import subprocess
import tempfile
import threading
import time
import unittest
from compatibility_integration import Peer
from monitoring_integration import free_port, get, samples, wait_sample
from operations_integration import replace
from protocol_integration import ROOT
from tls_integration import init_ca, issue_cert

BIN = os.environ.get('WISP_BIN', str(ROOT / 'target/release/wisp'))
NATS_SERVER = os.environ.get('NATS_SERVER') or shutil.which('nats-server') or (
    '/tmp/wisp-bench-tools/nats-server' if os.path.exists('/tmp/wisp-bench-tools/nats-server') else None)


class Node:
    def __init__(self, folder, name, seeds=(), **cluster):
        self.name = name
        self.port, self.http, self.route_port = free_port(), free_port(), free_port()
        self.path = Path(folder) / f'{name}.json'
        self.settings = dict(host='127.0.0.1', port=self.port, monitor_addr=f'127.0.0.1:{self.http}',
                             shutdown_grace_ms=300,
                             cluster=dict(name='test', host='127.0.0.1', port=self.route_port,
                                          routes=[f'nats-route://127.0.0.1:{p}' for p in seeds], **cluster))
        self.path.write_text(json.dumps(self.settings))
        self.log = tempfile.TemporaryFile()
        self.process = None

    def start(self):
        env = {k: v for k, v in os.environ.items() if not k.startswith('WISP_')}
        env['WISP_CONFIG'] = str(self.path)
        self.process = subprocess.Popen([BIN], env=env, stdout=self.log, stderr=subprocess.STDOUT)
        for _ in range(300):
            if self.process.poll() is not None:
                raise RuntimeError(self.logs())
            try:
                if get(self.http, '/readyz')[0] == 200:
                    return self
            except OSError:
                pass
            time.sleep(.01)
        raise RuntimeError('server did not become ready')

    def logs(self):
        return os.pread(self.log.fileno(), 1 << 20, 0).decode(errors='replace')

    def stop(self):
        if self.process and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill(); self.process.wait()

    def close(self):
        self.stop(); self.log.close()

    def routes(self):
        return samples(self.http)['wisp_routes']

    def wait_routes(self, count, timeout=8):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.routes() == count:
                return
            time.sleep(.02)
        raise AssertionError(f'{self.name}: routes={self.routes()} expected {count}\n{self.logs()}')


class NatsNode(Node):
    """A real nats-server in the same cluster, for interoperability checks."""
    def __init__(self, folder, name, seeds=(), tls=None):
        self.name = name
        self.port, self.http, self.route_port = free_port(), free_port(), free_port()
        self.path = Path(folder) / f'{name}.conf'
        routes = ', '.join(f'nats-route://127.0.0.1:{p}' for p in seeds)
        tls_block = ''
        if tls is not None:
            lines = [f'    cert_file: "{tls["cert"]}"', f'    key_file: "{tls["key"]}"']
            if 'ca' in tls:
                lines.append(f'    ca_file: "{tls["ca"]}"')
            if tls.get('verify', True):
                lines.append('    verify: true')
            if tls.get('insecure', False):
                lines.append('    insecure: true')
            tls_block = '  tls {\n' + '\n'.join(lines) + '\n  }\n'
        self.path.write_text(f"""
server_name: {name}
listen: 127.0.0.1:{self.port}
http: 127.0.0.1:{self.http}
cluster {{ name: test
  listen: 127.0.0.1:{self.route_port}
{tls_block}  routes = [ {routes} ] }}
""")
        self.log = tempfile.TemporaryFile()
        self.process = None

    def start(self):
        self.process = subprocess.Popen([NATS_SERVER, '-c', str(self.path), '-DV'],
                                        stdout=self.log, stderr=subprocess.STDOUT)
        for _ in range(300):
            if self.process.poll() is not None:
                raise RuntimeError(self.logs())
            try:
                if get(self.http, '/healthz')[0] == 200:
                    return self
            except OSError:
                pass
            time.sleep(.01)
        raise RuntimeError('nats-server did not become ready')

    def routes(self):
        return json.loads(get(self.http, '/routez')[2])['num_routes']



@contextlib.contextmanager
def cluster(count=2, discover=False, **extra):
    """Start `count` nodes. With discover, later nodes only know the first."""
    with tempfile.TemporaryDirectory() as folder:
        nodes = []
        for i in range(count):
            seeds = [n.route_port for n in nodes] if not discover else [nodes[0].route_port] if nodes else []
            nodes.append(Node(folder, f'n{i}', seeds, **extra))
        try:
            for node in nodes:
                node.start()
            for node in nodes:
                node.wait_routes(count - 1)
            yield nodes
        finally:
            for node in nodes:
                node.close()


class ClusterTests(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack(); self.addCleanup(self.stack.close)

    def peer(self, node, **options):
        p = Peer(node.port, **options); self.stack.callback(p.close); p.flush(); return p

    def settle(self, publisher):
        # Interest crosses a route asynchronously; a round trip through the
        # subscriber's server does not order it.
        time.sleep(.1)
        publisher.flush()

    def expect(self, peer, count, timeout=3):
        """Frames arrive over a route after the publisher's PONG; gather them."""
        frames, deadline = [], time.monotonic() + timeout
        while len(frames) < count and time.monotonic() < deadline:
            frames.extend(peer.flush())
        if count == 0:
            time.sleep(.1); frames.extend(peer.flush())
        self.assertEqual(len(frames), count, frames)
        return frames

    def test_messages_headers_and_replies_cross_one_hop(self):
        a, b = self.stack.enter_context(cluster(2))
        pub = self.peer(a, headers=True)
        modern, legacy = self.peer(b, headers=True), self.peer(b)
        modern.send(b'SUB events 7\r\n'); modern.flush()
        legacy.send(b'SUB events 8\r\n'); legacy.flush()
        self.settle(pub)
        pub.send(b'PUB events reply.here 5\r\nhello\r\n')
        headers = b'NATS/1.0\r\nX: 1\r\n\r\n'
        pub.send(f'HPUB events {len(headers)} {len(headers)+2}\r\n'.encode() + headers + b'hi\r\n')
        pub.flush()
        self.assertEqual(self.expect(modern, 2), [
            ([b'MSG', b'events', b'7', b'reply.here', b'5'], b'hello'),
            ([b'HMSG', b'events', b'7', str(len(headers)).encode(), str(len(headers)+2).encode()], headers + b'hi'),
        ])
        self.assertEqual(self.expect(legacy, 2), [
            ([b'MSG', b'events', b'8', b'reply.here', b'5'], b'hello'),
            ([b'MSG', b'events', b'8', b'2'], b'hi'),
        ])
        # The publisher's own server delivers nothing back and counts the hop.
        self.expect(pub, 0)
        self.assertEqual(samples(b.http)['wisp_routed_messages_received_total'], 2)
        self.assertEqual(samples(a.http)['wisp_routed_messages_received_total'], 0)

    def test_every_subscriber_in_a_mesh_receives_exactly_once(self):
        nodes = self.stack.enter_context(cluster(3))
        subs = [self.peer(n) for n in nodes]
        for i, s in enumerate(subs):
            s.send(f'SUB fan {i}\r\n'.encode()); s.flush()
        pub = self.peer(nodes[1])
        self.settle(pub)
        for i in range(20):
            pub.send(f'PUB fan 2\r\n{i:02d}\r\n'.encode())
        pub.flush()
        for s in subs:
            frames = self.expect(s, 20)
            self.assertEqual([body for _, body in frames], [f'{i:02d}'.encode() for i in range(20)])

    def test_queue_groups_spread_across_the_cluster_by_weight(self):
        a, b, c = self.stack.enter_context(cluster(3))
        local = self.peer(a); remote_b = self.peer(b); remote_c = self.peer(c)
        for p in (local, remote_b, remote_c):
            p.send(b'SUB work workers 1\r\n'); p.flush()
        # A second member on C doubles that server's advertised weight.
        remote_c.send(b'SUB work workers 2\r\n'); remote_c.flush()
        watcher = self.peer(c); watcher.send(b'SUB work 9\r\n'); watcher.flush()
        pub_a = self.peer(a); self.settle(pub_a)
        for i in range(40):
            pub_a.send(b'PUB work 1\r\nx\r\n')
        # Every message reaches exactly one member; the plain subscriber sees all.
        self.expect(watcher, 40)
        counts = [len(local.flush()), len(remote_b.flush()), len(remote_c.flush())]
        self.assertEqual(sum(counts), 40, counts)
        # Four weight units rotate: one local, one on B, two on C.
        self.assertEqual(counts, [10, 10, 20])
        local.send(b'UNSUB 1\r\n'); local.flush()
        self.settle(pub_a)
        for i in range(30):
            pub_a.send(b'PUB work 1\r\nx\r\n')
        pub_a.flush()
        self.expect(watcher, 30)
        counts = [len(remote_b.flush()), len(remote_c.flush())]
        self.assertEqual(counts, [10, 20])
        self.expect(local, 0)

    def test_interest_withdrawal_and_no_responders_span_the_cluster(self):
        a, b = self.stack.enter_context(cluster(2))
        requester = self.peer(a, headers=True, no_responders=True)
        requester.send(b'SUB inbox 1\r\n'); requester.flush()
        responder = self.peer(b)
        responder.send(b'SUB service 1\r\n'); responder.flush()
        self.settle(requester)
        requester.send(b'PUB service inbox 0\r\n\r\n'); requester.flush()
        (parts, _), = self.expect(responder, 1)
        self.assertEqual(parts[:4], [b'MSG', b'service', b'1', b'inbox'])
        responder.send(b'PUB inbox 4\r\ndone\r\n'); responder.flush()
        self.assertEqual(self.expect(requester, 1), [([b'MSG', b'inbox', b'1', b'4'], b'done')])
        responder.send(b'UNSUB 1\r\n'); responder.flush()
        self.settle(requester)
        requester.send(b'PUB service inbox 0\r\n\r\n')
        frames = requester.flush()
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0][0][:3], [b'HMSG', b'inbox', b'1'])
        self.assertIn(b'503', frames[0][1])
        self.expect(responder, 0)

    def test_gossip_completes_the_mesh_and_advertises_connect_urls(self):
        nodes = self.stack.enter_context(cluster(3, discover=True))
        expected = sorted(f'127.0.0.1:{n.port}' for n in nodes)
        for node in nodes:
            p = self.peer(node, protocol=1)
            self.assertEqual(sorted(p.info['connect_urls']), expected)
            self.assertEqual(p.info['cluster'], 'test')
        # A protocol-1 client learns about membership changes as INFO updates.
        listener = self.peer(nodes[0], protocol=1)
        nodes[2].stop()
        nodes[0].wait_routes(1); nodes[1].wait_routes(1)
        update = listener.read()
        self.assertTrue(update.startswith(b'INFO '), update)
        self.assertEqual(sorted(json.loads(update[5:])['connect_urls']),
                         sorted(f'127.0.0.1:{n.port}' for n in nodes[:2]))
        nodes[2].start()
        for node in nodes:
            node.wait_routes(2)
        update = listener.read()
        self.assertEqual(sorted(json.loads(update[5:])['connect_urls']), expected)

    def test_mutual_dial_keeps_one_route_without_dropping_it(self):
        # Two servers that list each other and start together each dial the
        # other; keeping each side's own connection used to drop both and
        # repeat in lockstep. Several rounds, since the race is timing-bound.
        for _ in range(5):
            with tempfile.TemporaryDirectory() as folder:
                a = Node(folder, 'a')
                b = Node(folder, 'b', [a.route_port])
                a.settings['cluster']['routes'] = [f'nats-route://127.0.0.1:{b.route_port}']
                a.path.write_text(json.dumps(a.settings))
                try:
                    starters = [threading.Thread(target=n.start) for n in (a, b)]
                    for t in starters: t.start()
                    for t in starters: t.join()
                    a.wait_routes(1, timeout=3); b.wait_routes(1, timeout=3)
                    sub = Peer(b.port); sub.flush(); sub.send(b'SUB mutual 1\r\n'); sub.flush()
                    pub = Peer(a.port); pub.flush(); self.settle(pub)
                    pub.send(b'PUB mutual 1\r\nx\r\n'); pub.flush()
                    self.assertEqual(self.expect(sub, 1), [([b'MSG', b'mutual', b'1', b'1'], b'x')])
                    # Outlast a redial (1 s plus jitter) so a late duplicate shows.
                    time.sleep(1.3)
                    for node in (a, b):
                        self.assertEqual(node.routes(), 1)
                        self.assertNotIn('Route disconnected', node.logs())
                    sub.close(); pub.close()
                finally:
                    a.close(); b.close()

    def test_routes_reconnect_and_resynchronise_interest(self):
        a, b = self.stack.enter_context(cluster(2))
        sub = self.peer(b); sub.send(b'SUB durable 1\r\n'); sub.flush()
        pub = self.peer(a); self.settle(pub)
        a.stop()
        b.wait_routes(0)
        a.start()
        a.wait_routes(1); b.wait_routes(1)
        pub = self.peer(a); self.settle(pub)
        pub.send(b'PUB durable 1\r\nx\r\n'); pub.flush()
        self.assertEqual(self.expect(sub, 1), [([b'MSG', b'durable', b'1', b'1'], b'x')])

    @unittest.skipUnless(shutil.which('go'), 'requires Go')
    def test_go_client_request_reply_and_discovery_across_servers(self):
        a, b = self.stack.enter_context(cluster(2))
        result = subprocess.run(['go', 'test', '-run', 'TestWispClusterRequestReply', '-count=1', '-v'],
            cwd=ROOT / 'profiling/bench', capture_output=True, text=True, timeout=120,
            env={**os.environ, 'WISP_TEST_URLS': f'nats://127.0.0.1:{a.port},nats://127.0.0.1:{b.port}'})
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    @unittest.skipUnless(NATS_SERVER, 'requires nats-server')
    def test_interoperates_with_nats_server_routes(self):
        with tempfile.TemporaryDirectory() as folder:
            wisp = Node(folder, 'wisp')
            nats = NatsNode(folder, 'nats1', [wisp.route_port])
            wisp.settings['cluster']['routes'] = [f'nats-route://127.0.0.1:{nats.route_port}']
            wisp.path.write_text(json.dumps(wisp.settings))
            self.stack.callback(wisp.close); self.stack.callback(nats.close)
            wisp.start(); nats.start()
            wisp.wait_routes(1); nats.wait_routes(1)
            on_wisp, on_nats = self.peer(wisp, headers=True), self.peer(nats, headers=True)
            on_wisp.send(b'SUB from.nats 1\r\nSUB work workers 2\r\n'); on_wisp.flush()
            on_nats.send(b'SUB from.wisp 1\r\nSUB work workers 2\r\n'); on_nats.flush()
            self.settle(on_wisp); self.settle(on_nats)
            headers = b'NATS/1.0\r\nX: 1\r\n\r\n'
            on_nats.send(b'PUB from.nats reply.a 2\r\nhi\r\n')
            on_nats.send(f'HPUB from.nats {len(headers)} {len(headers)+2}\r\n'.encode() + headers + b'hi\r\n')
            on_nats.flush()
            self.assertEqual(self.expect(on_wisp, 2), [
                ([b'MSG', b'from.nats', b'1', b'reply.a', b'2'], b'hi'),
                ([b'HMSG', b'from.nats', b'1', str(len(headers)).encode(), str(len(headers)+2).encode()], headers + b'hi'),
            ])
            on_wisp.send(b'PUB from.wisp reply.b 2\r\nyo\r\n')
            on_wisp.send(f'HPUB from.wisp {len(headers)} {len(headers)+2}\r\n'.encode() + headers + b'yo\r\n')
            on_wisp.flush()
            self.assertEqual(self.expect(on_nats, 2), [
                ([b'MSG', b'from.wisp', b'1', b'reply.b', b'2'], b'yo'),
                ([b'HMSG', b'from.wisp', b'1', str(len(headers)).encode(), str(len(headers)+2).encode()], headers + b'yo'),
            ])
            # Queue groups: both servers spread across local and routed members
            # by weight, and each message reaches exactly one member.
            for _ in range(10):
                on_wisp.send(b'PUB work 1\r\nx\r\n')
            time.sleep(.3)
            counts = [len(on_wisp.flush()), len(on_nats.flush())]
            self.assertEqual(counts, [5, 5])
            for _ in range(10):
                on_nats.send(b'PUB work 1\r\nx\r\n')
            time.sleep(.3)
            counts = [len(on_nats.flush()), len(on_wisp.flush())]
            self.assertEqual(sum(counts), 10, counts)
            self.assertTrue(all(counts), counts)
            # Withdrawal crosses too: a remote-only queue member takes everything.
            on_wisp.send(b'UNSUB 2\r\n'); on_wisp.flush(); self.settle(on_wisp)
            for _ in range(5):
                on_wisp.send(b'PUB work 1\r\nx\r\n')
            on_wisp.flush()
            self.expect(on_nats, 5); self.expect(on_wisp, 0)
            # The mutual dial settled on one connection per side, without churn.
            self.assertEqual(wisp.routes(), 1); self.assertEqual(nats.routes(), 1)
            self.assertNotIn('Route connection error', wisp.logs())
            self.assertNotIn('attempted to connect to route port', nats.logs())

    @unittest.skipUnless(NATS_SERVER, 'requires nats-server')
    def test_gossip_between_nats_servers_and_wisp_completes_the_mesh(self):
        with tempfile.TemporaryDirectory() as folder:
            nats1 = NatsNode(folder, 'nats1')
            nats2 = NatsNode(folder, 'nats2', [nats1.route_port])
            wisp = Node(folder, 'wisp', [nats1.route_port])
            for n in (nats1, nats2, wisp):
                self.stack.callback(n.close); n.start()
            wisp.wait_routes(2)
            nats1.wait_routes(3 + 1 + 1)  # Pooled and $SYS routes to nats2, one to Wisp.
            subs = [self.peer(n) for n in (nats1, nats2, wisp)]
            for s in subs:
                s.send(b'SUB fan 1\r\n'); s.flush()
            pub = self.peer(nats2); self.settle(pub); self.settle(pub)
            for i in range(10):
                pub.send(f'PUB fan 2\r\n{i:02d}\r\n'.encode())
            pub.flush()
            for s in subs:
                self.assertEqual([b for _, b in self.expect(s, 10)], [f'{i:02d}'.encode() for i in range(10)])
            client = self.peer(wisp, protocol=1)
            self.assertEqual(sorted(client.info['connect_urls']),
                             sorted(f'127.0.0.1:{n.port}' for n in (nats1, nats2, wisp)))

    def test_route_credentials_are_enforced(self):
        with tempfile.TemporaryDirectory() as folder:
            good = Node(folder, 'good', user='route', password='secret')
            bad = Node(folder, 'bad', [good.route_port], user='route', password='wrong')
            try:
                good.start(); bad.start()
                time.sleep(1.5)
                self.assertEqual(good.routes(), 0)
                self.assertEqual(bad.routes(), 0)
                self.assertIn('Authorization Violation', bad.logs() + good.logs())
            finally:
                good.close(); bad.close()


class ClusterTlsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cert_dir = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.cert_dir.cleanup)
        cls.root = Path(cls.cert_dir.name)
        run = init_ca(cls.root)
        usage = 'serverAuth,clientAuth'
        issue_cert(cls.root, run, 'node1', usage, cn='node1')
        issue_cert(cls.root, run, 'node2', usage, cn='node2')
        issue_cert(cls.root, run, 'node3', usage, cn='node3')
        issue_cert(cls.root, run, 'nats1', usage, cn='nats1')
        issue_cert(cls.root, run, 'nats2', usage, cn='nats2')
        # A second certificate for node1 with a fresh serial, for rotation tests.
        run('ca', '-batch', '-config', 'ca.cnf', '-in', 'node1.csr',
            '-out', 'node1-rotated.pem', '-extfile', 'node1.ext')
        run('ca', '-batch', '-config', 'ca.cnf', '-gencrl', '-out', 'empty.crl')
        run('ca', '-batch', '-config', 'ca.cnf', '-revoke', 'node2.pem')
        run('ca', '-batch', '-config', 'ca.cnf', '-gencrl', '-out', 'revoke-node2.crl')
        # Self-signed untrusted peer cert with valid SANs so failure is due to CA trust.
        (cls.root / 'rogue.ext').write_text(
            'basicConstraints=CA:FALSE\nextendedKeyUsage=serverAuth,clientAuth\n'
            'subjectAltName=DNS:localhost,IP:127.0.0.1\n')
        run('req', '-x509', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes',
            '-keyout', 'rogue.key', '-out', 'rogue.pem', '-subj', '/CN=rogue',
            '-days', '2', '-addext', 'subjectAltName=DNS:localhost,IP:127.0.0.1')

    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)

    def tls_cfg(self, name, **extra):
        cfg = dict(
            cert=str(self.root / f'{name}.pem'),
            key=str(self.root / f'{name}.key'),
            ca=str(self.root / 'ca.pem'),
            timeout_ms=1000,
        )
        cfg.update(extra)
        return cfg

    def peer(self, node, **options):
        p = Peer(node.port, **options); self.stack.callback(p.close); p.flush(); return p

    def expect(self, peer, count, timeout=3):
        frames, deadline = [], time.monotonic() + timeout
        while len(frames) < count and time.monotonic() < deadline:
            frames.extend(peer.flush())
        if count == 0:
            time.sleep(.1); frames.extend(peer.flush())
        self.assertEqual(len(frames), count, frames)
        return frames

    def route_probe_info(self, route_port, client_cert=None):
        ctx = ssl.create_default_context(cafile=str(self.root / 'ca.pem'))
        if client_cert is not None:
            ctx.load_cert_chain(self.root / f'{client_cert}.pem', self.root / f'{client_cert}.key')
        raw = socket.create_connection(('127.0.0.1', route_port), timeout=3)
        with ctx.wrap_socket(raw, server_hostname='127.0.0.1') as tls_sock:
            cert_der = tls_sock.getpeercert(binary_form=True)
            line = tls_sock.makefile('rb').readline()
            self.assertTrue(line.startswith(b'INFO '), line)
            return json.loads(line[5:]), cert_der

    def test_wisp_tls_mesh_gossip_headers_and_route_info(self):
        with tempfile.TemporaryDirectory() as folder:
            n1 = Node(folder, 'n1', tls=self.tls_cfg('node1'))
            n2 = Node(folder, 'n2', [n1.route_port], tls=self.tls_cfg('node2'))
            n3 = Node(folder, 'n3', [n1.route_port], tls=self.tls_cfg('node3'))
            for n in (n1, n2, n3):
                self.stack.callback(n.close); n.start()
            for n in (n1, n2, n3):
                n.wait_routes(2)
            info, _ = self.route_probe_info(n1.route_port, client_cert='node2')
            self.assertTrue(info['tls_required'])
            self.assertTrue(info['tls_verify'])
            # A plaintext probe on a TLS route port receives no plaintext INFO.
            with socket.create_connection(('127.0.0.1', n1.route_port), timeout=2) as raw:
                raw.settimeout(0.3)
                with self.assertRaises(TimeoutError):
                    raw.recv(64)
            subs = [self.peer(n, headers=True) for n in (n1, n2, n3)]
            for i, s in enumerate(subs):
                s.send(f'SUB tls.fan {i}\r\n'.encode()); s.flush()
            pub = self.peer(n2, headers=True); time.sleep(.15); pub.flush()
            headers = b'NATS/1.0\r\nEnc: tls\r\n\r\n'
            pub.send(f'HPUB tls.fan {len(headers)} {len(headers)+3}\r\n'.encode() + headers + b'yes\r\n')
            pub.flush()
            for s in subs:
                frames = self.expect(s, 1)
                self.assertEqual(frames[0][1], headers + b'yes')

    def test_tls_route_credentials_and_mutual_dial_tiebreak(self):
        for _ in range(5):
            with tempfile.TemporaryDirectory() as folder:
                a = Node(folder, 'a', user='route', password='secret', tls=self.tls_cfg('node1'))
                b = Node(folder, 'b', [a.route_port], user='route', password='secret', tls=self.tls_cfg('node2'))
                a.settings['cluster']['routes'] = [f'nats-route://127.0.0.1:{b.route_port}']
                a.path.write_text(json.dumps(a.settings))
                try:
                    starters = [threading.Thread(target=n.start) for n in (a, b)]
                    for t in starters: t.start()
                    for t in starters: t.join()
                    a.wait_routes(1, timeout=4); b.wait_routes(1, timeout=4)
                    sub = Peer(b.port); sub.flush(); sub.send(b'SUB mutual 1\r\n'); sub.flush()
                    pub = Peer(a.port); pub.flush(); time.sleep(.1); pub.flush()
                    pub.send(b'PUB mutual 2\r\nok\r\n'); pub.flush()
                    self.assertEqual(self.expect(sub, 1), [([b'MSG', b'mutual', b'1', b'2'], b'ok')])
                    time.sleep(1.3)
                    for node in (a, b):
                        self.assertEqual(node.routes(), 1)
                        self.assertNotIn('Route disconnected', node.logs())
                    sub.close(); pub.close()
                finally:
                    a.close(); b.close()
        # Wrong route credentials over TLS are still rejected.
        with tempfile.TemporaryDirectory() as folder:
            good = Node(folder, 'good', user='route', password='secret', tls=self.tls_cfg('node1'))
            bad = Node(folder, 'bad', [good.route_port], user='route', password='wrong', tls=self.tls_cfg('node2'))
            self.stack.callback(good.close); self.stack.callback(bad.close)
            good.start(); bad.start()
            time.sleep(1.2)
            self.assertEqual(good.routes(), 0)
            self.assertEqual(bad.routes(), 0)
            self.assertIn('Authorization Violation', good.logs() + bad.logs())

    def test_untrusted_peer_certificate_rejected_in_both_directions(self):
        # Direction 1: untrusted peer dials trusted server.
        with tempfile.TemporaryDirectory() as folder:
            trusted = Node(folder, 'trusted', tls=self.tls_cfg('node1'))
            rogue = Node(folder, 'rogue', [trusted.route_port],
                         tls=self.tls_cfg('rogue', insecure=True))
            self.stack.callback(trusted.close); self.stack.callback(rogue.close)
            trusted.start(); rogue.start()
            wait_sample(trusted.http, 'wisp_tls_handshake_errors_total', 1)
            time.sleep(0.3)
            self.assertEqual(trusted.routes(), 0)
            self.assertEqual(rogue.routes(), 0)
        # Direction 2: trusted server dials untrusted peer.
        with tempfile.TemporaryDirectory() as folder:
            rogue = Node(folder, 'rogue',
                         tls=dict(cert=str(self.root / 'rogue.pem'), key=str(self.root / 'rogue.key'),
                                  verify=False, insecure=True, timeout_ms=1000))
            trusted = Node(folder, 'trusted', [rogue.route_port], tls=self.tls_cfg('node1'))
            self.stack.callback(trusted.close); self.stack.callback(rogue.close)
            rogue.start(); trusted.start()
            wait_sample(trusted.http, 'wisp_tls_handshake_errors_total', 1)
            time.sleep(0.3)
            self.assertEqual(trusted.routes(), 0)
            self.assertEqual(rogue.routes(), 0)

    def test_route_tls_verify_false_and_insecure_options(self):
        with tempfile.TemporaryDirectory() as folder:
            # verify=false accepts a TLS route without a client cert and advertises tls_verify=false.
            n1 = Node(folder, 'n1', tls=self.tls_cfg('node1', verify=False))
            self.stack.callback(n1.close); n1.start()
            info, _ = self.route_probe_info(n1.route_port, client_cert=None)
            self.assertTrue(info['tls_required'])
            self.assertFalse(info['tls_verify'])
        # insecure=true + verify=false connects to a self-signed peer without configuring a CA.
        with tempfile.TemporaryDirectory() as folder:
            rogue_tls = dict(cert=str(self.root / 'rogue.pem'), key=str(self.root / 'rogue.key'),
                             verify=False, insecure=True, timeout_ms=1000)
            a = Node(folder, 'a', tls=rogue_tls)
            b = Node(folder, 'b', [a.route_port], tls=rogue_tls)
            self.stack.callback(a.close); self.stack.callback(b.close)
            a.start(); b.start()
            a.wait_routes(1); b.wait_routes(1)

    @unittest.skipUnless(NATS_SERVER, 'requires nats-server')
    def test_nats_server_tls_route_interop_both_directions_and_gossip(self):
        # Direction 1: Wisp dials nats-server over mTLS.
        with tempfile.TemporaryDirectory() as folder:
            nats = NatsNode(folder, 'nats1', tls=self.tls_cfg('nats1'))
            wisp = Node(folder, 'wisp', [nats.route_port], tls=self.tls_cfg('node1'))
            self.stack.callback(wisp.close); self.stack.callback(nats.close)
            nats.start(); wisp.start()
            wisp.wait_routes(1); nats.wait_routes(1)
            on_wisp, on_nats = self.peer(wisp, headers=True), self.peer(nats, headers=True)
            on_wisp.send(b'SUB from.nats 1\r\n'); on_wisp.flush()
            on_nats.send(b'SUB from.wisp 1\r\n'); on_nats.flush()
            time.sleep(.15); on_wisp.flush(); on_nats.flush()
            on_nats.send(b'PUB from.nats 4\r\nping\r\n'); on_nats.flush()
            self.assertEqual(self.expect(on_wisp, 1), [([b'MSG', b'from.nats', b'1', b'4'], b'ping')])
            on_wisp.send(b'PUB from.wisp 4\r\npong\r\n'); on_wisp.flush()
            self.assertEqual(self.expect(on_nats, 1), [([b'MSG', b'from.wisp', b'1', b'4'], b'pong')])
        # Direction 2: nats-server dials Wisp over mTLS.
        with tempfile.TemporaryDirectory() as folder:
            wisp = Node(folder, 'wisp', tls=self.tls_cfg('node1'))
            nats = NatsNode(folder, 'nats1', [wisp.route_port], tls=self.tls_cfg('nats1'))
            self.stack.callback(wisp.close); self.stack.callback(nats.close)
            wisp.start(); nats.start()
            wisp.wait_routes(1); nats.wait_routes(1)
            on_wisp, on_nats = self.peer(wisp, headers=True), self.peer(nats, headers=True)
            on_wisp.send(b'SUB d2.wisp 1\r\n'); on_wisp.flush()
            on_nats.send(b'SUB d2.nats 1\r\n'); on_nats.flush()
            time.sleep(.15); on_wisp.flush(); on_nats.flush()
            headers = b'NATS/1.0\r\nDir: two\r\n\r\n'
            on_nats.send(f'HPUB d2.wisp {len(headers)} {len(headers)+2}\r\n'.encode() + headers + b'ok\r\n')
            on_nats.flush()
            self.assertEqual(self.expect(on_wisp, 1)[0][1], headers + b'ok')
            on_wisp.send(f'HPUB d2.nats {len(headers)} {len(headers)+2}\r\n'.encode() + headers + b'hi\r\n')
            on_wisp.flush()
            self.assertEqual(self.expect(on_nats, 1)[0][1], headers + b'hi')
        # 3-node gossip mesh (nats1, nats2, wisp) over mTLS.
        with tempfile.TemporaryDirectory() as folder:
            nats1 = NatsNode(folder, 'nats1', tls=self.tls_cfg('nats1'))
            nats2 = NatsNode(folder, 'nats2', [nats1.route_port], tls=self.tls_cfg('nats2'))
            wisp = Node(folder, 'wisp', [nats1.route_port], tls=self.tls_cfg('node1'))
            for n in (nats1, nats2, wisp):
                self.stack.callback(n.close); n.start()
            wisp.wait_routes(2)
            nats1.wait_routes(3 + 1 + 1)
            subs = [self.peer(n) for n in (nats1, nats2, wisp)]
            for s in subs:
                s.send(b'SUB tls.mesh 1\r\n'); s.flush()
            pub = self.peer(nats2); time.sleep(.2); pub.flush()
            pub.send(b'PUB tls.mesh 5\r\nhello\r\n'); pub.flush()
            for s in subs:
                self.assertEqual(self.expect(s, 1), [([b'MSG', b'tls.mesh', b'1', b'5'], b'hello')])

    def test_route_tls_crl_and_sighup_rotation(self):
        with tempfile.TemporaryDirectory() as folder:
            n1 = Node(folder, 'n1', tls=self.tls_cfg('node1', crl=[str(self.root / 'empty.crl')]))
            n2 = Node(folder, 'n2', [n1.route_port],
                      tls=self.tls_cfg('node2', crl=[str(self.root / 'empty.crl')]))
            self.stack.callback(n1.close); self.stack.callback(n2.close)
            n1.start(); n2.start()
            n1.wait_routes(1); n2.wait_routes(1)
            _, orig_cert = self.route_probe_info(n1.route_port, client_cert='node1')
            # Rotate n1's route certificate via SIGHUP: existing route stays up, new handshakes see rotated cert.
            n1.settings['cluster']['tls']['cert'] = str(self.root / 'node1-rotated.pem')
            replace(n1.path, json.dumps(n1.settings))
            n1.process.send_signal(signal.SIGHUP)
            wait_sample(n1.http, 'wisp_reload_success_total', 1)
            _, rotated_cert = self.route_probe_info(n1.route_port, client_cert='node1')
            self.assertNotEqual(rotated_cert, orig_cert)
            self.assertEqual(n1.routes(), 1)
            self.assertNotIn('Route disconnected', n1.logs())
            # A mismatched route key fails reload atomically and preserves the route.
            n1.settings['cluster']['tls']['key'] = str(self.root / 'node2.key')
            replace(n1.path, json.dumps(n1.settings))
            n1.process.send_signal(signal.SIGHUP)
            wait_sample(n1.http, 'wisp_reload_failure_total', 1)
            self.assertEqual(n1.routes(), 1)
            # Reloading a CRL that revokes node2 disconnects the route and rejects node2 on reconnect.
            n1.settings['cluster']['tls']['key'] = str(self.root / 'node1.key')
            n1.settings['cluster']['tls']['crl'] = [str(self.root / 'revoke-node2.crl')]
            replace(n1.path, json.dumps(n1.settings))
            n1.process.send_signal(signal.SIGHUP)
            wait_sample(n1.http, 'wisp_reload_success_total', 2)
            n1.wait_routes(0)
            n2.wait_routes(0)
            wait_sample(n1.http, 'wisp_tls_handshake_errors_total', 1)
            self.assertEqual(n1.routes(), 0)
        # Reversed direction: dialer with CRL rejects a server whose cert is revoked.
        with tempfile.TemporaryDirectory() as folder:
            revoked_srv = Node(folder, 'revoked', tls=self.tls_cfg('node2'))
            dialer = Node(folder, 'dialer', [revoked_srv.route_port],
                          tls=self.tls_cfg('node1', crl=[str(self.root / 'revoke-node2.crl')]))
            self.stack.callback(revoked_srv.close); self.stack.callback(dialer.close)
            revoked_srv.start(); dialer.start()
            wait_sample(dialer.http, 'wisp_tls_handshake_errors_total', 1)
            time.sleep(0.3)
            self.assertEqual(dialer.routes(), 0)
            self.assertEqual(revoked_srv.routes(), 0)


if __name__ == '__main__':
    unittest.main()
