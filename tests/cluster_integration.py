#!/usr/bin/env python3
"""Full-mesh routing between real Wisp processes over the NATS route protocol."""
import contextlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import threading
import time
import unittest
from compatibility_integration import Peer
from monitoring_integration import free_port, get, samples
from protocol_integration import ROOT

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
    def __init__(self, folder, name, seeds=()):
        self.name = name
        self.port, self.http, self.route_port = free_port(), free_port(), free_port()
        self.path = Path(folder) / f'{name}.conf'
        routes = ', '.join(f'nats-route://127.0.0.1:{p}' for p in seeds)
        self.path.write_text(f"""
server_name: {name}
listen: 127.0.0.1:{self.port}
http: 127.0.0.1:{self.http}
cluster {{ name: test
  listen: 127.0.0.1:{self.route_port}
  routes = [ {routes} ] }}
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


if __name__ == '__main__':
    unittest.main()
