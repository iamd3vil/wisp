#!/usr/bin/env python3
"""Full-mesh routing between real Wisp processes over the NATS route protocol."""
import contextlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
import unittest
from compatibility_integration import Peer
from monitoring_integration import free_port, get, samples
from protocol_integration import ROOT

BIN = os.environ.get('WISP_BIN', str(ROOT / 'target/release/wisp'))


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

    def test_queue_groups_prefer_local_members_and_deliver_once_remotely(self):
        a, b, c = self.stack.enter_context(cluster(3))
        local = self.peer(a); remote_b = self.peer(b); remote_c = self.peer(c)
        for p in (local, remote_b, remote_c):
            p.send(b'SUB work workers 1\r\n'); p.flush()
        watcher = self.peer(c); watcher.send(b'SUB work 9\r\n'); watcher.flush()
        pub_a = self.peer(a); self.settle(pub_a)
        for i in range(10):
            pub_a.send(b'PUB work 1\r\nx\r\n')
        pub_a.flush()
        self.expect(local, 10)
        # Remote plain interest is still served alongside the local queue member.
        self.expect(watcher, 10)
        self.expect(remote_b, 0); self.expect(remote_c, 0)
        local.send(b'UNSUB 1\r\n'); local.flush()
        self.settle(pub_a)
        for i in range(30):
            pub_a.send(b'PUB work 1\r\nx\r\n')
        pub_a.flush()
        self.expect(watcher, 30)
        counts = [len(remote_b.flush()), len(remote_c.flush())]
        self.assertEqual(sum(counts), 30)
        self.assertTrue(all(counts), counts)  # Round-robin spreads across routes.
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
