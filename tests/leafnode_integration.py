#!/usr/bin/env python3
"""Leaf node integration and nats-server interoperability tests over real TCP."""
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


class WispNode:
    def __init__(self, folder, name, *, leaf_port=None, cluster=None, leafnodes=None, security=None, extra_env=None):
        self.name = name
        self.port, self.http = free_port(), free_port()
        self.leaf_port = leaf_port
        self.extra_env = dict(extra_env or {})
        self.path = Path(folder) / f'{name}.json'
        settings = dict(
            host='127.0.0.1',
            port=self.port,
            monitor_addr=f'127.0.0.1:{self.http}',
            shutdown_grace_ms=300,
        )
        if security is not None:
            sec_path = Path(folder) / f'{name}_security.json'
            sec_path.write_text(json.dumps(security))
            settings['security_config'] = str(sec_path)
        if cluster is not None:
            settings['cluster'] = cluster
        if leafnodes is not None:
            settings['leafnodes'] = leafnodes
        elif leaf_port is not None:
            settings['leafnodes'] = dict(host='127.0.0.1', port=leaf_port)
        self.settings = settings
        self.path.write_text(json.dumps(self.settings))
        self.log = tempfile.TemporaryFile()
        self.process = None

    def start(self):
        env = {k: v for k, v in os.environ.items() if not k.startswith('WISP_')}
        env['WISP_CONFIG'] = str(self.path)
        for k, v in self.extra_env.items():
            env[k] = str(v)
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
        raise RuntimeError(f'{self.name}: server did not become ready\n{self.logs()}')

    def logs(self):
        return os.pread(self.log.fileno(), 1 << 20, 0).decode(errors='replace')

    def stop(self):
        if self.process and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()

    def close(self):
        self.stop()
        self.log.close()

    def leafnodes(self):
        return int(samples(self.http)['wisp_leafnodes'])

    def routes(self):
        return int(samples(self.http)['wisp_routes'])

    def wait_leafnodes(self, count, timeout=8):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.leafnodes() == count:
                return
            time.sleep(.02)
        raise AssertionError(f'{self.name}: leafnodes={self.leafnodes()} expected {count}\n{self.logs()}')

    def wait_routes(self, count, timeout=8):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.routes() == count:
                return
            time.sleep(.02)
        raise AssertionError(f'{self.name}: routes={self.routes()} expected {count}\n{self.logs()}')


class NatsServerNode:
    def __init__(self, folder, name, conf_body, *, port, http, leaf_port=None):
        self.name = name
        self.port = port
        self.http = http
        self.leaf_port = leaf_port
        self.path = Path(folder) / f'{name}.conf'
        self.path.write_text(conf_body)
        self.log = tempfile.TemporaryFile()
        self.process = None

    def start(self):
        self.process = subprocess.Popen(
            [NATS_SERVER, '-c', str(self.path), '-DV'],
            stdout=self.log,
            stderr=subprocess.STDOUT,
        )
        for _ in range(300):
            if self.process.poll() is not None:
                raise RuntimeError(self.logs())
            try:
                if get(self.http, '/healthz')[0] == 200:
                    return self
            except OSError:
                pass
            time.sleep(.01)
        raise RuntimeError(f'{self.name}: nats-server did not become ready\n{self.logs()}')

    def logs(self):
        return os.pread(self.log.fileno(), 1 << 20, 0).decode(errors='replace')

    def stop(self):
        if self.process and self.process.poll() is None:
            self.process.terminate()
            try:
                self.process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait()

    def close(self):
        self.stop()
        self.log.close()

    def leafnodes(self):
        return len(json.loads(get(self.http, '/leafz')[2]).get('leafs') or [])

    def wait_leafnodes(self, count, timeout=8):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self.leafnodes() == count:
                return
            time.sleep(.02)
        raise AssertionError(f'{self.name}: leafs={self.leafnodes()} expected {count}\n{self.logs()}')

    def wait_routes(self, count, timeout=8):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if json.loads(get(self.http, '/routez')[2])['num_routes'] == count:
                return
            time.sleep(.02)
        raise AssertionError(f'{self.name}: routes did not reach {count}\n{self.logs()}')


class LeafNodeTests(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)

    def peer(self, node, **options):
        p = Peer(node.port, **options)
        self.stack.callback(p.close)
        p.flush()
        return p

    def settle(self, *peers):
        time.sleep(.12)
        for p in peers:
            p.flush()

    def expect(self, peer, count, timeout=3):
        frames, deadline = [], time.monotonic() + timeout
        while len(frames) < count and time.monotonic() < deadline:
            frames.extend(peer.flush())
            if len(frames) < count:
                time.sleep(.01)
        if count == 0:
            time.sleep(.1)
            frames.extend(peer.flush())
        self.assertEqual(len(frames), count, frames)
        return frames

    def test_wisp_hub_and_leaf_pub_sub_headers_and_request_reply(self):
        with tempfile.TemporaryDirectory() as folder:
            leaf_port = free_port()
            hub = WispNode(folder, 'hub', leaf_port=leaf_port)
            leaf = WispNode(
                folder,
                'leaf',
                leafnodes=dict(remotes=[dict(urls=[f'nats-leaf://127.0.0.1:{leaf_port}'])]),
            )
            self.stack.callback(hub.close)
            self.stack.callback(leaf.close)
            hub.start()
            leaf.start()
            hub.wait_leafnodes(1)
            leaf.wait_leafnodes(1)

            on_hub = self.peer(hub, headers=True, no_responders=True)
            on_hub_legacy = self.peer(hub)
            on_leaf = self.peer(leaf, headers=True, no_responders=True)

            on_hub.send(b'SUB events.* 1\r\nSUB svc.hub 2\r\n')
            on_hub_legacy.send(b'SUB events.* 3\r\n')
            on_leaf.send(b'SUB leaf.> 1\r\nSUB inbox.l 2\r\n')
            on_hub.flush()
            on_hub_legacy.flush()
            on_leaf.flush()
            self.settle(on_hub, on_leaf)

            # Leaf -> Hub plain + headers (legacy client gets payload stripped).
            hdr = b'NATS/1.0\r\nK: V\r\n\r\n'
            on_leaf.send(b'PUB events.one 5\r\nhello\r\n')
            on_leaf.send(f'HPUB events.two {len(hdr)} {len(hdr)+2}\r\n'.encode() + hdr + b'hi\r\n')
            on_leaf.flush()

            self.assertEqual(self.expect(on_hub, 2), [
                ([b'MSG', b'events.one', b'1', b'5'], b'hello'),
                ([b'HMSG', b'events.two', b'1', str(len(hdr)).encode(), str(len(hdr)+2).encode()], hdr + b'hi'),
            ])
            self.assertEqual(self.expect(on_hub_legacy, 2), [
                ([b'MSG', b'events.one', b'3', b'5'], b'hello'),
                ([b'MSG', b'events.two', b'3', b'2'], b'hi'),
            ])

            # Hub -> Leaf wildcard + request/reply across the link.
            on_leaf.send(b'PUB svc.hub inbox.l 3\r\nreq\r\n')
            on_leaf.flush()
            (parts, body), = self.expect(on_hub, 1)
            self.assertEqual(parts, [b'MSG', b'svc.hub', b'2', b'inbox.l', b'3'])
            self.assertEqual(body, b'req')
            on_hub.send(b'PUB inbox.l 3\r\nack\r\n')
            on_hub.flush()
            self.assertEqual(self.expect(on_leaf, 1), [([b'MSG', b'inbox.l', b'2', b'3'], b'ack')])

            # Withdrawal triggers immediate 503 no-responders on leaf.
            on_hub.send(b'UNSUB 2\r\n')
            on_hub.flush()
            self.settle(on_leaf)
            on_leaf.send(b'PUB svc.hub inbox.l 0\r\n\r\n')
            frames = self.expect(on_leaf, 1)
            self.assertEqual(frames[0][0][:3], [b'HMSG', b'inbox.l', b'2'])
            self.assertIn(b'503', frames[0][1])

            self.assertGreaterEqual(samples(hub.http)['wisp_leafnode_messages_received_total'], 3)
            self.assertGreaterEqual(samples(leaf.http)['wisp_leafnode_messages_received_total'], 1)

    def test_wisp_queue_groups_prefer_local_and_fall_back_to_leaf(self):
        with tempfile.TemporaryDirectory() as folder:
            leaf_port = free_port()
            hub = WispNode(folder, 'hub', leaf_port=leaf_port)
            leaf1 = WispNode(
                folder,
                'leaf1',
                leafnodes=dict(remotes=[dict(url=f'nats-leaf://127.0.0.1:{leaf_port}')]),
            )
            leaf2 = WispNode(
                folder,
                'leaf2',
                leafnodes=dict(remotes=[dict(url=f'nats-leaf://127.0.0.1:{leaf_port}')]),
            )
            for n in (hub, leaf1, leaf2):
                self.stack.callback(n.close)
                n.start()
            hub.wait_leafnodes(2)
            leaf1.wait_leafnodes(1)
            leaf2.wait_leafnodes(1)

            w_hub = self.peer(hub)
            w_l1 = self.peer(leaf1)
            w_l2 = self.peer(leaf2)
            watcher = self.peer(leaf2)
            pub_hub = self.peer(hub)
            pub_l1 = self.peer(leaf1)

            w_hub.send(b'SUB work workers 1\r\n')
            w_l1.send(b'SUB work workers 1\r\n')
            w_l2.send(b'SUB work workers 1\r\nSUB work workers 2\r\n')
            watcher.send(b'SUB work 9\r\n')
            for p in (w_hub, w_l1, w_l2, watcher):
                p.flush()
            self.settle(pub_hub, pub_l1)

            # Local members take all traffic on both hub and leaf1.
            for _ in range(10):
                pub_hub.send(b'PUB work 1\r\nh\r\n')
            pub_hub.flush()
            self.expect(watcher, 10)
            self.assertEqual(len(w_hub.flush()), 10)
            self.expect(w_l1, 0)
            self.expect(w_l2, 0)

            for _ in range(10):
                pub_l1.send(b'PUB work 1\r\nl\r\n')
            pub_l1.flush()
            self.expect(watcher, 10)
            self.assertEqual(len(w_l1.flush()), 10)
            self.expect(w_hub, 0)
            self.expect(w_l2, 0)

            # Removing hub's local worker falls back to leaves weighted 1:2.
            w_hub.send(b'UNSUB 1\r\n')
            w_hub.flush()
            self.settle(pub_hub)
            for _ in range(30):
                pub_hub.send(b'PUB work 1\r\nx\r\n')
            pub_hub.flush()
            self.expect(watcher, 30)
            counts = [len(w_l1.flush()), len(w_l2.flush())]
            self.assertEqual(counts, [10, 20])
            self.expect(w_hub, 0)

    def test_wisp_two_leaves_communicate_through_hub_without_echo(self):
        with tempfile.TemporaryDirectory() as folder:
            leaf_port = free_port()
            hub = WispNode(folder, 'hub', leaf_port=leaf_port)
            leaf1 = WispNode(folder, 'leaf1', leafnodes=dict(remotes=[dict(url=f'127.0.0.1:{leaf_port}')]))
            leaf2 = WispNode(folder, 'leaf2', leafnodes=dict(remotes=[dict(url=f'127.0.0.1:{leaf_port}')]))
            for n in (hub, leaf1, leaf2):
                self.stack.callback(n.close)
                n.start()
            hub.wait_leafnodes(2)
            leaf1.wait_leafnodes(1)
            leaf2.wait_leafnodes(1)

            c1 = self.peer(leaf1)
            c2 = self.peer(leaf2)
            c1.send(b'SUB shared 1\r\nSUB reply.1 2\r\n')
            c2.send(b'SUB shared 1\r\n')
            c1.flush()
            c2.flush()
            self.settle(c1, c2)

            c1.send(b'PUB shared reply.1 4\r\nping\r\n')
            # c1 receives once locally (echo=true), never echoed back via hub.
            self.assertEqual(c1.flush(), [([b'MSG', b'shared', b'1', b'reply.1', b'4'], b'ping')])
            self.assertEqual(self.expect(c2, 1), [([b'MSG', b'shared', b'1', b'reply.1', b'4'], b'ping')])
            self.expect(c1, 0)

            c2.send(b'PUB reply.1 4\r\npong\r\n')
            c2.flush()
            self.assertEqual(self.expect(c1, 1), [([b'MSG', b'reply.1', b'2', b'4'], b'pong')])

    def test_wisp_leaf_reconnects_after_hub_restart(self):
        with tempfile.TemporaryDirectory() as folder:
            leaf_port = free_port()
            hub = WispNode(folder, 'hub', leaf_port=leaf_port)
            leaf = WispNode(
                folder,
                'leaf',
                leafnodes=dict(remotes=[dict(urls=[f'nats-leaf://127.0.0.1:{leaf_port}'])]),
            )
            self.stack.callback(hub.close)
            self.stack.callback(leaf.close)
            hub.start()
            leaf.start()
            hub.wait_leafnodes(1)
            leaf.wait_leafnodes(1)

            on_leaf = self.peer(leaf)
            on_leaf.send(b'SUB durable 1\r\n')
            on_leaf.flush()
            self.settle(on_leaf)

            hub.stop()
            leaf.wait_leafnodes(0)

            hub.start()
            hub.wait_leafnodes(1)
            leaf.wait_leafnodes(1)

            on_hub = self.peer(hub)
            self.settle(on_hub)
            on_hub.send(b'PUB durable 5\r\nagain\r\n')
            on_hub.flush()
            self.assertEqual(self.expect(on_leaf, 1), [([b'MSG', b'durable', b'1', b'5'], b'again')])

    def test_wisp_leaf_auth_and_account_binding(self):
        with tempfile.TemporaryDirectory() as folder:
            leaf_port = free_port()
            hub_sec = dict(users=[
                dict(user='ca', password='pa', account='ACC_A'),
                dict(user='cb', password='pb', account='ACC_B'),
            ])
            leaf_sec = dict(users=[
                dict(user='lx', password='px', account='LOCAL_X'),
                dict(user='ly', password='py', account='LOCAL_Y'),
            ])
            hub = WispNode(
                folder,
                'hub',
                security=hub_sec,
                leafnodes=dict(
                    host='127.0.0.1',
                    port=leaf_port,
                    authorization=dict(users=[
                        dict(user='leaf_a', password='secret_a', account='ACC_A'),
                    ]),
                ),
            )
            good_leaf = WispNode(
                folder,
                'good_leaf',
                security=leaf_sec,
                leafnodes=dict(remotes=[dict(
                    urls=[f'nats-leaf://leaf_a:secret_a@127.0.0.1:{leaf_port}'],
                    account='LOCAL_X',
                )]),
            )
            bad_leaf = WispNode(
                folder,
                'bad_leaf',
                leafnodes=dict(remotes=[dict(
                    urls=[f'nats-leaf://leaf_a:wrong@127.0.0.1:{leaf_port}'],
                )]),
            )
            for n in (hub, good_leaf, bad_leaf):
                self.stack.callback(n.close)
                n.start()
            hub.wait_leafnodes(1)
            good_leaf.wait_leafnodes(1)
            time.sleep(.4)
            self.assertEqual(bad_leaf.leafnodes(), 0)
            self.assertEqual(hub.leafnodes(), 1)
            self.assertIn('Authorization Violation', hub.logs() + bad_leaf.logs())

            ca = self.peer(hub, **{'user': 'ca', 'pass': 'pa'})
            cb = self.peer(hub, **{'user': 'cb', 'pass': 'pb'})
            lx = self.peer(good_leaf, **{'user': 'lx', 'pass': 'px'})
            ly = self.peer(good_leaf, **{'user': 'ly', 'pass': 'py'})
            ca.send(b'SUB orders 1\r\n')
            cb.send(b'SUB orders 1\r\n')
            lx.send(b'SUB updates 1\r\n')
            ly.send(b'SUB updates 1\r\n')
            for p in (ca, cb, lx, ly):
                p.flush()
            self.settle(ca, cb, lx, ly)

            # LOCAL_X <-> ACC_A works; LOCAL_Y and ACC_B remain isolated.
            lx.send(b'PUB orders 2\r\nok\r\n')
            ly.send(b'PUB orders 4\r\nnope\r\n')
            lx.flush()
            ly.flush()
            self.assertEqual(self.expect(ca, 1), [([b'MSG', b'orders', b'1', b'2'], b'ok')])
            self.expect(cb, 0)

            ca.send(b'PUB updates 3\r\nyes\r\n')
            cb.send(b'PUB updates 2\r\nno\r\n')
            ca.flush()
            cb.flush()
            self.assertEqual(self.expect(lx, 1), [([b'MSG', b'updates', b'1', b'3'], b'yes')])
            self.expect(ly, 0)

    def test_wisp_leaf_loop_detection(self):
        with tempfile.TemporaryDirectory() as folder:
            p1, p2 = free_port(), free_port()
            a = WispNode(
                folder,
                'a',
                leafnodes=dict(host='127.0.0.1', port=p1, remotes=[dict(url=f'nats-leaf://127.0.0.1:{p2}')]),
            )
            b = WispNode(
                folder,
                'b',
                leafnodes=dict(host='127.0.0.1', port=p2, remotes=[dict(url=f'nats-leaf://127.0.0.1:{p1}')]),
            )
            self.stack.callback(a.close)
            self.stack.callback(b.close)
            a.start()
            b.start()
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                if 'Loop detected' in (a.logs() + b.logs()):
                    break
                time.sleep(.05)
            self.assertIn('Loop detected', a.logs() + b.logs())
            a.wait_leafnodes(0)
            b.wait_leafnodes(0)

    def test_wisp_cluster_and_leaf_no_loops_or_duplicates(self):
        with tempfile.TemporaryDirectory() as folder:
            r1, r2, l1 = free_port(), free_port(), free_port()
            hub1 = WispNode(
                folder,
                'hub1',
                cluster=dict(name='hubs', host='127.0.0.1', port=r1),
                leafnodes=dict(host='127.0.0.1', port=l1),
            )
            hub2 = WispNode(
                folder,
                'hub2',
                cluster=dict(name='hubs', host='127.0.0.1', port=r2, routes=[f'nats-route://127.0.0.1:{r1}']),
            )
            leaf = WispNode(
                folder,
                'leaf',
                leafnodes=dict(remotes=[dict(url=f'nats-leaf://127.0.0.1:{l1}')]),
            )
            for n in (hub1, hub2, leaf):
                self.stack.callback(n.close)
                n.start()
            hub1.wait_routes(1)
            hub2.wait_routes(1)
            hub1.wait_leafnodes(1)
            leaf.wait_leafnodes(1)

            c_h1 = self.peer(hub1)
            c_h2 = self.peer(hub2)
            c_leaf = self.peer(leaf)
            for c in (c_h1, c_h2, c_leaf):
                c.send(b'SUB fan 1\r\n')
                c.flush()
            c_h2.send(b'SUB jobs workers 2\r\n')
            c_leaf.send(b'SUB jobs workers 2\r\n')
            c_h2.flush()
            c_leaf.flush()
            self.settle(c_h1, c_h2, c_leaf)

            # Publish on hub2 -> reaches hub1, hub2, leaf exactly once each.
            c_h2.send(b'PUB fan 4\r\nfrom\r\n')
            self.assertEqual(c_h2.flush(), [([b'MSG', b'fan', b'1', b'4'], b'from')])
            for c in (c_h1, c_leaf):
                self.assertEqual(self.expect(c, 1), [([b'MSG', b'fan', b'1', b'4'], b'from')])
            for c in (c_h1, c_h2, c_leaf):
                self.expect(c, 0)

            # Publish on leaf -> reaches hub1, hub2, leaf exactly once each.
            c_leaf.send(b'PUB fan 4\r\nedge\r\n')
            self.assertEqual(c_leaf.flush(), [([b'MSG', b'fan', b'1', b'4'], b'edge')])
            for c in (c_h1, c_h2):
                self.assertEqual(self.expect(c, 1), [([b'MSG', b'fan', b'1', b'4'], b'edge')])
            for c in (c_h1, c_h2, c_leaf):
                self.expect(c, 0)

            # Queue group: hub1 prefers cluster route (hub2) over leaf.
            for _ in range(6):
                c_h1.send(b'PUB jobs 1\r\nj\r\n')
            c_h1.flush()
            self.expect(c_h2, 6)
            self.expect(c_leaf, 0)

            # Once hub2 unsubscribes, publish on hub2 traverses route -> hub1 -> leaf.
            c_h2.send(b'UNSUB 2\r\n')
            c_h2.flush()
            self.settle(c_h2)
            for _ in range(4):
                c_h2.send(b'PUB jobs 1\r\nk\r\n')
            c_h2.flush()
            self.expect(c_leaf, 4)
            self.expect(c_h2, 0)

    @unittest.skipUnless(NATS_SERVER, 'requires nats-server')
    def test_wisp_leaf_to_nats_hub(self):
        with tempfile.TemporaryDirectory() as folder:
            h_port, h_http, h_leaf = free_port(), free_port(), free_port()
            hub = NatsServerNode(
                folder,
                'nats_hub',
                f"""
server_name: nats_hub
listen: 127.0.0.1:{h_port}
http: 127.0.0.1:{h_http}
leafnodes {{
  listen: 127.0.0.1:{h_leaf}
}}
""",
                port=h_port,
                http=h_http,
                leaf_port=h_leaf,
            )
            leaf = WispNode(
                folder,
                'wisp_leaf',
                leafnodes=dict(remotes=[dict(urls=[f'nats-leaf://127.0.0.1:{h_leaf}'])]),
            )
            self.stack.callback(hub.close)
            self.stack.callback(leaf.close)
            hub.start()
            leaf.start()
            hub.wait_leafnodes(1)
            leaf.wait_leafnodes(1)

            on_hub = self.peer(hub, headers=True, no_responders=True)
            on_leaf = self.peer(leaf, headers=True, no_responders=True)
            on_hub.send(b'SUB to.hub 1\r\nSUB q.both grp 2\r\nSUB svc 3\r\n')
            on_leaf.send(b'SUB to.leaf 1\r\nSUB q.both grp 2\r\nSUB inbox 3\r\n')
            on_hub.flush()
            on_leaf.flush()
            self.settle(on_hub, on_leaf)

            hdr = b'NATS/1.0\r\nX: 42\r\n\r\n'
            on_leaf.send(b'PUB to.hub 2\r\nhi\r\n')
            on_leaf.send(f'HPUB to.hub {len(hdr)} {len(hdr)+2}\r\n'.encode() + hdr + b'hi\r\n')
            on_leaf.flush()
            self.assertEqual(self.expect(on_hub, 2), [
                ([b'MSG', b'to.hub', b'1', b'2'], b'hi'),
                ([b'HMSG', b'to.hub', b'1', str(len(hdr)).encode(), str(len(hdr)+2).encode()], hdr + b'hi'),
            ])

            on_hub.send(b'PUB to.leaf 2\r\nyo\r\n')
            on_hub.send(f'HPUB to.leaf {len(hdr)} {len(hdr)+2}\r\n'.encode() + hdr + b'yo\r\n')
            on_hub.flush()
            self.assertEqual(self.expect(on_leaf, 2), [
                ([b'MSG', b'to.leaf', b'1', b'2'], b'yo'),
                ([b'HMSG', b'to.leaf', b'1', str(len(hdr)).encode(), str(len(hdr)+2).encode()], hdr + b'yo'),
            ])

            # Request/reply + no-responders after withdrawal.
            on_leaf.send(b'PUB svc inbox 3\r\nask\r\n')
            on_leaf.flush()
            (parts, body), = self.expect(on_hub, 1)
            self.assertEqual(parts, [b'MSG', b'svc', b'3', b'inbox', b'3'])
            self.assertEqual(body, b'ask')
            on_hub.send(b'PUB inbox 3\r\nans\r\n')
            on_hub.flush()
            self.assertEqual(self.expect(on_leaf, 1), [([b'MSG', b'inbox', b'3', b'3'], b'ans')])

            on_hub.send(b'UNSUB 3\r\n')
            on_hub.flush()
            self.settle(on_leaf)
            on_leaf.send(b'PUB svc inbox 0\r\n\r\n')
            frames = self.expect(on_leaf, 1)
            self.assertEqual(frames[0][0][:3], [b'HMSG', b'inbox', b'3'])
            self.assertIn(b'503', frames[0][1])

            # Queue group local preference on both sides, then fallback.
            for _ in range(5):
                on_leaf.send(b'PUB q.both 1\r\na\r\n')
            self.assertEqual(len(on_leaf.flush()), 5)
            self.expect(on_hub, 0)

            on_leaf.send(b'UNSUB 2\r\n')
            on_leaf.flush()
            self.settle(on_leaf)
            for _ in range(5):
                on_leaf.send(b'PUB q.both 1\r\nb\r\n')
            on_leaf.flush()
            self.expect(on_hub, 5)
            self.expect(on_leaf, 0)

            # Hub restart -> Wisp leaf reconnects and resyncs interest.
            hub.stop()
            leaf.wait_leafnodes(0)
            hub.start()
            hub.wait_leafnodes(1)
            leaf.wait_leafnodes(1)
            on_hub2 = self.peer(hub)
            self.settle(on_hub2)
            on_hub2.send(b'PUB to.leaf 5\r\nback!\r\n')
            on_hub2.flush()
            self.assertEqual(self.expect(on_leaf, 1), [([b'MSG', b'to.leaf', b'1', b'5'], b'back!')])

    @unittest.skipUnless(NATS_SERVER, 'requires nats-server')
    def test_wisp_leaf_to_nats_hub_with_auth_and_account_binding(self):
        with tempfile.TemporaryDirectory() as folder:
            h_port, h_http, h_leaf = free_port(), free_port(), free_port()
            hub = NatsServerNode(
                folder,
                'nats_auth_hub',
                f"""
server_name: nats_auth_hub
listen: 127.0.0.1:{h_port}
http: 127.0.0.1:{h_http}
accounts {{
  ACC1 {{ users = [ {{ user: "u1", password: "p1" }} ] }}
  ACC2 {{ users = [ {{ user: "u2", password: "p2" }} ] }}
}}
leafnodes {{
  listen: 127.0.0.1:{h_leaf}
  authorization {{
    users = [ {{ user: "leaf1", password: "lp1", account: "ACC1" }} ]
  }}
}}
""",
                port=h_port,
                http=h_http,
                leaf_port=h_leaf,
            )
            leaf = WispNode(
                folder,
                'wisp_edge',
                security=dict(users=[dict(user='edge', password='ep', account='EDGE')]),
                leafnodes=dict(remotes=[dict(
                    urls=[f'nats-leaf://leaf1:lp1@127.0.0.1:{h_leaf}'],
                    account='EDGE',
                )]),
            )
            self.stack.callback(hub.close)
            self.stack.callback(leaf.close)
            hub.start()
            leaf.start()
            hub.wait_leafnodes(1)
            leaf.wait_leafnodes(1)

            c1 = self.peer(hub, **{'user': 'u1', 'pass': 'p1'})
            c2 = self.peer(hub, **{'user': 'u2', 'pass': 'p2'})
            ce = self.peer(leaf, **{'user': 'edge', 'pass': 'ep'})
            c1.send(b'SUB from.edge 1\r\n')
            c2.send(b'SUB from.edge 1\r\n')
            ce.send(b'SUB from.hub 1\r\n')
            for p in (c1, c2, ce):
                p.flush()
            self.settle(c1, c2, ce)

            ce.send(b'PUB from.edge 2\r\nok\r\n')
            ce.flush()
            self.assertEqual(self.expect(c1, 1), [([b'MSG', b'from.edge', b'1', b'2'], b'ok')])
            self.expect(c2, 0)

            c1.send(b'PUB from.hub 3\r\nyes\r\n')
            c2.send(b'PUB from.hub 2\r\nno\r\n')
            c1.flush()
            c2.flush()
            self.assertEqual(self.expect(ce, 1), [([b'MSG', b'from.hub', b'1', b'3'], b'yes')])

    @unittest.skipUnless(NATS_SERVER, 'requires nats-server')
    def test_nats_leaf_to_wisp_hub(self):
        with tempfile.TemporaryDirectory() as folder:
            h_leaf = free_port()
            l_port, l_http = free_port(), free_port()
            hub = WispNode(folder, 'wisp_hub', leaf_port=h_leaf)
            leaf = NatsServerNode(
                folder,
                'nats_leaf',
                f"""
server_name: nats_leaf
listen: 127.0.0.1:{l_port}
http: 127.0.0.1:{l_http}
leafnodes {{
  reconnect: "1s"
  remotes = [ {{ url: "nats-leaf://127.0.0.1:{h_leaf}" }} ]
}}
""",
                port=l_port,
                http=l_http,
            )
            self.stack.callback(hub.close)
            self.stack.callback(leaf.close)
            hub.start()
            leaf.start()
            hub.wait_leafnodes(1)
            leaf.wait_leafnodes(1)

            on_hub = self.peer(hub, headers=True, no_responders=True)
            on_leaf = self.peer(leaf, headers=True, no_responders=True)
            on_hub.send(b'SUB to.hub 1\r\nSUB q.both grp 2\r\nSUB inbox 3\r\n')
            on_leaf.send(b'SUB to.leaf 1\r\nSUB q.both grp 2\r\nSUB svc 3\r\n')
            on_hub.flush()
            on_leaf.flush()
            self.settle(on_hub, on_leaf)

            hdr = b'NATS/1.0\r\nH: 1\r\n\r\n'
            on_hub.send(b'PUB to.leaf 2\r\nhi\r\n')
            on_hub.send(f'HPUB to.leaf {len(hdr)} {len(hdr)+2}\r\n'.encode() + hdr + b'hi\r\n')
            on_hub.flush()
            self.assertEqual(self.expect(on_leaf, 2), [
                ([b'MSG', b'to.leaf', b'1', b'2'], b'hi'),
                ([b'HMSG', b'to.leaf', b'1', str(len(hdr)).encode(), str(len(hdr)+2).encode()], hdr + b'hi'),
            ])

            on_leaf.send(b'PUB to.hub 2\r\nyo\r\n')
            on_leaf.send(f'HPUB to.hub {len(hdr)} {len(hdr)+2}\r\n'.encode() + hdr + b'yo\r\n')
            on_leaf.flush()
            self.assertEqual(self.expect(on_hub, 2), [
                ([b'MSG', b'to.hub', b'1', b'2'], b'yo'),
                ([b'HMSG', b'to.hub', b'1', str(len(hdr)).encode(), str(len(hdr)+2).encode()], hdr + b'yo'),
            ])

            # Request/reply + no-responders from hub to nats-server leaf.
            on_hub.send(b'PUB svc inbox 3\r\nreq\r\n')
            on_hub.flush()
            (parts, body), = self.expect(on_leaf, 1)
            self.assertEqual(parts, [b'MSG', b'svc', b'3', b'inbox', b'3'])
            self.assertEqual(body, b'req')
            on_leaf.send(b'PUB inbox 3\r\nrep\r\n')
            on_leaf.flush()
            self.assertEqual(self.expect(on_hub, 1), [([b'MSG', b'inbox', b'3', b'3'], b'rep')])

            on_leaf.send(b'UNSUB 3\r\n')
            on_leaf.flush()
            self.settle(on_hub)
            on_hub.send(b'PUB svc inbox 0\r\n\r\n')
            frames = self.expect(on_hub, 1)
            self.assertEqual(frames[0][0][:3], [b'HMSG', b'inbox', b'3'])
            self.assertIn(b'503', frames[0][1])

            # Queue group preference on hub then fallback to nats-server leaf.
            for _ in range(5):
                on_hub.send(b'PUB q.both 1\r\na\r\n')
            self.assertEqual(len(on_hub.flush()), 5)
            self.expect(on_leaf, 0)

            on_hub.send(b'UNSUB 2\r\n')
            on_hub.flush()
            self.settle(on_hub)
            for _ in range(5):
                on_hub.send(b'PUB q.both 1\r\nb\r\n')
            on_hub.flush()
            self.expect(on_leaf, 5)
            self.expect(on_hub, 0)

            # Wisp hub restart -> nats-server leaf reconnects and resyncs.
            hub.stop()
            leaf.wait_leafnodes(0)
            hub.start()
            hub.wait_leafnodes(1)
            leaf.wait_leafnodes(1)
            on_hub2 = self.peer(hub)
            self.settle(on_hub2)
            on_hub2.send(b'PUB to.leaf 4\r\nback\r\n')
            on_hub2.flush()
            self.assertEqual(self.expect(on_leaf, 1), [([b'MSG', b'to.leaf', b'1', b'4'], b'back')])
            self.assertNotIn('Incorrect Port', leaf.logs())

    @unittest.skipUnless(NATS_SERVER, 'requires nats-server')
    def test_nats_leaf_to_wisp_hub_with_auth_and_account_binding(self):
        with tempfile.TemporaryDirectory() as folder:
            h_leaf = free_port()
            l_port, l_http = free_port(), free_port()
            hub = WispNode(
                folder,
                'wisp_auth_hub',
                security=dict(users=[
                    dict(user='u1', password='p1', account='ACC1'),
                    dict(user='u2', password='p2', account='ACC2'),
                ]),
                leafnodes=dict(
                    host='127.0.0.1',
                    port=h_leaf,
                    authorization=dict(users=[
                        dict(user='natsleaf', password='secret', account='ACC1'),
                    ]),
                ),
            )
            leaf = NatsServerNode(
                folder,
                'nats_auth_leaf',
                f"""
server_name: nats_auth_leaf
listen: 127.0.0.1:{l_port}
http: 127.0.0.1:{l_http}
leafnodes {{
  remotes = [ {{ url: "nats-leaf://natsleaf:secret@127.0.0.1:{h_leaf}" }} ]
}}
""",
                port=l_port,
                http=l_http,
            )
            self.stack.callback(hub.close)
            self.stack.callback(leaf.close)
            hub.start()
            leaf.start()
            hub.wait_leafnodes(1)
            leaf.wait_leafnodes(1)

            c1 = self.peer(hub, **{'user': 'u1', 'pass': 'p1'})
            c2 = self.peer(hub, **{'user': 'u2', 'pass': 'p2'})
            cl = self.peer(leaf)
            c1.send(b'SUB from.leaf 1\r\n')
            c2.send(b'SUB from.leaf 1\r\n')
            cl.send(b'SUB from.hub 1\r\n')
            for p in (c1, c2, cl):
                p.flush()
            self.settle(c1, c2, cl)

            cl.send(b'PUB from.leaf 2\r\nok\r\n')
            cl.flush()
            self.assertEqual(self.expect(c1, 1), [([b'MSG', b'from.leaf', b'1', b'2'], b'ok')])
            self.expect(c2, 0)

            c1.send(b'PUB from.hub 3\r\nyes\r\n')
            c2.send(b'PUB from.hub 2\r\nno\r\n')
            c1.flush()
            c2.flush()
            self.assertEqual(self.expect(cl, 1), [([b'MSG', b'from.hub', b'1', b'3'], b'yes')])

    @unittest.skipUnless(NATS_SERVER, 'requires nats-server')
    def test_mixed_nats_hub_cluster_with_wisp_leaf(self):
        with tempfile.TemporaryDirectory() as folder:
            p1, h1, r1, l1 = free_port(), free_port(), free_port(), free_port()
            p2, h2, r2 = free_port(), free_port(), free_port()
            nh1 = NatsServerNode(
                folder,
                'nh1',
                f"""
server_name: nh1
listen: 127.0.0.1:{p1}
http: 127.0.0.1:{h1}
cluster {{ name: hubs; listen: 127.0.0.1:{r1} }}
leafnodes {{ listen: 127.0.0.1:{l1} }}
""",
                port=p1,
                http=h1,
                leaf_port=l1,
            )
            nh2 = NatsServerNode(
                folder,
                'nh2',
                f"""
server_name: nh2
listen: 127.0.0.1:{p2}
http: 127.0.0.1:{h2}
cluster {{ name: hubs; listen: 127.0.0.1:{r2}; routes = ["nats-route://127.0.0.1:{r1}"] }}
""",
                port=p2,
                http=h2,
            )
            leaf = WispNode(
                folder,
                'wisp_leaf',
                leafnodes=dict(remotes=[dict(urls=[f'nats-leaf://127.0.0.1:{l1}'])]),
            )
            for n in (nh1, nh2, leaf):
                self.stack.callback(n.close)
                n.start()
            nh1.wait_leafnodes(1)
            leaf.wait_leafnodes(1)
            time.sleep(.3)

            c_h2 = self.peer(nh2)
            c_leaf = self.peer(leaf)
            c_h2.send(b'SUB to.nh2 1\r\n')
            c_leaf.send(b'SUB to.leaf 1\r\n')
            c_h2.flush()
            c_leaf.flush()
            self.settle(c_h2, c_leaf)

            c_h2.send(b'PUB to.leaf 5\r\nhello\r\n')
            c_h2.flush()
            self.assertEqual(self.expect(c_leaf, 1), [([b'MSG', b'to.leaf', b'1', b'5'], b'hello')])
            self.expect(c_leaf, 0)

            c_leaf.send(b'PUB to.nh2 5\r\nworld\r\n')
            c_leaf.flush()
            self.assertEqual(self.expect(c_h2, 1), [([b'MSG', b'to.nh2', b'1', b'5'], b'world')])
            self.expect(c_h2, 0)


class LeafTlsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cert_dir = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.cert_dir.cleanup)
        cls.root = Path(cls.cert_dir.name)
        run = init_ca(cls.root)
        issue_cert(cls.root, run, 'hub', 'serverAuth', cn='hub')
        issue_cert(cls.root, run, 'hub-revoked', 'serverAuth', cn='hub-revoked')
        issue_cert(cls.root, run, 'hub-wrong-host', 'serverAuth', cn='other.example', san='DNS:other.example')
        issue_cert(cls.root, run, 'hub-dns-only', 'serverAuth', cn='localhost', san='DNS:localhost')
        issue_cert(cls.root, run, 'leaf1', 'clientAuth', cn='leaf1')
        issue_cert(cls.root, run, 'leaf2', 'clientAuth', cn='leaf2')
        issue_cert(cls.root, run, 'nats-hub', 'serverAuth,clientAuth', cn='nats-hub')
        issue_cert(cls.root, run, 'nats-leaf', 'serverAuth,clientAuth', cn='nats-leaf')
        # A second certificate for hub with a fresh serial, for SIGHUP rotation tests.
        run('ca', '-batch', '-config', 'ca.cnf', '-in', 'hub.csr',
            '-out', 'hub-rotated.pem', '-extfile', 'hub.ext')
        run('ca', '-batch', '-config', 'ca.cnf', '-gencrl', '-out', 'empty.crl')
        run('ca', '-batch', '-config', 'ca.cnf', '-revoke', 'leaf1.pem')
        run('ca', '-batch', '-config', 'ca.cnf', '-gencrl', '-out', 'revoke-leaf1.crl')
        run('ca', '-batch', '-config', 'ca.cnf', '-revoke', 'hub-revoked.pem')
        run('ca', '-batch', '-config', 'ca.cnf', '-gencrl', '-out', 'revoke-hub.crl')
        # Self-signed untrusted peer cert with valid SANs so rejection is due to CA trust.
        run('req', '-x509', '-newkey', 'ec', '-pkeyopt', 'ec_paramgen_curve:P-256', '-nodes',
            '-keyout', 'rogue.key', '-out', 'rogue.pem', '-subj', '/CN=rogue',
            '-days', '2', '-addext', 'subjectAltName=DNS:localhost,IP:127.0.0.1')

    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)

    def peer(self, node, **options):
        p = Peer(node.port, **options)
        self.stack.callback(p.close)
        p.flush()
        return p

    def settle(self, *peers):
        time.sleep(.12)
        for p in peers:
            p.flush()

    def expect(self, peer, count, timeout=3):
        frames, deadline = [], time.monotonic() + timeout
        while len(frames) < count and time.monotonic() < deadline:
            frames.extend(peer.flush())
            if len(frames) < count:
                time.sleep(.01)
        if count == 0:
            time.sleep(.1)
            frames.extend(peer.flush())
        self.assertEqual(len(frames), count, frames)
        return frames

    def hub_tls(self, name='hub', **extra):
        cfg = dict(
            cert=str(self.root / f'{name}.pem'),
            key=str(self.root / f'{name}.key'),
            timeout_ms=1000,
        )
        cfg.update(extra)
        return cfg

    def remote_tls(self, client_cert=None, **extra):
        cfg = dict(
            ca=str(self.root / 'ca.pem'),
            timeout_ms=1000,
        )
        if client_cert is not None:
            cfg['cert'] = str(self.root / f'{client_cert}.pem')
            cfg['key'] = str(self.root / f'{client_cert}.key')
        cfg.update(extra)
        return cfg

    def leaf_probe_info(self, leaf_port, *, client_cert=None, handshake_first=False, hostname='127.0.0.1'):
        ctx = ssl.create_default_context(cafile=str(self.root / 'ca.pem'))
        if client_cert is not None:
            ctx.load_cert_chain(self.root / f'{client_cert}.pem', self.root / f'{client_cert}.key')
        raw = socket.create_connection(('127.0.0.1', leaf_port), timeout=3)
        if handshake_first:
            with ctx.wrap_socket(raw, server_hostname=hostname) as tls_sock:
                cert_der = tls_sock.getpeercert(binary_form=True)
                line = tls_sock.makefile('rb').readline()
                self.assertTrue(line.startswith(b'INFO '), line)
                return json.loads(line[5:]), cert_der
        f = raw.makefile('rb')
        line = f.readline()
        self.assertTrue(line.startswith(b'INFO '), line)
        info = json.loads(line[5:])
        f.close()
        with ctx.wrap_socket(raw, server_hostname=hostname) as tls_sock:
            cert_der = tls_sock.getpeercert(binary_form=True)
            return info, cert_der

    def test_wisp_hub_and_leaf_tls_info_upgrade_handshake_first_and_env(self):
        # 1. Default INFO-then-upgrade with tls:// and nats-leaf+tls:// URLs.
        with tempfile.TemporaryDirectory() as folder:
            leaf_port = free_port()
            hub = WispNode(
                folder,
                'hub',
                leafnodes=dict(host='127.0.0.1', port=leaf_port, tls=self.hub_tls()),
            )
            leaf_a = WispNode(
                folder,
                'leaf_a',
                leafnodes=dict(remotes=[dict(
                    url=f'tls://127.0.0.1:{leaf_port}',
                    tls=self.remote_tls(),
                )]),
            )
            leaf_b = WispNode(
                folder,
                'leaf_b',
                leafnodes=dict(remotes=[dict(
                    urls=[f'nats-leaf+tls://127.0.0.1:{leaf_port}'],
                    tls=self.remote_tls(),
                )]),
            )
            for n in (hub, leaf_a, leaf_b):
                self.stack.callback(n.close)
                n.start()
            hub.wait_leafnodes(2)
            leaf_a.wait_leafnodes(1)
            leaf_b.wait_leafnodes(1)

            info, _ = self.leaf_probe_info(leaf_port)
            self.assertTrue(info['tls_required'])
            self.assertFalse(info['tls_verify'])

            # Plaintext CONNECT after INFO is rejected by the TLS hub.
            with socket.create_connection(('127.0.0.1', leaf_port), timeout=2) as raw:
                f = raw.makefile('rb')
                self.assertTrue(json.loads(f.readline()[5:])['tls_required'])
                raw.sendall(b'CONNECT {"version":"0.1.0","server_id":"P","protocol":2}\r\nPING\r\n')
                raw.settimeout(1.5)
                try:
                    self.assertNotIn(b'PONG', f.read())
                except ConnectionResetError:
                    pass
                f.close()

            on_hub = self.peer(hub, headers=True)
            on_a = self.peer(leaf_a, headers=True)
            on_b = self.peer(leaf_b, headers=True)
            on_hub.send(b'SUB tls.events.* 1\r\n')
            on_a.send(b'SUB tls.reply 1\r\n')
            on_b.send(b'SUB tls.events.* 1\r\n')
            for p in (on_hub, on_a, on_b):
                p.flush()
            self.settle(on_hub, on_a, on_b)

            hdr = b'NATS/1.0\r\nEnc: leaf-tls\r\n\r\n'
            on_a.send(f'HPUB tls.events.1 tls.reply {len(hdr)} {len(hdr)+2}\r\n'.encode() + hdr + b'ok\r\n')
            on_a.flush()
            for sub in (on_hub, on_b):
                frames = self.expect(sub, 1)
                self.assertEqual(frames[0][1], hdr + b'ok')
            on_hub.send(b'PUB tls.reply 3\r\nack\r\n')
            on_hub.flush()
            self.assertEqual(self.expect(on_a, 1), [([b'MSG', b'tls.reply', b'1', b'3'], b'ack')])

        # 2. handshake_first: true configured via WISP_LEAFNODES_TLS_* env vars on hub.
        with tempfile.TemporaryDirectory() as folder:
            leaf_port = free_port()
            hub = WispNode(
                folder,
                'hub_hf',
                extra_env=dict(
                    WISP_LEAFNODES_HOST='127.0.0.1',
                    WISP_LEAFNODES_PORT=str(leaf_port),
                    WISP_LEAFNODES_TLS_CERT=str(self.root / 'hub.pem'),
                    WISP_LEAFNODES_TLS_KEY=str(self.root / 'hub.key'),
                    WISP_LEAFNODES_TLS_HANDSHAKE_FIRST='true',
                    WISP_LEAFNODES_TLS_TIMEOUT_MS='1000',
                ),
            )
            leaf = WispNode(
                folder,
                'leaf_hf',
                leafnodes=dict(remotes=[dict(
                    url=f'nats-leaf://127.0.0.1:{leaf_port}',
                    tls=self.remote_tls(handshake_first=True),
                )]),
            )
            for n in (hub, leaf):
                self.stack.callback(n.close)
                n.start()
            hub.wait_leafnodes(1)
            leaf.wait_leafnodes(1)

            # Plaintext probe receives no plaintext INFO before TLS handshake.
            with socket.create_connection(('127.0.0.1', leaf_port), timeout=2) as raw:
                raw.settimeout(0.3)
                with self.assertRaises(TimeoutError):
                    raw.recv(64)
            info, _ = self.leaf_probe_info(leaf_port, handshake_first=True)
            self.assertTrue(info['tls_required'])

            on_hub = self.peer(hub)
            on_leaf = self.peer(leaf)
            on_leaf.send(b'SUB hf.msg 1\r\n')
            on_leaf.flush()
            self.settle(on_hub, on_leaf)
            on_hub.send(b'PUB hf.msg 2\r\nhi\r\n')
            on_hub.flush()
            self.assertEqual(self.expect(on_leaf, 1), [([b'MSG', b'hf.msg', b'1', b'2'], b'hi')])

    def test_wisp_leaf_mtls_and_untrusted_client_cert_rejected(self):
        with tempfile.TemporaryDirectory() as folder:
            leaf_port = free_port()
            hub = WispNode(
                folder,
                'hub',
                leafnodes=dict(
                    host='127.0.0.1',
                    port=leaf_port,
                    tls=self.hub_tls(ca=str(self.root / 'ca.pem'), verify=True),
                ),
            )
            good = WispNode(
                folder,
                'good',
                leafnodes=dict(remotes=[dict(
                    url=f'tls://127.0.0.1:{leaf_port}',
                    tls=self.remote_tls(client_cert='leaf2'),
                )]),
            )
            no_cert = WispNode(
                folder,
                'no_cert',
                leafnodes=dict(remotes=[dict(
                    url=f'tls://127.0.0.1:{leaf_port}',
                    tls=self.remote_tls(client_cert=None),
                )]),
            )
            rogue = WispNode(
                folder,
                'rogue',
                leafnodes=dict(remotes=[dict(
                    url=f'tls://127.0.0.1:{leaf_port}',
                    tls=self.remote_tls(client_cert='rogue'),
                )]),
            )
            for n in (hub, good, no_cert, rogue):
                self.stack.callback(n.close)
                n.start()
            hub.wait_leafnodes(1)
            good.wait_leafnodes(1)
            wait_sample(hub.http, 'wisp_tls_handshake_errors_total', 2)
            time.sleep(0.3)
            self.assertEqual(hub.leafnodes(), 1)
            self.assertEqual(no_cert.leafnodes(), 0)
            self.assertEqual(rogue.leafnodes(), 0)

            info, _ = self.leaf_probe_info(leaf_port, client_cert='leaf2')
            self.assertTrue(info['tls_required'])
            self.assertTrue(info['tls_verify'])

            on_hub = self.peer(hub)
            on_good = self.peer(good)
            on_hub.send(b'SUB mtls.ok 1\r\n')
            on_hub.flush()
            self.settle(on_hub, on_good)
            on_good.send(b'PUB mtls.ok 2\r\nok\r\n')
            on_good.flush()
            self.assertEqual(self.expect(on_hub, 1), [([b'MSG', b'mtls.ok', b'1', b'2'], b'ok')])

    def test_wisp_leaf_hub_hostname_mismatch_and_downgrade_rejected(self):
        # 1. Hub cert SAN does not match dialed IP/hostname -> rejected.
        with tempfile.TemporaryDirectory() as folder:
            leaf_port = free_port()
            hub = WispNode(
                folder,
                'hub_wrong_host',
                leafnodes=dict(
                    host='127.0.0.1',
                    port=leaf_port,
                    tls=self.hub_tls('hub-wrong-host'),
                ),
            )
            leaf = WispNode(
                folder,
                'leaf',
                leafnodes=dict(remotes=[dict(
                    url=f'tls://127.0.0.1:{leaf_port}',
                    tls=self.remote_tls(),
                )]),
            )
            for n in (hub, leaf):
                self.stack.callback(n.close)
                n.start()
            wait_sample(leaf.http, 'wisp_tls_handshake_errors_total', 1)
            time.sleep(0.3)
            self.assertEqual(hub.leafnodes(), 0)
            self.assertEqual(leaf.leafnodes(), 0)
            # Explicit insecure=true connects and logs a warning.
            insecure_leaf = WispNode(
                folder,
                'insecure_leaf',
                leafnodes=dict(remotes=[dict(
                    url=f'tls://127.0.0.1:{leaf_port}',
                    tls=dict(insecure=True, timeout_ms=1000),
                )]),
            )
            self.stack.callback(insecure_leaf.close)
            insecure_leaf.start()
            hub.wait_leafnodes(1)
            insecure_leaf.wait_leafnodes(1)
            self.assertIn('insecure=true', insecure_leaf.logs())

        # 2. Hub cert with DNS:localhost only -> IP 127.0.0.1 fails, DNS localhost succeeds.
        with tempfile.TemporaryDirectory() as folder:
            leaf_port = free_port()
            hub = WispNode(
                folder,
                'hub_dns',
                leafnodes=dict(
                    host='127.0.0.1',
                    port=leaf_port,
                    tls=self.hub_tls('hub-dns-only'),
                ),
            )
            leaf_ip = WispNode(
                folder,
                'leaf_ip',
                leafnodes=dict(remotes=[dict(
                    url=f'tls://127.0.0.1:{leaf_port}',
                    tls=self.remote_tls(),
                )]),
            )
            leaf_dns = WispNode(
                folder,
                'leaf_dns',
                leafnodes=dict(remotes=[dict(
                    url=f'tls://localhost:{leaf_port}',
                    tls=self.remote_tls(),
                )]),
            )
            for n in (hub, leaf_ip, leaf_dns):
                self.stack.callback(n.close)
                n.start()
            hub.wait_leafnodes(1)
            leaf_dns.wait_leafnodes(1)
            wait_sample(leaf_ip.http, 'wisp_tls_handshake_errors_total', 1)
            self.assertEqual(leaf_ip.leafnodes(), 0)

        # 3. TLS remote refuses silent downgrade to plaintext hub, and plaintext leaf rejects TLS hub.
        with tempfile.TemporaryDirectory() as folder:
            plain_port, tls_port = free_port(), free_port()
            plain_hub = WispNode(folder, 'plain_hub', leaf_port=plain_port)
            tls_hub = WispNode(
                folder,
                'tls_hub',
                leafnodes=dict(host='127.0.0.1', port=tls_port, tls=self.hub_tls()),
            )
            tls_leaf = WispNode(
                folder,
                'tls_leaf',
                leafnodes=dict(remotes=[dict(
                    url=f'tls://127.0.0.1:{plain_port}',
                    tls=self.remote_tls(),
                )]),
            )
            plain_leaf = WispNode(
                folder,
                'plain_leaf',
                leafnodes=dict(remotes=[dict(url=f'nats-leaf://127.0.0.1:{tls_port}')]),
            )
            for n in (plain_hub, tls_hub, tls_leaf, plain_leaf):
                self.stack.callback(n.close)
                n.start()
            wait_sample(tls_leaf.http, 'wisp_tls_handshake_errors_total', 1)
            time.sleep(0.4)
            self.assertEqual(plain_hub.leafnodes(), 0)
            self.assertEqual(tls_leaf.leafnodes(), 0)
            self.assertEqual(tls_hub.leafnodes(), 0)
            self.assertEqual(plain_leaf.leafnodes(), 0)
            self.assertIn('Remote hub does not require TLS', tls_leaf.logs())
            self.assertIn('Remote hub requires TLS', plain_leaf.logs())

    def test_wisp_leaf_crl_revocation_and_sighup_rotation(self):
        # 1. Hub cert rotation keeps existing leaf up; CRL reload disconnects and rejects revoked leaf.
        with tempfile.TemporaryDirectory() as folder:
            leaf_port = free_port()
            hub = WispNode(
                folder,
                'hub',
                leafnodes=dict(
                    host='127.0.0.1',
                    port=leaf_port,
                    tls=self.hub_tls(
                        ca=str(self.root / 'ca.pem'),
                        verify=True,
                        crl=[str(self.root / 'empty.crl')],
                    ),
                ),
            )
            leaf = WispNode(
                folder,
                'leaf',
                leafnodes=dict(remotes=[dict(
                    url=f'tls://127.0.0.1:{leaf_port}',
                    tls=self.remote_tls(client_cert='leaf1', crl=[str(self.root / 'empty.crl')]),
                )]),
            )
            for n in (hub, leaf):
                self.stack.callback(n.close)
                n.start()
            hub.wait_leafnodes(1)
            leaf.wait_leafnodes(1)

            _, orig_cert = self.leaf_probe_info(leaf_port, client_cert='leaf2')

            # Rotate hub's leaf cert via SIGHUP: existing leaf stays connected, new handshakes see rotated cert.
            hub.settings['leafnodes']['tls']['cert'] = str(self.root / 'hub-rotated.pem')
            replace(hub.path, json.dumps(hub.settings))
            hub.process.send_signal(signal.SIGHUP)
            wait_sample(hub.http, 'wisp_reload_success_total', 1)

            _, rotated_cert = self.leaf_probe_info(leaf_port, client_cert='leaf2')
            self.assertNotEqual(rotated_cert, orig_cert)
            self.assertEqual(hub.leafnodes(), 1)
            self.assertNotIn('Leafnode disconnected', hub.logs())

            # Verify existing leaf connection still carries messages after cert rotation.
            on_hub = self.peer(hub)
            on_leaf = self.peer(leaf)
            on_hub.send(b'SUB post.rotate 1\r\n')
            on_hub.flush()
            self.settle(on_hub, on_leaf)
            on_leaf.send(b'PUB post.rotate 2\r\nok\r\n')
            on_leaf.flush()
            self.assertEqual(self.expect(on_hub, 1), [([b'MSG', b'post.rotate', b'1', b'2'], b'ok')])

            # Mismatched key fails reload atomically and preserves the leaf connection.
            hub.settings['leafnodes']['tls']['key'] = str(self.root / 'leaf2.key')
            replace(hub.path, json.dumps(hub.settings))
            hub.process.send_signal(signal.SIGHUP)
            wait_sample(hub.http, 'wisp_reload_failure_total', 1)
            self.assertEqual(hub.leafnodes(), 1)

            # Updating hub CRL to revoke leaf1 disconnects leaf1 and rejects its reconnects.
            hub.settings['leafnodes']['tls']['key'] = str(self.root / 'hub.key')
            hub.settings['leafnodes']['tls']['crl'] = [str(self.root / 'revoke-leaf1.crl')]
            replace(hub.path, json.dumps(hub.settings))
            hub.process.send_signal(signal.SIGHUP)
            wait_sample(hub.http, 'wisp_reload_success_total', 2)
            hub.wait_leafnodes(0)
            leaf.wait_leafnodes(0)
            wait_sample(hub.http, 'wisp_tls_handshake_errors_total', 1)
            self.assertEqual(hub.leafnodes(), 0)

        # 2. Leaf-side CRL reload revoking the hub certificate drops the link and rejects reconnect.
        with tempfile.TemporaryDirectory() as folder:
            leaf_port = free_port()
            hub = WispNode(
                folder,
                'hub_rev',
                leafnodes=dict(
                    host='127.0.0.1',
                    port=leaf_port,
                    tls=self.hub_tls('hub-revoked'),
                ),
            )
            leaf = WispNode(
                folder,
                'leaf_rev',
                leafnodes=dict(remotes=[dict(
                    url=f'tls://127.0.0.1:{leaf_port}',
                    tls=self.remote_tls(crl=[str(self.root / 'empty.crl')]),
                )]),
            )
            for n in (hub, leaf):
                self.stack.callback(n.close)
                n.start()
            hub.wait_leafnodes(1)
            leaf.wait_leafnodes(1)

            leaf.settings['leafnodes']['remotes'][0]['tls']['crl'] = [str(self.root / 'revoke-hub.crl')]
            replace(leaf.path, json.dumps(leaf.settings))
            leaf.process.send_signal(signal.SIGHUP)
            wait_sample(leaf.http, 'wisp_reload_success_total', 1)
            leaf.wait_leafnodes(0)
            hub.wait_leafnodes(0)
            wait_sample(leaf.http, 'wisp_tls_handshake_errors_total', 1)
            self.assertEqual(leaf.leafnodes(), 0)

    @unittest.skipUnless(NATS_SERVER, 'requires nats-server')
    def test_nats_server_leaf_tls_interop_both_directions(self):
        # Direction 1: Wisp leaf -> nats-server v2.14.6 hub over mTLS (INFO-then-upgrade).
        with tempfile.TemporaryDirectory() as folder:
            h_port, h_http, h_leaf = free_port(), free_port(), free_port()
            hub = NatsServerNode(
                folder,
                'nats_tls_hub',
                f"""
server_name: nats_tls_hub
listen: 127.0.0.1:{h_port}
http: 127.0.0.1:{h_http}
leafnodes {{
  listen: 127.0.0.1:{h_leaf}
  tls {{
    cert_file: "{self.root / 'nats-hub.pem'}"
    key_file: "{self.root / 'nats-hub.key'}"
    ca_file: "{self.root / 'ca.pem'}"
    verify: true
  }}
}}
""",
                port=h_port,
                http=h_http,
                leaf_port=h_leaf,
            )
            leaf = WispNode(
                folder,
                'wisp_tls_leaf',
                leafnodes=dict(remotes=[dict(
                    urls=[f'tls://127.0.0.1:{h_leaf}'],
                    tls=self.remote_tls(client_cert='leaf2'),
                )]),
            )
            self.stack.callback(hub.close)
            self.stack.callback(leaf.close)
            hub.start()
            leaf.start()
            hub.wait_leafnodes(1)
            leaf.wait_leafnodes(1)

            on_hub = self.peer(hub, headers=True)
            on_leaf = self.peer(leaf, headers=True)
            on_hub.send(b'SUB to.nats 1\r\n')
            on_leaf.send(b'SUB to.wisp 1\r\n')
            on_hub.flush()
            on_leaf.flush()
            self.settle(on_hub, on_leaf)

            hdr = b'NATS/1.0\r\nTls: 1\r\n\r\n'
            on_leaf.send(f'HPUB to.nats {len(hdr)} {len(hdr)+2}\r\n'.encode() + hdr + b'hi\r\n')
            on_leaf.flush()
            self.assertEqual(self.expect(on_hub, 1)[0][1], hdr + b'hi')

            on_hub.send(f'HPUB to.wisp {len(hdr)} {len(hdr)+2}\r\n'.encode() + hdr + b'yo\r\n')
            on_hub.flush()
            self.assertEqual(self.expect(on_leaf, 1)[0][1], hdr + b'yo')

        # Direction 2: nats-server v2.14.6 leaf -> Wisp hub over mTLS (INFO-then-upgrade).
        with tempfile.TemporaryDirectory() as folder:
            h_leaf = free_port()
            l_port, l_http = free_port(), free_port()
            hub = WispNode(
                folder,
                'wisp_tls_hub',
                leafnodes=dict(
                    host='127.0.0.1',
                    port=h_leaf,
                    tls=self.hub_tls(ca=str(self.root / 'ca.pem'), verify=True),
                ),
            )
            leaf = NatsServerNode(
                folder,
                'nats_tls_leaf',
                f"""
server_name: nats_tls_leaf
listen: 127.0.0.1:{l_port}
http: 127.0.0.1:{l_http}
leafnodes {{
  reconnect: "1s"
  remotes = [
    {{
      url: "tls://127.0.0.1:{h_leaf}"
      tls {{
        cert_file: "{self.root / 'nats-leaf.pem'}"
        key_file: "{self.root / 'nats-leaf.key'}"
        ca_file: "{self.root / 'ca.pem'}"
      }}
    }}
  ]
}}
""",
                port=l_port,
                http=l_http,
            )
            self.stack.callback(hub.close)
            self.stack.callback(leaf.close)
            hub.start()
            leaf.start()
            hub.wait_leafnodes(1)
            leaf.wait_leafnodes(1)

            on_hub = self.peer(hub, headers=True)
            on_leaf = self.peer(leaf, headers=True)
            on_hub.send(b'SUB from.nats 1\r\n')
            on_leaf.send(b'SUB from.wisp 1\r\n')
            on_hub.flush()
            on_leaf.flush()
            self.settle(on_hub, on_leaf)

            on_hub.send(b'PUB from.wisp 4\r\nping\r\n')
            on_hub.flush()
            self.assertEqual(self.expect(on_leaf, 1), [([b'MSG', b'from.wisp', b'1', b'4'], b'ping')])

            on_leaf.send(b'PUB from.nats 4\r\npong\r\n')
            on_leaf.flush()
            self.assertEqual(self.expect(on_hub, 1), [([b'MSG', b'from.nats', b'1', b'4'], b'pong')])
            self.assertNotIn('Incorrect Port', leaf.logs())

        # Direction 3: handshake_first interop in both directions with nats-server v2.14.6.
        with tempfile.TemporaryDirectory() as folder:
            h_port, h_http, h_leaf = free_port(), free_port(), free_port()
            hub = NatsServerNode(
                folder,
                'nats_hf_hub',
                f"""
server_name: nats_hf_hub
listen: 127.0.0.1:{h_port}
http: 127.0.0.1:{h_http}
leafnodes {{
  listen: 127.0.0.1:{h_leaf}
  tls {{
    cert_file: "{self.root / 'nats-hub.pem'}"
    key_file: "{self.root / 'nats-hub.key'}"
    handshake_first: true
  }}
}}
""",
                port=h_port,
                http=h_http,
                leaf_port=h_leaf,
            )
            leaf = WispNode(
                folder,
                'wisp_hf_leaf',
                leafnodes=dict(remotes=[dict(
                    url=f'tls://127.0.0.1:{h_leaf}',
                    tls=self.remote_tls(handshake_first=True),
                )]),
            )
            self.stack.callback(hub.close)
            self.stack.callback(leaf.close)
            hub.start()
            leaf.start()
            hub.wait_leafnodes(1)
            leaf.wait_leafnodes(1)

        with tempfile.TemporaryDirectory() as folder:
            h_leaf = free_port()
            l_port, l_http = free_port(), free_port()
            hub = WispNode(
                folder,
                'wisp_hf_hub',
                leafnodes=dict(
                    host='127.0.0.1',
                    port=h_leaf,
                    tls=self.hub_tls(handshake_first=True),
                ),
            )
            leaf = NatsServerNode(
                folder,
                'nats_hf_leaf',
                f"""
server_name: nats_hf_leaf
listen: 127.0.0.1:{l_port}
http: 127.0.0.1:{l_http}
leafnodes {{
  reconnect: "1s"
  remotes = [
    {{
      url: "tls://127.0.0.1:{h_leaf}"
      tls {{
        ca_file: "{self.root / 'ca.pem'}"
        handshake_first: true
      }}
    }}
  ]
}}
""",
                port=l_port,
                http=l_http,
            )
            self.stack.callback(hub.close)
            self.stack.callback(leaf.close)
            hub.start()
            leaf.start()
            hub.wait_leafnodes(1)
            leaf.wait_leafnodes(1)


if __name__ == '__main__':
    unittest.main()
