#!/usr/bin/env python3
"""Integration tests for nats-server-compatible monitoring endpoints."""
import contextlib
import json
import os
import re
import shutil
import subprocess
import tempfile
import time
import unittest
from cluster_integration import cluster as wisp_cluster
from compatibility_integration import Peer
from leafnode_integration import NatsServerNode, WispNode
from monitoring_integration import free_port, get
from operations_integration import configured

NATS_SERVER = os.environ.get('NATS_SERVER') or shutil.which('nats-server') or (
    '/tmp/wisp-bench-tools/nats-server' if os.path.exists('/tmp/wisp-bench-tools/nats-server') else None)

RFC3339_RE = re.compile(r'^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$')
DURATION_RE = re.compile(r'^(?:\d+d)?(?:\d+h)?(?:\d+m)?\d+s$')


def get_json(port, path):
    status, headers, body = get(port, path)
    assert status == 200, (path, status, body)
    assert headers.get('Content-Type') == 'application/json', (path, headers)
    return json.loads(body)


def wait_json(port, path, check, timeout=2.0, message='condition not met'):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = get_json(port, path)
        if check(last):
            return last
        time.sleep(0.01)
    raise AssertionError(f'{message} (last={last!r})')


class NatsMonitoringTests(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)

    def start_standalone(self, config=None, **env):
        _, _, _, port, http = self.stack.enter_context(configured(config=config, **env))
        return port, http

    def peer(self, port, **options):
        p = Peer(port, **options)
        self.stack.callback(p.close)
        p.flush()
        return p

    def test_varz_fields_and_traffic_counters(self):
        port, http = self.start_standalone(
            WISP_MAX_CONNECTIONS=1234,
            WISP_MAX_PAYLOAD=2048,
            WISP_MAX_PENDING_BYTES=4194304,
            WISP_PING_INTERVAL_MS=30000,
            WISP_PING_MAX=3,
            WISP_WRITE_DEADLINE_MS=5000,
        )
        v0 = get_json(http, '/varz')
        self.assertEqual(v0['server_name'], 'Wisp')
        self.assertEqual(v0['proto'], 1)
        self.assertEqual(v0['port'], port)
        self.assertEqual(v0['http_host'], '127.0.0.1')
        self.assertEqual(v0['http_port'], http)
        self.assertEqual(v0['max_connections'], 1234)
        self.assertEqual(v0['max_payload'], 2048)
        self.assertEqual(v0['max_pending'], 4194304)
        self.assertEqual(v0['ping_interval'], 30_000 * 1_000_000)
        self.assertEqual(v0['ping_max'], 3)
        self.assertEqual(v0['write_deadline'], 5_000 * 1_000_000)
        self.assertRegex(v0['start'], RFC3339_RE)
        self.assertRegex(v0['now'], RFC3339_RE)
        self.assertRegex(v0['config_load_time'], RFC3339_RE)
        self.assertRegex(v0['uptime'], DURATION_RE)
        self.assertGreaterEqual(v0['cores'], 1)
        self.assertGreaterEqual(v0['cpu'], 0.0)
        if os.path.exists('/proc/self/status'):
            self.assertGreater(v0['mem'], 0)
        self.assertEqual(v0['http_req_stats']['/varz'], 1)

        sub = self.peer(port, name='sub-client')
        pub = self.peer(port, name='pub-client')
        sub.send(b'SUB events.test 1\r\n')
        sub.flush()
        for _ in range(5):
            pub.send(b'PUB events.test 5\r\nhello\r\n')
        pub.flush()
        self.assertEqual(len(sub.flush()), 5)
        pub.close()

        v1 = wait_json(
            http,
            '/varz',
            lambda d: d['connections'] == 1,
            message='expected connections to drop to 1',
        )
        self.assertEqual(v1['total_connections'], 2)
        self.assertEqual(v1['subscriptions'], 1)
        self.assertEqual(v1['in_msgs'], 5)
        self.assertEqual(v1['in_bytes'], 25)
        self.assertEqual(v1['in_client_msgs'], 5)
        self.assertEqual(v1['in_client_bytes'], 25)
        self.assertEqual(v1['out_msgs'], 5)
        self.assertEqual(v1['out_bytes'], 25)
        self.assertEqual(v1['out_client_msgs'], 5)
        self.assertEqual(v1['out_client_bytes'], 25)
        self.assertEqual(v1['routes'], 0)
        self.assertEqual(v1['remotes'], 0)
        self.assertEqual(v1['leafnodes'], 0)
        self.assertGreaterEqual(v1['http_req_stats']['/varz'], 2)

    def test_connz_paging_sorting_subs_cid_and_closed_state(self):
        port, http = self.start_standalone()

        c1 = self.peer(port, name='first', lang='python', version='1.0')
        c1.send(b'SUB a 1\r\n')
        c1.flush()
        time.sleep(0.05)

        c2 = self.peer(port, name='second', lang='python', version='2.0')
        c2.send(b'SUB a 1\r\nSUB b q1 2\r\nSUB c 3\r\nUNSUB 3 5\r\n')
        c2.flush()
        time.sleep(0.05)

        c3 = self.peer(port, name='third', lang='python', version='3.0')
        c3.send(b'SUB a 1\r\nSUB b 2\r\n')
        c3.flush()

        # Traffic:
        # c2 publishes 2x 10B to 'a' (c1, c2, c3 each receive 2x 10B = 20B)
        # c3 publishes 1x 2B to 'b' (c2 queue q1 + c3 receive 1x 2B = 2B)
        c2.send(b'PUB a 10\r\n0123456789\r\nPUB a 10\r\n0123456789\r\n')
        self.assertEqual(len(c2.flush()), 2)
        c3.send(b'PUB b 2\r\nhi\r\n')
        self.assertEqual(len(c3.flush()), 3)
        self.assertEqual(len(c1.flush()), 2)
        self.assertEqual(len(c2.flush()), 1)

        # Establish clear last_activity ordering: second (oldest), third, first (newest).
        time.sleep(0.03)
        c2.flush()
        time.sleep(0.03)
        c3.flush()
        time.sleep(0.03)
        c1.flush()

        # Default /connz
        cz = get_json(http, '/connz')
        self.assertEqual(cz['num_connections'], 3)
        self.assertEqual(cz['total'], 3)
        self.assertEqual(cz['offset'], 0)
        self.assertEqual(cz['limit'], 1024)
        self.assertEqual([c['name'] for c in cz['connections']], ['first', 'second', 'third'])
        for c in cz['connections']:
            self.assertEqual(c['kind'], 'Client')
            self.assertEqual(c['type'], 'nats')
            self.assertEqual(c['ip'], '127.0.0.1')
            self.assertGreater(c['port'], 0)
            self.assertRegex(c['start'], RFC3339_RE)
            self.assertRegex(c['last_activity'], RFC3339_RE)
            self.assertRegex(c['uptime'], DURATION_RE)
            self.assertRegex(c['idle'], DURATION_RE)
            self.assertNotIn('subscriptions_list', c)
            self.assertNotIn('subscriptions_list_detail', c)
            self.assertNotIn('account', c)
            self.assertNotIn('authorized_user', c)

        # Sorting checks matching nats-server v2.14.6 directions
        expected_orders = {
            'cid': ['first', 'second', 'third'],
            'start': ['first', 'second', 'third'],
            'uptime': ['third', 'second', 'first'],
            'subs': ['second', 'third', 'first'],
            'msgs_from': ['second', 'third', 'first'],
            'bytes_from': ['second', 'third', 'first'],
            'msgs_to': ['second', 'third', 'first'],
            'bytes_to': ['second', 'third', 'first'],
            'last': ['first', 'third', 'second'],
            'idle': ['second', 'third', 'first'],
        }
        for sort_key, expected in expected_orders.items():
            data = get_json(http, f'/connz?sort={sort_key}')
            self.assertEqual([c['name'] for c in data['connections']], expected, f'sort={sort_key}')
        # pending sort returns valid 200
        self.assertEqual(get_json(http, '/connz?sort=pending')['num_connections'], 3)

        # Invalid sort / state return 400
        self.assertEqual(get(http, '/connz?sort=bogus')[0], 400)
        self.assertEqual(get(http, '/connz?state=bogus')[0], 400)

        # Paging
        page = get_json(http, '/connz?sort=cid&offset=1&limit=1')
        self.assertEqual(page['total'], 3)
        self.assertEqual(page['num_connections'], 1)
        self.assertEqual(page['offset'], 1)
        self.assertEqual(page['limit'], 1)
        self.assertEqual(page['connections'][0]['name'], 'second')

        past_end = get_json(http, '/connz?offset=10&limit=5')
        self.assertEqual(past_end['total'], 3)
        self.assertEqual(past_end['num_connections'], 0)
        self.assertEqual(past_end['connections'], [])

        # subs=1 and subs=detail
        with_subs = get_json(http, '/connz?subs=1')
        c2_info = next(c for c in with_subs['connections'] if c['name'] == 'second')
        self.assertEqual(sorted(c2_info['subscriptions_list']), ['a', 'b', 'c'])

        with_detail = get_json(http, '/connz?subs=detail')
        c2_detail = next(c for c in with_detail['connections'] if c['name'] == 'second')
        by_sid = {s['sid']: s for s in c2_detail['subscriptions_list_detail']}
        self.assertEqual(by_sid['1']['subject'], 'a')
        self.assertEqual(by_sid['1']['msgs'], 2)
        self.assertEqual(by_sid['2']['qgroup'], 'q1')
        self.assertEqual(by_sid['2']['msgs'], 1)
        self.assertEqual(by_sid['3']['max'], 5)
        self.assertEqual(by_sid['3']['cid'], c2_detail['cid'])

        # cid filter
        target_cid = c2_detail['cid']
        by_cid = get_json(http, f'/connz?cid={target_cid}')
        self.assertEqual(by_cid['num_connections'], 1)
        self.assertEqual(by_cid['connections'][0]['cid'], target_cid)
        missing_cid = get_json(http, '/connz?cid=999999')
        self.assertEqual(missing_cid['num_connections'], 0)
        self.assertEqual(missing_cid['connections'], [])

        # Closed connection ring buffer
        c2.close()
        closed = wait_json(
            http,
            '/connz?state=closed',
            lambda d: d['num_connections'] == 1,
            message='expected closed connection in ring buffer',
        )
        closed_c2 = closed['connections'][0]
        self.assertEqual(closed_c2['cid'], target_cid)
        self.assertEqual(closed_c2['name'], 'second')
        self.assertEqual(closed_c2['reason'], 'Client Closed')
        self.assertRegex(closed_c2['stop'], RFC3339_RE)
        self.assertEqual(closed_c2['in_msgs'], 2)
        self.assertEqual(closed_c2['in_bytes'], 20)
        self.assertEqual(closed_c2['out_msgs'], 3)
        self.assertEqual(closed_c2['out_bytes'], 22)

        all_conns = get_json(http, '/connz?state=all')
        self.assertEqual(all_conns['num_connections'], 3)
        self.assertEqual(all_conns['total'], 3)
        open_conns = get_json(http, '/connz?state=open')
        self.assertEqual(open_conns['num_connections'], 2)

    def test_connz_auth_and_accountz_never_expose_credentials(self):
        secret_pw1 = 'ultra-secret-pass-alice-991'
        secret_pw2 = 'ultra-secret-pass-bob-992'
        security = json.dumps({
            'users': [
                {'user': 'alice', 'password': secret_pw1, 'account': 'ACC1'},
                {'user': 'bob', 'password': secret_pw2, 'account': 'ACC2'},
            ]
        })
        _, _, _, port, http = self.stack.enter_context(
            configured({'security_config': 'sec.json'}, files={'sec.json': security})
        )
        alice = self.peer(port, user='alice', **{'pass': secret_pw1}, name='alice-conn')
        alice.send(b'SUB orders.new 1\r\n')
        alice.flush()

        # Without auth=1: omit user and account
        no_auth = get_json(http, '/connz')
        self.assertEqual(no_auth['num_connections'], 1)
        self.assertNotIn('authorized_user', no_auth['connections'][0])
        self.assertNotIn('account', no_auth['connections'][0])

        # With auth=1: show username and account, never password
        with_auth = get_json(http, '/connz?auth=1')
        self.assertEqual(with_auth['connections'][0]['authorized_user'], 'alice')
        self.assertEqual(with_auth['connections'][0]['account'], 'ACC1')

        # /accountz list and detail
        accz = get_json(http, '/accountz')
        self.assertEqual(sorted(accz['accounts']), ['$G', 'ACC1', 'ACC2'])
        self.assertNotIn('account_detail', accz)

        acc1 = get_json(http, '/accountz?acc=ACC1')
        detail = acc1['account_detail']
        self.assertEqual(detail['account_name'], 'ACC1')
        self.assertEqual(detail['client_connections'], 1)
        self.assertEqual(detail['subscriptions'], 1)
        self.assertFalse(detail['jetstream_enabled'])
        self.assertEqual(detail['leafnode_connections'], 0)
        self.assertEqual(detail['sublist_stats']['num_subscriptions'], 1)
        self.assertRegex(detail['update_time'], RFC3339_RE)

        # Percent-encoded $G works
        acc_g = get_json(http, '/accountz?acc=%24G')
        self.assertEqual(acc_g['account_detail']['account_name'], '$G')
        self.assertEqual(acc_g['account_detail']['client_connections'], 0)

        # Unknown account returns 400
        self.assertEqual(get(http, '/accountz?acc=UNKNOWN')[0], 400)

        # Ensure secrets never appear in any endpoint body
        for ep in [
            '/varz', '/connz?auth=1&subs=detail', '/connz?state=all&auth=1',
            '/subsz?subs=1', '/routez', '/accountz', '/accountz?acc=ACC1',
            '/leafz', '/gatewayz', '/metrics',
        ]:
            _, _, body = get(http, ep)
            self.assertNotIn(secret_pw1, body, ep)
            self.assertNotIn(secret_pw2, body, ep)

        # Token auth never exposes the token
        secret_token = 'ultra-secret-token-777'
        _, _, _, tport, thttp = self.stack.enter_context(
            configured({'security_config': 'tok.json'}, files={'tok.json': json.dumps({'token': secret_token})})
        )
        self.peer(tport, auth_token=secret_token, name='tok-client')
        t_connz = get_json(thttp, '/connz?auth=1')
        self.assertEqual(t_connz['connections'][0]['account'], '$G')
        self.assertNotIn('authorized_user', t_connz['connections'][0])
        for ep in ['/varz', '/connz?auth=1', '/accountz', '/metrics']:
            _, _, body = get(thttp, ep)
            self.assertNotIn(secret_token, body, ep)

    def test_subsz_filtering_paging_and_test_subject(self):
        port, http = self.start_standalone()
        c = self.peer(port, name='subber')
        c.send(b'SUB foo.bar q1 1\r\nSUB foo.* 2\r\nSUB baz.> 3\r\nSUB other.sub 4\r\n')
        c.flush()
        c.send(b'PUB foo.bar 3\r\nabc\r\n')
        self.assertEqual(len(c.flush()), 2)

        summary = get_json(http, '/subsz')
        self.assertEqual(summary['num_subscriptions'], 4)
        self.assertGreaterEqual(summary['num_inserts'], 4)
        self.assertGreaterEqual(summary['num_matches'], 1)
        self.assertEqual(summary['total'], 0)
        self.assertNotIn('subscriptions_list', summary)

        listed = get_json(http, '/subsz?subs=1')
        self.assertEqual(listed['total'], 4)
        self.assertEqual(len(listed['subscriptions_list']), 4)
        self.assertEqual(listed['subscriptions_list'][0]['account'], '$G')

        tested = get_json(http, '/subsz?subs=1&test=foo.bar')
        self.assertEqual(tested['total'], 2)
        self.assertEqual(sorted(s['subject'] for s in tested['subscriptions_list']), ['foo.*', 'foo.bar'])

        # Paging
        page = get_json(http, '/subsz?subs=1&offset=1&limit=2')
        self.assertEqual(page['total'], 4)
        self.assertEqual(page['offset'], 1)
        self.assertEqual(page['limit'], 2)
        self.assertEqual(len(page['subscriptions_list']), 2)

        # Invalid test subject (contains wildcard) returns 400
        self.assertEqual(get(http, '/subsz?subs=1&test=foo.*')[0], 400)

    def test_routez_in_two_node_cluster(self):
        route_pw = 'cluster-secret-pw-555'
        nodes = self.stack.enter_context(wisp_cluster(2, user='routeuser', password=route_pw))
        n0, n1 = nodes

        sub = self.peer(n1.port, name='remote-sub')
        sub.send(b'SUB cross.topic 1\r\nSUB cross.q workers 2\r\n')
        sub.flush()

        # Wait until n0 learns both remote subscriptions
        rz0 = wait_json(
            n0.http,
            '/routez?subs=1',
            lambda d: d['num_routes'] == 1 and d['routes'][0]['subscriptions'] == 2,
            message='expected n0 routez to report 2 remote subscriptions',
        )
        r0 = rz0['routes'][0]
        self.assertEqual(sorted(r0['subscriptions_list']), ['cross.q', 'cross.topic'])
        self.assertEqual(r0['compression'], 'off')
        self.assertRegex(r0['start'], RFC3339_RE)
        self.assertRegex(r0['last_activity'], RFC3339_RE)

        pub = self.peer(n0.port, name='local-pub')
        for _ in range(3):
            pub.send(b'PUB cross.topic 5\r\nhello\r\n')
        pub.flush()
        # A PONG from n0 does not mean n1 has the messages yet: the route
        # frame can still be in flight, as with nats-server. Wait briefly.
        received = len(sub.flush())
        deadline = time.time() + 2
        while received < 3 and time.time() < deadline:
            time.sleep(0.01)
            received += len(sub.flush())
        self.assertEqual(received, 3)

        rz0_after = wait_json(
            n0.http,
            '/routez?subs=detail',
            lambda d: d['routes'][0]['out_msgs'] >= 3,
            message='expected n0 route out_msgs >= 3',
        )
        self.assertEqual(rz0_after['routes'][0]['out_msgs'], 3)
        self.assertEqual(rz0_after['routes'][0]['out_bytes'], 15)
        self.assertEqual(len(rz0_after['routes'][0]['subscriptions_list_detail']), 2)

        rz1_after = wait_json(
            n1.http,
            '/routez',
            lambda d: d['num_routes'] == 1 and d['routes'][0]['in_msgs'] >= 3,
            message='expected n1 route in_msgs >= 3',
        )
        self.assertEqual(rz1_after['routes'][0]['in_msgs'], 3)
        self.assertEqual(rz1_after['routes'][0]['in_bytes'], 15)

        v0 = get_json(n0.http, '/varz')
        self.assertEqual(v0['routes'], 1)
        self.assertEqual(v0['cluster']['name'], 'test')
        self.assertTrue(v0['connect_urls'])

        # Route credentials must never leak
        for port in (n0.http, n1.http):
            for ep in ('/varz', '/routez?subs=detail'):
                _, _, body = get(port, ep)
                self.assertNotIn(route_pw, body)

    def test_leafz_gatewayz_healthz_params_and_jsonp(self):
        _, http = self.start_standalone()
        leafz = get_json(http, '/leafz')
        self.assertEqual(leafz['leafnodes'], 0)
        self.assertEqual(leafz['leafs'], [])
        self.assertRegex(leafz['now'], RFC3339_RE)

        gwz = get_json(http, '/gatewayz')
        self.assertEqual(gwz['outbound_gateways'], {})
        self.assertEqual(gwz['inbound_gateways'], {})
        self.assertRegex(gwz['now'], RFC3339_RE)

        for path in [
            '/healthz',
            '/healthz?js-enabled-only=true',
            '/healthz?js-enabled-only=false',
            '/healthz?js-server-only=true',
            '/healthz?js-server-only=1',
        ]:
            status, _, body = get(http, path)
            self.assertEqual(status, 200, path)
            self.assertEqual(body, 'ok\n')
        self.assertEqual(get(http, '/healthz?js-enabled-only=invalid')[0], 400)
        self.assertEqual(get(http, '/healthz?js-server-only=invalid')[0], 400)

        status, headers, body = get(http, '/varz?callback=myCb_1')
        self.assertEqual(status, 200)
        self.assertEqual(headers['Content-Type'], 'application/javascript')
        self.assertTrue(body.startswith('myCb_1(') and body.endswith(')'))
        parsed = json.loads(body[len('myCb_1('):-1])
        self.assertEqual(parsed['server_name'], 'Wisp')
        self.assertEqual(get(http, '/varz?callback=evil()')[0], 400)

    @unittest.skipUnless(NATS_SERVER, 'nats-server binary not found')
    def test_top_level_keys_compatible_with_nats_server(self):
        wisp_port, wisp_http = self.start_standalone()
        nats_port, nats_http = free_port(), free_port()
        nats_proc = subprocess.Popen(
            [NATS_SERVER, '-a', '127.0.0.1', '-p', str(nats_port), '-m', str(nats_http)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.stack.callback(lambda: (nats_proc.terminate(), nats_proc.wait(timeout=5)))
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if _http_ok(nats_http, '/healthz'):
                break
            time.sleep(0.01)
        else:
            self.fail('nats-server did not start')

        # Exercise identical traffic on both servers
        for port in (wisp_port, nats_port):
            s1 = self.peer(port, name='keep', lang='py', version='1.0')
            s1.send(b'SUB demo.a q1 1\r\nSUB demo.* 2\r\n')
            s1.flush()
            s2 = self.peer(port, name='gone', lang='py', version='1.0')
            s2.send(b'PUB demo.a 5\r\nhello\r\n')
            s2.flush()
            self.assertEqual(len(s1.flush()), 2)
            s2.close()
        wait_json(
            wisp_http,
            '/connz?state=closed',
            lambda d: d['num_connections'] == 1,
            message='wisp closed conn not recorded',
        )
        wait_json(
            nats_http,
            '/connz?state=closed',
            lambda d: d['num_connections'] == 1,
            message='nats closed conn not recorded',
        )

        endpoints = [
            '/varz',
            '/connz',
            '/connz?subs=1&auth=1',
            '/connz?subs=detail&auth=1',
            '/connz?state=closed',
            '/subsz',
            '/subsz?subs=1',
            '/routez',
            '/accountz',
            '/accountz?acc=%24G',
            '/leafz',
            '/gatewayz',
        ]
        for ep in endpoints:
            w = get_json(wisp_http, ep)
            n = get_json(nats_http, ep)
            w_keys, n_keys = set(w.keys()), set(n.keys())
            # Every top-level key Wisp emits must exist in nats-server v2.14.6.
            self.assertTrue(
                w_keys.issubset(n_keys),
                f'{ep}: unexpected Wisp top-level keys {w_keys - n_keys}',
            )
            # Shared keys must have compatible JSON types (int/float both numeric).
            for k in w_keys & n_keys:
                wt, nt = type(w[k]), type(n[k])
                if wt in (int, float) and nt in (int, float):
                    continue
                self.assertEqual(wt, nt, f'{ep} key {k!r}: wisp={wt} nats={nt}')

        # Also compare nested object keys for connz, subsz, and account_detail.
        w_conn = get_json(wisp_http, '/connz?subs=detail')['connections'][0]
        n_conn = get_json(nats_http, '/connz?subs=detail')['connections'][0]
        self.assertTrue(
            set(w_conn.keys()).issubset(set(n_conn.keys())),
            f'unexpected connz keys: {set(w_conn.keys()) - set(n_conn.keys())}',
        )
        w_subs = {s['sid']: s for s in w_conn['subscriptions_list_detail']}
        n_subs = {s['sid']: s for s in n_conn['subscriptions_list_detail']}
        self.assertEqual(set(w_subs.keys()), set(n_subs.keys()))
        for sid in w_subs:
            self.assertTrue(
                set(w_subs[sid].keys()).issubset(set(n_subs[sid].keys())),
                f'unexpected SubDetail keys for sid {sid}: {set(w_subs[sid].keys()) - set(n_subs[sid].keys())}',
            )
        w_acc = get_json(wisp_http, '/accountz?acc=%24G')['account_detail']
        n_acc = get_json(nats_http, '/accountz?acc=%24G')['account_detail']
        self.assertTrue(
            set(w_acc.keys()).issubset(set(n_acc.keys())),
            f'unexpected account_detail keys: {set(w_acc.keys()) - set(n_acc.keys())}',
        )
        self.assertEqual(
            set(w_acc['sublist_stats'].keys()),
            set(n_acc['sublist_stats'].keys()),
        )

    def test_slow_consumer_reflected_in_varz_and_closed_connz(self):
        port, http = self.start_standalone(
            config={'max_pending_messages': 2, 'write_deadline_ms': 10000}
        )
        slow = self.peer(port, name='slow-sub')
        slow.send(b'SUB flood 1\r\n')
        slow.flush()
        pub = self.peer(port, name='flood-pub')
        for _ in range(50):
            pub.send(b'PUB flood 1024\r\n' + b'x' * 1024 + b'\r\n')
        pub.flush()

        v = wait_json(
            http,
            '/varz',
            lambda d: d['slow_consumers'] >= 1,
            message='expected slow_consumers >= 1',
        )
        self.assertGreaterEqual(v['slow_consumer_stats']['clients'], 1)
        closed = wait_json(
            http,
            '/connz?state=closed',
            lambda d: any(c.get('name') == 'slow-sub' for c in d['connections']),
            message='expected slow-sub in closed connections',
        )
        slow_entry = next(c for c in closed['connections'] if c.get('name') == 'slow-sub')
        self.assertTrue(slow_entry['reason'].startswith('Slow Consumer:'), slow_entry)

    def test_leafz_and_varz_with_wisp_leaf(self):
        leaf_secret = 'leaf-monitor-secret-999'
        with tempfile.TemporaryDirectory() as folder:
            leaf_port = free_port()
            hub = WispNode(
                folder,
                'hub',
                security=dict(users=[dict(user='hc', password='hp', account='HUB_ACC')]),
                leafnodes=dict(
                    host='127.0.0.1',
                    port=leaf_port,
                    authorization=dict(users=[
                        dict(user='edge', password=leaf_secret, account='HUB_ACC'),
                    ]),
                ),
            )
            leaf = WispNode(
                folder,
                'leaf',
                security=dict(users=[dict(user='lc', password='lp', account='LEAF_ACC')]),
                leafnodes=dict(remotes=[dict(
                    url=f'nats-leaf://edge:{leaf_secret}@127.0.0.1:{leaf_port}',
                    account='LEAF_ACC',
                )]),
            )
            self.stack.callback(hub.close)
            self.stack.callback(leaf.close)
            hub.start()
            leaf.start()
            hub.wait_leafnodes(1)
            leaf.wait_leafnodes(1)

            c_hub = self.peer(hub.port, **{'user': 'hc', 'pass': 'hp'})
            c_leaf = self.peer(leaf.port, **{'user': 'lc', 'pass': 'lp'})
            c_hub.send(b'SUB hub.topic 1\r\nSUB hub.q workers 2\r\n')
            c_leaf.send(b'SUB leaf.topic 1\r\n')
            c_hub.flush()
            c_leaf.flush()

            # Wait until subscriptions propagate to both sides.
            hub_lz = wait_json(
                hub.http,
                '/leafz?subs=1',
                lambda d: d['leafnodes'] == 1
                and 'leaf.topic' in (d['leafs'][0].get('subscriptions_list') or []),
                message='expected hub /leafz?subs=1 to report leaf.topic',
            )
            leaf_lz = wait_json(
                leaf.http,
                '/leafz?subs=1',
                lambda d: d['leafnodes'] == 1
                and 'hub.topic' in (d['leafs'][0].get('subscriptions_list') or [])
                and 'hub.q' in (d['leafs'][0].get('subscriptions_list') or []),
                message='expected leaf /leafz?subs=1 to report hub.topic and hub.q',
            )

            # Send bidirectional messages to exercise batched in/out counters.
            for _ in range(3):
                c_leaf.send(b'PUB hub.topic 5\r\nhello\r\n')
            c_leaf.flush()
            self.assertEqual(len(c_hub.flush()), 3)
            for _ in range(2):
                c_hub.send(b'PUB leaf.topic 4\r\npong\r\n')
            c_hub.flush()
            self.assertEqual(len(c_leaf.flush()), 2)

            hub_lz = wait_json(
                hub.http,
                '/leafz?subs=1',
                lambda d: d['leafs'][0]['in_msgs'] == 3 and d['leafs'][0]['out_msgs'] == 2,
                message='expected hub /leafz traffic counters to settle',
            )
            leaf_lz = wait_json(
                leaf.http,
                '/leafz?subs=1',
                lambda d: d['leafs'][0]['in_msgs'] == 2 and d['leafs'][0]['out_msgs'] == 3,
                message='expected leaf /leafz traffic counters to settle',
            )

            hl = hub_lz['leafs'][0]
            self.assertEqual(hl['name'], 'Wisp')
            self.assertFalse(hl['is_spoke'])
            self.assertEqual(hl['account'], 'HUB_ACC')
            self.assertEqual(hl['ip'], '127.0.0.1')
            self.assertGreater(hl['port'], 0)
            self.assertEqual(hl['in_bytes'], 15)
            self.assertEqual(hl['out_bytes'], 8)
            self.assertEqual(hl['subscriptions'], len(hl['subscriptions_list']))
            self.assertEqual(hl['compression'], 'off')
            self.assertNotIn('rtt', hl)

            ll = leaf_lz['leafs'][0]
            self.assertEqual(ll['name'], 'Wisp')
            self.assertTrue(ll['is_spoke'])
            self.assertEqual(ll['account'], 'LEAF_ACC')
            self.assertEqual(ll['ip'], '127.0.0.1')
            self.assertEqual(ll['port'], leaf_port)
            self.assertEqual(ll['in_bytes'], 8)
            self.assertEqual(ll['out_bytes'], 15)
            self.assertEqual(ll['subscriptions'], len(ll['subscriptions_list']))
            self.assertEqual(ll['compression'], 'off')
            self.assertNotIn('rtt', ll)

            # Without subs=1, subscriptions_list is omitted; invalid subs returns 400.
            hub_no_subs = get_json(hub.http, '/leafz')
            self.assertNotIn('subscriptions_list', hub_no_subs['leafs'][0])
            self.assertEqual(get(hub.http, '/leafz?subs=detail')[0], 400)
            self.assertEqual(get(hub.http, '/leafz?subs=bogus')[0], 400)
            self.assertEqual(get_json(hub.http, '/leafz?acc=HUB_ACC')['leafnodes'], 1)
            self.assertEqual(get_json(hub.http, '/leafz?acc=%24G')['leafnodes'], 0)

            # /varz reflects leafnodes count and leaf config without leaking credentials.
            hub_varz = get_json(hub.http, '/varz')
            self.assertEqual(hub_varz['leafnodes'], 1)
            self.assertEqual(hub_varz['leaf']['host'], '127.0.0.1')
            self.assertEqual(hub_varz['leaf']['port'], leaf_port)
            leaf_varz = get_json(leaf.http, '/varz')
            self.assertEqual(leaf_varz['leafnodes'], 1)
            self.assertEqual(leaf_varz['leaf']['remotes'], [
                {'local_account': 'LEAF_ACC', 'urls': [f'127.0.0.1:{leaf_port}']},
            ])

            # /accountz reflects per-account leafnode_connections.
            self.assertEqual(
                get_json(hub.http, '/accountz?acc=HUB_ACC')['account_detail']['leafnode_connections'],
                1,
            )
            self.assertEqual(
                get_json(hub.http, '/accountz?acc=%24G')['account_detail']['leafnode_connections'],
                0,
            )

            for port in (hub.http, leaf.http):
                for ep in ('/varz', '/leafz', '/leafz?subs=1'):
                    _, _, body = get(port, ep)
                    self.assertNotIn(leaf_secret, body, ep)

    @unittest.skipUnless(NATS_SERVER, 'nats-server binary not found')
    def test_leafz_shape_matches_nats_server_with_nats_leaf_attached(self):
        with tempfile.TemporaryDirectory() as folder:
            w_leaf_port = free_port()
            w_hub = WispNode(folder, 'wisp_hub', leaf_port=w_leaf_port)
            nl1_port, nl1_http = free_port(), free_port()
            nats_leaf_for_wisp = NatsServerNode(
                folder,
                'nats_leaf_1',
                f"""
server_name: nats_leaf_1
listen: 127.0.0.1:{nl1_port}
http: 127.0.0.1:{nl1_http}
leafnodes {{
  reconnect: "1s"
  remotes = [ {{ url: "nats-leaf://127.0.0.1:{w_leaf_port}" }} ]
}}
""",
                port=nl1_port,
                http=nl1_http,
            )

            nh_port, nh_http, nh_leaf = free_port(), free_port(), free_port()
            nats_hub = NatsServerNode(
                folder,
                'nats_hub',
                f"""
server_name: nats_hub
listen: 127.0.0.1:{nh_port}
http: 127.0.0.1:{nh_http}
leafnodes {{ listen: 127.0.0.1:{nh_leaf} }}
""",
                port=nh_port,
                http=nh_http,
                leaf_port=nh_leaf,
            )
            nl2_port, nl2_http = free_port(), free_port()
            nats_leaf_for_nats = NatsServerNode(
                folder,
                'nats_leaf_2',
                f"""
server_name: nats_leaf_2
listen: 127.0.0.1:{nl2_port}
http: 127.0.0.1:{nl2_http}
leafnodes {{
  reconnect: "1s"
  remotes = [ {{ url: "nats-leaf://127.0.0.1:{nh_leaf}" }} ]
}}
""",
                port=nl2_port,
                http=nl2_http,
            )

            for node in (w_hub, nats_leaf_for_wisp, nats_hub, nats_leaf_for_nats):
                self.stack.callback(node.close)
                node.start()
            w_hub.wait_leafnodes(1)
            nats_leaf_for_wisp.wait_leafnodes(1)
            nats_hub.wait_leafnodes(1)
            nats_leaf_for_nats.wait_leafnodes(1)

            # Subscribe and exchange one message on both topologies.
            for hub_port, leaf_port_c in ((w_hub.port, nl1_port), (nh_port, nl2_port)):
                ch = self.peer(hub_port)
                cl = self.peer(leaf_port_c)
                ch.send(b'SUB to.hub 1\r\n')
                cl.send(b'SUB to.leaf 1\r\n')
                ch.flush()
                cl.flush()
                time.sleep(0.15)
                cl.send(b'PUB to.hub 5\r\nhello\r\n')
                cl.flush()
                self.assertEqual(len(ch.flush()), 1)
                ch.send(b'PUB to.leaf 5\r\nworld\r\n')
                ch.flush()
                self.assertEqual(len(cl.flush()), 1)

            w_lz = wait_json(
                w_hub.http,
                '/leafz?subs=1',
                lambda d: d['leafnodes'] == 1
                and d['leafs'][0]['in_msgs'] >= 1
                and d['leafs'][0]['out_msgs'] >= 1
                and 'to.leaf' in (d['leafs'][0].get('subscriptions_list') or []),
                message='expected wisp hub /leafz?subs=1 to reflect nats-server leaf',
            )
            n_lz = wait_json(
                nats_hub.http,
                '/leafz?subs=1',
                lambda d: d['leafnodes'] == 1
                and d['leafs'][0]['in_msgs'] >= 1
                and d['leafs'][0]['out_msgs'] >= 1
                and 'to.leaf' in (d['leafs'][0].get('subscriptions_list') or []),
                message='expected nats hub /leafz?subs=1 to reflect nats-server leaf',
            )

            # Top-level and per-leaf keys/types must be a compatible subset of nats-server v2.14.6.
            self.assertEqual(set(w_lz.keys()), set(n_lz.keys()))
            wl, nl = w_lz['leafs'][0], n_lz['leafs'][0]
            self.assertEqual(wl['name'], 'nats_leaf_1')
            self.assertFalse(wl['is_spoke'])
            self.assertEqual(wl['account'], '$G')
            self.assertTrue(
                set(wl.keys()).issubset(set(nl.keys())),
                f'unexpected /leafz entry keys: {set(wl.keys()) - set(nl.keys())}',
            )
            for k in set(wl.keys()) & set(nl.keys()):
                self.assertEqual(type(wl[k]), type(nl[k]), f'/leafz key {k!r}')

            # /varz['leaf'] keys/types must also be a compatible subset of nats-server v2.14.6.
            w_varz = get_json(w_hub.http, '/varz')
            n_varz = get_json(nats_hub.http, '/varz')
            self.assertEqual(w_varz['leafnodes'], 1)
            self.assertEqual(n_varz['leafnodes'], 1)
            self.assertTrue(
                set(w_varz['leaf'].keys()).issubset(set(n_varz['leaf'].keys())),
                f'unexpected /varz.leaf keys: {set(w_varz["leaf"].keys()) - set(n_varz["leaf"].keys())}',
            )
            for k in set(w_varz['leaf'].keys()) & set(n_varz['leaf'].keys()):
                wt, nt = type(w_varz['leaf'][k]), type(n_varz['leaf'][k])
                if wt in (int, float) and nt in (int, float):
                    continue
                self.assertEqual(wt, nt, f'/varz.leaf key {k!r}')


def _http_ok(port, path):
    try:
        return get(port, path)[0] == 200
    except OSError:
        return False


if __name__ == '__main__':
    unittest.main(verbosity=2)
