#!/usr/bin/env python3
"""Real TCP regression tests. Run after cargo build --release.
WISP_BIN selects the executable. Each run starts its own server on a free port.
"""
import json
import concurrent.futures
import os
import pathlib
import socket
import subprocess
import time
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]


class Connection:
    def __init__(self, port, echo=None):
        self.socket = socket.create_connection(('127.0.0.1', port), timeout=5)
        self.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.stream = self.socket.makefile('rb')
        line = self.stream.readline()
        assert line.startswith(b'INFO '), line
        self.info = json.loads(line[5:])
        options = dict(verbose=False, pedantic=False, tls_required=False,
                       lang='python', version='test', protocol=1)
        if echo is not None:
            options['echo'] = echo
        self.send(b'CONNECT ' + json.dumps(options).encode() + b'\r\n')
        self.flush()

    def send(self, data):
        self.socket.sendall(data)

    def sub(self, subject, sid='1', queue=None):
        args = [subject] + ([queue] if queue else []) + [sid]
        self.send(('SUB ' + ' '.join(args) + '\r\n').encode())
        return self.flush()

    def pub(self, subject, payload=b'x'):
        self.send(f'PUB {subject} {len(payload)}\r\n'.encode() + payload + b'\r\n')

    def flush(self):
        self.send(b'PING\r\n')
        messages = []
        while True:
            line = self.stream.readline()
            if not line:
                raise AssertionError('connection closed before PONG')
            if line == b'PONG\r\n':
                return messages
            if line.startswith(b'MSG '):
                parts = line.split()
                data = self.stream.read(int(parts[-1]))
                assert self.stream.read(2) == b'\r\n'
                messages.append((parts[1].decode(), parts[2].decode(), data))
            elif line == b'PING\r\n':
                self.send(b'PONG\r\n')
            elif line != b'+OK\r\n':
                raise AssertionError(line)

    def close(self):
        self.stream.close()
        self.socket.close()


class ProtocolTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with socket.socket() as s:
            s.bind(('127.0.0.1', 0))
            cls.port = s.getsockname()[1]
        cls.process = subprocess.Popen(
            [os.environ.get('WISP_BIN', str(ROOT / 'target/release/wisp'))],
            env={**os.environ, 'WISP_PORT': str(cls.port)},
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            for _ in range(100):
                if cls.process.poll() is not None:
                    raise RuntimeError('server exited during startup')
                try:
                    with socket.create_connection(('127.0.0.1', cls.port), timeout=.1):
                        return
                except OSError:
                    time.sleep(.02)
            raise RuntimeError('server did not start')
        except BaseException:
            cls.process.terminate()
            cls.process.wait(timeout=5)
            raise

    @classmethod
    def tearDownClass(cls):
        cls.process.terminate()
        cls.process.wait(timeout=5)

    def setUp(self):
        self.subject = f'test.{time.monotonic_ns()}'
        self.connections = []

    def tearDown(self):
        for c in self.connections:
            c.close()

    def connect(self, **kwargs):
        c = Connection(self.port, **kwargs)
        self.connections.append(c)
        return c

    def test_echo_defaults_true_and_false_does_not_suppress_pong(self):
        c = self.connect()
        c.sub(self.subject)
        c.pub(self.subject)
        self.assertEqual(len(c.flush()), 1)
        quiet = self.connect(echo=False)
        quiet.sub(self.subject)
        quiet.pub(self.subject)
        self.assertEqual(quiet.flush(), [])
        self.assertEqual(len(c.flush()), 1)
        self.assertTrue(c.info['headers'])
        self.assertEqual(c.info['port'], self.port)

    def test_queue_groups_and_overlapping_sids(self):
        a, b, p = self.connect(), self.connect(), self.connect()
        a.sub(self.subject, '1', 'workers')
        b.sub(self.subject, '1', 'workers')
        a.sub(self.subject, '2')
        a.sub(self.subject + '.>', '3')
        a.sub(self.subject, '4')
        for _ in range(20):
            p.pub(self.subject)
        p.flush()
        am, bm = a.flush(), b.flush()
        self.assertEqual(sum(m[1] == '1' for m in am + bm), 20)
        self.assertEqual(sum(m[1] == '2' for m in am), 20)
        self.assertEqual(sum(m[1] == '4' for m in am), 20)
        self.assertFalse(any(m[1] == '3' for m in am))
        a.send(b'UNSUB 2\r\n')
        a.flush()
        p.pub(self.subject)
        p.flush()
        self.assertEqual(sum(m[1] == '4' for m in a.flush()), 1)

    def test_auto_unsubscribe_is_a_total_including_prior_deliveries(self):
        a, p = self.connect(), self.connect()
        a.sub(self.subject)
        for _ in range(3):
            p.pub(self.subject)
        p.flush()
        self.assertEqual(len(a.flush()), 3)
        a.send(b'UNSUB 1 5\r\n')
        a.flush()
        for _ in range(10):
            p.pub(self.subject)
        p.flush()
        self.assertEqual(len(a.flush()), 2)
        a.sub(self.subject, '2')
        p.pub(self.subject)
        p.flush()
        self.assertEqual(len(a.flush()), 1)
        a.send(b'UNSUB 2 1\r\n')
        a.flush()
        p.pub(self.subject)
        p.flush()
        self.assertEqual(a.flush(), [])

    def test_fragmentation_binary_payloads_and_shared_buffer_lifetimes(self):
        a, p = self.connect(), self.connect()
        a.sub(self.subject)
        payloads = [bytes(range(256)) * (i % 32) + str(i).encode() for i in range(256)]
        payloads += [b'', bytes(range(256)) * 4096]
        for data in payloads:
            frame = f'PUB {self.subject} {len(data)}\r\n'.encode() + data + b'\r\n'
            p.send(frame[:2])
            p.send(frame[2:17])
            p.send(frame[17:])
        p.flush()
        self.assertEqual([m[2] for m in a.flush()], payloads)

    def test_empty_cache_and_repeated_subscription_churn(self):
        a, p = self.connect(), self.connect()
        for i in range(50):
            p.pub(self.subject)
            p.flush()
            a.sub(self.subject, str(i))
            p.pub(self.subject)
            p.flush()
            self.assertEqual([m[1] for m in a.flush()], [str(i)])
            a.send(f'UNSUB {i}\r\n'.encode())
            a.flush()

    def test_slow_subscriber_does_not_block_publisher_before_half_close(self):
        slow, p = self.connect(), self.connect()
        slow.socket.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        slow.sub(self.subject)

        def flood():
            for _ in range(4096):
                p.pub(self.subject, b'x' * 8192)
            p.flush()

        with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(flood)
            future.result(timeout=5)
            slow.socket.shutdown(socket.SHUT_WR)
        fast = self.connect()
        fast.sub(self.subject)
        p.pub(self.subject)
        p.flush()
        self.assertEqual(len(fast.flush()), 1)

    def test_oversized_payload_is_rejected_before_reading_body(self):
        p = self.connect()
        p.send(f'PUB {self.subject} {p.info["max_payload"] + 1}\r\n'.encode())
        line = p.stream.readline()
        self.assertTrue(line == b'' or line.startswith(b'-ERR'), line)

    def test_fatal_error_follows_deliveries_accepted_before_it(self):
        p = self.connect()
        p.sub(self.subject)
        p.pub(self.subject, b'a')  # Held for this single subscriber: itself.
        p.send(f'PUB {self.subject} {p.info["max_payload"] + 1}\r\n'.encode())
        line = p.stream.readline()
        self.assertEqual(line.split(), [b'MSG', self.subject.encode(), b'1', b'1'], line)
        self.assertEqual(p.stream.read(3), b'a\r\n')
        self.assertTrue(p.stream.readline().startswith(b'-ERR'))

    def test_unterminated_control_line_is_bounded(self):
        p = self.connect()
        p.send(b'SUB ' + b'x' * 8192)
        line = p.stream.readline()
        self.assertTrue(line == b'' or line.startswith(b'-ERR'), line)


if __name__ == '__main__':
    unittest.main(verbosity=2)
