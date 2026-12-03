#!/usr/bin/env python3
"""NATS Core protocol conformance over TCP; no client library hides wire frames."""
import contextlib
import json
import socket
import unittest
from slow_consumer_integration import server


class Peer:
    def __init__(self, port, tls_context=None, server_hostname="localhost", tls_first=False, sign_nonce=None, **options):
        self.socket = socket.create_connection(('127.0.0.1', port), timeout=3)
        self.stream = None
        try:
            if tls_context is not None and tls_first:
                self.socket = tls_context.wrap_socket(self.socket, server_hostname=server_hostname)
                self.stream = self.socket.makefile('rb')
                self.info = json.loads(self.stream.readline()[5:])
            else:
                self.stream = self.socket.makefile('rb')
                self.info = json.loads(self.stream.readline()[5:])
                if tls_context is not None:
                    self.stream.close()
                    self.stream = None
                    self.socket = tls_context.wrap_socket(self.socket, server_hostname=server_hostname)
                    self.stream = self.socket.makefile('rb')
            if sign_nonce is not None:
                options = dict(options, sig=sign_nonce(self.info['nonce']))
            self.send(b'CONNECT ' + json.dumps(dict(verbose=False, **options)).encode() + b'\r\n')
        except Exception:
            if self.stream is not None:
                self.stream.close()
            self.socket.close()
            raise

    def send(self, data):
        self.socket.sendall(data)

    def read(self):
        line = self.stream.readline()
        if line.startswith((b'MSG ', b'HMSG ')):
            parts = line.split()
            body = self.stream.read(int(parts[-1]))
            assert self.stream.read(2) == b'\r\n'
            return parts, body
        return line

    def flush(self):
        self.send(b'PING\r\n')
        frames = []
        while True:
            frame = self.read()
            if frame == b'PONG\r\n':
                return frames
            if frame == b'PING\r\n':
                self.send(b'PONG\r\n')
            else:
                assert frame, 'unexpected EOF'
                frames.append(frame)

    def close(self):
        self.stream.close()
        self.socket.close()


class CompatibilityTests(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        self.port, _ = self.stack.enter_context(server())

    def peer(self, **options):
        p = Peer(self.port, **options)
        self.stack.callback(p.close)
        p.flush()
        return p

    def test_headers_preserved_and_stripped_for_legacy_subscribers(self):
        publisher, modern, legacy = self.peer(headers=True), self.peer(headers=True), self.peer()
        for p in (modern, legacy):
            p.send(b'SUB events 1\r\n'); p.flush()
        headers = b'NATS/1.0\r\nTrace: first\r\nTrace: second\r\n\r\n'
        for body in (b'', b'\x00\xff\r\nhello'):
            wire = f'HPUB events reply {len(headers)} {len(headers)+len(body)}\r\n'.encode() + headers + body + b'\r\n'
            publisher.send(wire[:9]); publisher.send(wire[9:]); publisher.flush()
            self.assertEqual(modern.flush(), [([b'HMSG', b'events', b'1', b'reply', str(len(headers)).encode(), str(len(headers)+len(body)).encode()], headers+body)])
            self.assertEqual(legacy.flush(), [([b'MSG', b'events', b'1', b'reply', str(len(body)).encode()], body)])

    def test_no_responders_is_requester_only_and_ignores_no_echo(self):
        requestor, other = self.peer(headers=True, no_responders=True, echo=False), self.peer(headers=True)
        for p in (requestor, other):
            p.send(b'SUB inbox 1\r\n'); p.flush()
        requestor.send(b'PUB missing inbox 0\r\n\r\n')
        frames = requestor.flush()
        self.assertEqual(len(frames), 1)
        self.assertEqual(frames[0][0][:3], [b'HMSG', b'inbox', b'1'])
        self.assertIn(b'NATS/1.0 503\r\n', frames[0][1])
        self.assertEqual(other.flush(), [])
        other.send(b'SUB service workers 2\r\n'); other.flush()
        requestor.send(b'PUB service inbox 0\r\n\r\n')
        self.assertEqual(requestor.flush(), [])
        self.assertEqual(len(other.flush()), 1)

    def test_no_responders_requires_header_negotiation(self):
        p = Peer(self.port, no_responders=True)
        self.stack.callback(p.close)
        self.assertTrue(p.read().startswith(b'-ERR'))
        self.assertEqual(p.read(), b'')

    def test_verbose_and_pedantic_rejection_preserve_frame_alignment(self):
        p = self.peer()
        # CONNECT is immutable; use a new raw connection to observe its +OK.
        p = socket.create_connection(('127.0.0.1', self.port), timeout=3)
        self.stack.callback(p.close)
        f = p.makefile('rb'); self.stack.callback(f.close); f.readline()
        p.sendall(b'CONNECT {"verbose":true,"pedantic":true}\r\nSUB valid 1\r\nPUB bad..subject 1\r\nx\r\nPUB valid 1\r\ny\r\nPING\r\n')
        self.assertEqual(f.readline(), b'+OK\r\n')
        self.assertEqual(f.readline(), b'+OK\r\n')
        self.assertTrue(f.readline().startswith(b'-ERR'))
        self.assertEqual(f.readline(), b'MSG valid 1 1\r\n')
        self.assertEqual(f.read(3), b'y\r\n')
        self.assertEqual(f.readline(), b'+OK\r\n')
        self.assertEqual(f.readline(), b'PONG\r\n')

    def test_malformed_header_lengths_and_oversized_frames_close(self):
        for frame in (b'HPUB a 20 10\r\n', b'HPUB a 12 1048577\r\n', b'HPUB a 12 12\r\nBAD/1.0!\r\n\r\n\r\n'):
            p = self.peer(headers=True)
            p.send(frame)
            self.assertTrue(p.read().startswith(b'-ERR'))
            self.assertEqual(p.read(), b'')

    def test_omitted_connect_flags_default_to_verbose_and_pedantic(self):
        s = socket.create_connection(('127.0.0.1', self.port), timeout=3)
        self.stack.callback(s.close)
        f = s.makefile('rb'); self.stack.callback(f.close); f.readline()
        s.sendall(b'CONNECT {}\r\nPUB bad..subject 1\r\nx\r\nPING\r\n')
        self.assertEqual(f.readline(), b'+OK\r\n')
        self.assertIn(b'Invalid Publish Subject', f.readline())
        self.assertEqual(f.readline(), b'PONG\r\n')

    def test_tabs_and_unicode_subjects(self):
        p = self.peer()
        p.send('SUB café 1\r\n'.encode()); p.flush()
        p.send('pUb\tcafé\t1\r\nx\r\n'.encode())
        self.assertEqual(len(p.flush()), 1)


if __name__ == '__main__':
    unittest.main(verbosity=2)
