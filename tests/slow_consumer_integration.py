#!/usr/bin/env python3
"""Exercise byte overflow and write deadlines with real non-reading TCP peers."""
import contextlib
import os
import socket
import subprocess
import tempfile
import time
import unittest

from protocol_integration import Connection, ROOT


@contextlib.contextmanager
def server(**limits):
    with socket.socket() as s:
        s.bind(('127.0.0.1', 0))
        port = s.getsockname()[1]
    with tempfile.TemporaryFile(mode='w+b') as log:
        process = subprocess.Popen(
            [os.environ.get('WISP_BIN', str(ROOT / 'target/release/wisp'))],
            env={**os.environ, 'WISP_PORT': str(port), **{k: str(v) for k, v in limits.items()}},
            stdout=log, stderr=subprocess.STDOUT)
        try:
            for _ in range(100):
                if process.poll() is not None:
                    raise RuntimeError('server exited')
                try:
                    with socket.create_connection(('127.0.0.1', port), timeout=.1):
                        break
                except OSError:
                    time.sleep(.02)
            else:
                raise RuntimeError('server did not start')
            yield port, log
        finally:
            process.terminate()
            process.wait(timeout=5)


def logs(log):
    # pread does not move the file offset shared with the child writer.
    return os.pread(log.fileno(), 1024 * 1024, 0).decode(errors='replace')


def wait_for_reason(log, reason):
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        if reason in logs(log):
            return
        time.sleep(.01)
    raise AssertionError(f'{reason} not logged: {logs(log)}')


class SlowConsumerTests(unittest.TestCase):
    def test_byte_overflow_disconnects_slow_connection_and_preserves_healthy_delivery(self):
        with server(WISP_MAX_PENDING_BYTES=1024 * 1024, WISP_WRITE_DEADLINE_MS=10000) as (port, log):
            with contextlib.ExitStack() as stack:
                slow, healthy, producer = [Connection(port) for _ in range(3)]
                for c in (slow, healthy, producer):
                    stack.callback(c.close)
                slow.sub('isolation', '1')
                slow.sub('isolation', '2')
                healthy.sub('isolation')
                start = time.monotonic()
                # Keep the healthy peer draining; accumulate output only on slow.
                # Each chunk is well below the per-connection pending limit.
                for batch in range(64):
                    expected = [f'{batch}:{i}:'.encode().ljust(8192, b'x') for i in range(32)]
                    for payload in expected:
                        producer.pub('isolation', payload)
                    producer.flush()
                    self.assertEqual([m[2] for m in healthy.flush()], expected)
                self.assertLess(time.monotonic() - start, 5)
                wait_for_reason(log, 'PendingBytes')
                self.assertEqual(logs(log).count('Slow consumer disconnected'), 1)
                self.assertNotIn('WriteDeadline', logs(log))
                # Read all bytes the OS accepted before closure. EOF proves the
                # socket actually closed, rather than just logging a rejection.
                while slow.stream.read(65536):
                    pass
                producer.pub('isolation', b'still alive')
                producer.flush()
                self.assertEqual([m[2] for m in healthy.flush()], [b'still alive'])

    def test_write_deadline_disconnects_without_further_publications(self):
        with server(WISP_MAX_PENDING_BYTES=64 * 1024 * 1024, WISP_WRITE_DEADLINE_MS=200) as (port, log):
            with contextlib.ExitStack() as stack:
                slow, producer = Connection(port), Connection(port)
                for c in (slow, producer):
                    stack.callback(c.close)
                slow.sub('deadline')
                for _ in range(1024):
                    producer.pub('deadline', b'x' * 8192)
                producer.flush()
                wait_for_reason(log, 'WriteDeadline')
                self.assertNotIn('PendingBytes', logs(log))
                self.assertEqual(logs(log).count('Slow consumer disconnected'), 1)
                producer.flush()
                while slow.stream.read(65536):
                    pass


if __name__ == '__main__':
    unittest.main(verbosity=2)
