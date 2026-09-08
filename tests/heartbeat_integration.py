#!/usr/bin/env python3
import contextlib
import unittest
from compatibility_integration import Peer
from slow_consumer_integration import server


class HeartbeatTests(unittest.TestCase):
    def setUp(self):
        self.stack = contextlib.ExitStack()
        self.addCleanup(self.stack.close)
        port, _ = self.stack.enter_context(server(WISP_PING_INTERVAL_MS=40, WISP_PING_MAX=2))
        self.peer = Peer(port)
        self.stack.callback(self.peer.close)
        self.peer.flush()

    def assert_stale(self):
        self.assertEqual(self.peer.read(), b'PING\r\n')
        self.assertEqual(self.peer.read(), b'PING\r\n')
        self.assertIn(b'Stale Connection', self.peer.read())
        self.assertEqual(self.peer.read(), b'')

    def test_idle_nonresponsive_client_disconnects(self):
        self.assert_stale()

    def test_partial_payload_cannot_hold_connection_open(self):
        self.peer.send(b'PUB incomplete 100\r\nx')
        self.assert_stale()

    def test_partial_control_line_cannot_hold_connection_open(self):
        self.peer.send(b'SUB incomplete')
        self.assert_stale()

    def test_pongs_keep_connection_alive_and_reset_allowance(self):
        for _ in range(5):
            self.assertEqual(self.peer.read(), b'PING\r\n')
            self.peer.send(b'PONG\r\n')
        self.assertEqual(self.peer.flush(), [])
        self.assert_stale()


if __name__ == '__main__':
    unittest.main(verbosity=2)
