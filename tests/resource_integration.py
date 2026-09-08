#!/usr/bin/env python3
import contextlib
import socket
import time
import unittest
from compatibility_integration import Peer
from security_integration import secured
from slow_consumer_integration import server

class ResourceTests(unittest.TestCase):
    def setUp(self):
        self.stack=contextlib.ExitStack(); self.addCleanup(self.stack.close)
    def peer(self, port, **options):
        p=Peer(port, **options); self.stack.callback(p.close); return p
    def test_connection_capacity_released_after_disconnect(self):
        port,_=self.stack.enter_context(server(WISP_MAX_CONNECTIONS=2))
        a=self.peer(port); a.flush(); b=self.peer(port); b.flush()
        s=socket.create_connection(('127.0.0.1',port),timeout=2); self.stack.callback(s.close)
        self.assertIn(b'Maximum Connections Exceeded',s.recv(1024))
        a.close(); time.sleep(.03)
        c=self.peer(port); self.assertEqual(c.flush(),[])
    def test_account_connection_limit_does_not_block_other_account(self):
        config={'users':[{'user':u,'password':'pw','account':u} for u in ['A','B']]}
        port,_=self.stack.enter_context(secured(config,WISP_MAX_ACCOUNT_CONNECTIONS=1))
        a=self.peer(port,user='A',**{'pass':'pw'}); a.flush()
        rejected=self.peer(port,user='A',**{'pass':'pw'})
        self.assertIn(b'Maximum Account Active Connections Exceeded',rejected.read())
        b=self.peer(port,user='B',**{'pass':'pw'}); self.assertEqual(b.flush(),[])
    def test_subscription_limits_duplicate_sid_unsubscribe_and_auto_unsubscribe(self):
        port,_=self.stack.enter_context(server(WISP_MAX_SUBSCRIPTIONS=2,WISP_MAX_ACCOUNT_SUBSCRIPTIONS=3))
        a=self.peer(port); a.flush(); b=self.peer(port); b.flush()
        a.send(b'SUB a 1\r\nSUB a 1\r\nSUB a 2\r\n'); self.assertEqual(a.flush(),[])
        a.send(b'SUB a 3\r\n'); self.assertIn(b'Maximum Subscriptions Exceeded',a.flush()[0])
        b.send(b'SUB b 1\r\nSUB b 2\r\n'); self.assertIn(b'Maximum Subscriptions Exceeded',b.flush()[0])
        a.send(b'UNSUB 1\r\n'); a.flush()
        b.send(b'SUB b 2\r\nUNSUB 2 1\r\nPUB b 1\r\nx\r\n'); b.flush()
        a.send(b'SUB a 3\r\n'); self.assertEqual(a.flush(),[])
    def test_payload_control_line_and_aggregate_input_limits(self):
        port,_=self.stack.enter_context(server(WISP_MAX_PAYLOAD=16,WISP_MAX_CONTROL_LINE=64,WISP_MAX_TOTAL_INPUT_BYTES=10))
        a=self.peer(port); a.flush(); self.assertEqual(a.info['max_payload'],16)
        a.send(b'PUB a 9\r\nx'); time.sleep(.02)
        b=self.peer(port); b.flush(); b.send(b'PUB a 2\r\n')
        self.assertIn(b'Server Input Buffer Limit Exceeded',b.read())
        a.close(); time.sleep(.02)
        c=self.peer(port); c.flush(); c.send(b'PUB a 9\r\n123456789\r\n'); self.assertEqual(c.flush(),[])
        c.send(b'PUB a 17\r\n'); self.assertIn(b'Maximum Payload',c.read())
        d=self.peer(port); d.flush(); d.send(b'SUB '+b'x'*100)
        self.assertIn(b'Control line too long',d.read())

if __name__=='__main__': unittest.main(verbosity=2)
