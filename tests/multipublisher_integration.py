#!/usr/bin/env python3
"""Concurrent publishers preserve each publisher's wire order across writer batches."""
import concurrent.futures
import contextlib
import struct
import unittest
from compatibility_integration import Peer
from slow_consumer_integration import server, logs


class MultiPublisherTests(unittest.TestCase):
    def test_concurrent_publishers_preserve_exact_payloads_and_per_publisher_order(self):
        with server() as (port, log), contextlib.ExitStack() as stack:
            sub=Peer(port); stack.callback(sub.close)
            sub.send(b'SUB concurrent 1\r\n'); sub.flush()
            publishers=[]
            for _ in range(8):
                peer=Peer(port); stack.callback(peer.close); peer.flush(); publishers.append(peer)
            def publish(index):
                peer=publishers[index]
                for sequence in range(2000):
                    body=struct.pack('!II',index,sequence)+b'x'*56
                    peer.send(b'PUB concurrent 64\r\n'+body+b'\r\n')
                peer.flush()
            with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
                jobs=[pool.submit(publish,index) for index in range(8)]
                seen=[0]*8
                for _ in range(16000):
                    parts,body=sub.read()
                    self.assertEqual(parts,[b'MSG',b'concurrent',b'1',b'64'])
                    index,sequence=struct.unpack('!II',body[:8])
                    self.assertLess(index,8)
                    self.assertEqual(sequence,seen[index]); seen[index]+=1
                    self.assertEqual(body[8:],b'x'*56)
                for job in jobs: job.result(timeout=5)
            self.assertEqual(seen,[2000]*8)
            self.assertNotIn('Slow consumer disconnected',logs(log))

if __name__=='__main__': unittest.main(verbosity=2)
