#!/usr/bin/env python3
import contextlib
import http.client
import re
import socket
import time
import unittest
from compatibility_integration import Peer
from slow_consumer_integration import server


def free_port():
    with socket.socket() as s: s.bind(('127.0.0.1',0)); return s.getsockname()[1]

def get(port,path='/metrics',method='GET'):
    c=http.client.HTTPConnection('127.0.0.1',port,timeout=3)
    try:
        c.request(method,path); r=c.getresponse(); return r.status,dict(r.getheaders()),r.read().decode()
    finally: c.close()

def samples(port):
    status,_,body=get(port)
    assert status==200
    return {line.split()[0]:float(line.split()[1]) for line in body.splitlines() if line and not line.startswith('#')}

def wait_sample(port,name,value):
    deadline=time.monotonic()+2
    while time.monotonic()<deadline:
        result=samples(port)
        if result[name]==value: return result
        time.sleep(.01)
    raise AssertionError((name,value,result[name]))

class MonitoringTests(unittest.TestCase):
    def setUp(self):
        self.stack=contextlib.ExitStack(); self.addCleanup(self.stack.close)
        self.http=free_port()
        self.port,_=self.stack.enter_context(server(WISP_MONITOR_ADDR=f'127.0.0.1:{self.http}',WISP_MAX_SUBSCRIPTIONS=1))
    def peer(self):
        p=Peer(self.port); self.stack.callback(p.close); p.flush(); return p
    def test_prometheus_exposition_health_and_routing(self):
        for path in ['/healthz','/readyz']: self.assertEqual(get(self.http,path)[0],200)
        self.assertEqual(get(self.http,'/unknown')[0],404)
        self.assertEqual(get(self.http,method='POST')[0],405)
        status,headers,body=get(self.http)
        self.assertEqual(status,200); self.assertIn('version=0.0.4',headers['Content-Type'])
        self.assertTrue(body.endswith('\n'))
        names=[]
        for line in body.splitlines():
            if line.startswith('# TYPE '): names.append(line.split()[2])
            elif not line.startswith('#'):
                self.assertRegex(line,r'^wisp_[a-z_]+(?:\{reason="[a-z_]+"\})? [0-9.e+-]+$')
        self.assertEqual(len(names),len(set(names)))
        self.assertGreater(len(names),20)
    def test_traffic_subscription_and_buffer_gauges(self):
        a=self.peer(); p=self.peer()
        a.send(b'SUB metric 1\r\n'); a.flush()
        self.assertEqual(samples(self.http)['wisp_subscriptions'],1)
        for _ in range(3): p.send(b'PUB metric 3\r\nabc\r\n')
        p.flush(); self.assertEqual(len(a.flush()),3)
        m=samples(self.http)
        self.assertEqual(m['wisp_publications_total'],3)
        self.assertEqual(m['wisp_publication_bytes_total'],9)
        self.assertEqual(m['wisp_deliveries_enqueued_total'],3)
        self.assertGreater(m['wisp_output_bytes_total'],9)
        self.assertEqual(m['wisp_pending_bytes'],0)
        a.send(b'SUB other 2\r\n'); a.flush()
        self.assertEqual(samples(self.http)['wisp_subscription_limit_rejections_total'],1)
        p.send(b'PUB metric 8\r\nx')
        wait_sample(self.http,'wisp_input_reserved_bytes',8)
        p.close(); wait_sample(self.http,'wisp_input_reserved_bytes',0)
        a.close(); wait_sample(self.http,'wisp_subscriptions',0)
        wait_sample(self.http,'wisp_connections',0)
    def test_traffic_counters_flush_on_idle_partial_input_and_disconnect(self):
        # No PING from the publishers: a partial frame must not hide prior traffic.
        sub=self.peer(); sub.send(b'SUB metrics.* 1\r\n'); sub.flush()
        publishers=[self.peer(),self.peer()]
        for i,p in enumerate(publishers):
            p.send((f'PUB metrics.{i} 1\r\nx\r\n'.encode())*17 + b'PUB metrics.partial 100\r\nx')
        wait_sample(self.http,'wisp_input_reserved_bytes',200)
        wait_sample(self.http,'wisp_publications_total',34)
        wait_sample(self.http,'wisp_publication_bytes_total',34)
        wait_sample(self.http,'wisp_deliveries_enqueued_total',34)
        self.assertEqual(len(sub.flush()),34)
        for p in publishers: p.close()
        wait_sample(self.http,'wisp_input_reserved_bytes',0)
        self.assertEqual(samples(self.http)['wisp_publications_total'],34)

    def test_http_request_size_is_bounded(self):
        with socket.create_connection(('127.0.0.1',self.http),timeout=3) as s:
            s.sendall(b'GET /metrics HTTP/1.1\r\nX: '+b'x'*9000)
            self.assertIn(b'431',s.recv(1024))

if __name__=='__main__': unittest.main(verbosity=2)
