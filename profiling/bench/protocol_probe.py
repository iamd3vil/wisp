#!/usr/bin/env python3
"""Small raw-protocol checks against an already-running localhost:4222 server."""
import json, socket, time

def receive(s, duration=.1):
 end=time.monotonic()+duration
 chunks=[]
 while time.monotonic()<end:
  s.settimeout(max(.001,end-time.monotonic()))
  try:
   data=s.recv(65536)
   if not data:break
   chunks.append(data)
  except socket.timeout:break
 return b''.join(chunks)

def connect():
 s=socket.create_connection(('127.0.0.1',4222),timeout=5)
 receive(s,.02)
 s.sendall(b'CONNECT {"verbose":false,"pedantic":false,"echo":true}\r\nPING\r\n')
 assert b'PONG' in receive(s)
 return s

def subscribe(s,command):
 s.sendall(command+b'PING\r\n');assert b'PONG' in receive(s)

results={}
a,b,p=connect(),connect(),connect()
subscribe(a,b'SUB probe.queue workers 1\r\n');subscribe(b,b'SUB probe.queue workers 1\r\n')
p.sendall(b'PUB probe.queue 1\r\nx\r\n'*10+b'PING\r\n');receive(p)
results['queue_deliveries_expected_10'] = [receive(a).count(b'MSG '),receive(b).count(b'MSG ')]
for s in (a,b,p):s.close()
a,p=connect(),connect()
subscribe(a,b'SUB probe.overlap 1\r\nSUB probe.* 2\r\n')
p.sendall(b'PUB probe.overlap 1\r\nx\r\nPING\r\n');receive(p)
results['overlap_deliveries_expected_2']=receive(a).count(b'MSG ')
a.close();p.close()
a,p=connect(),connect()
subscribe(a,b'SUB probe.limit 1\r\nUNSUB 1 1\r\n')
p.sendall(b'PUB probe.limit 1\r\nx\r\n'*3+b'PING\r\n');receive(p)
results['auto_unsub_deliveries_expected_1']=receive(a).count(b'MSG ')
a.close();p.close()
s=socket.create_connection(('127.0.0.1',4222),timeout=5)
receive(s,.02)
s.sendall(b'CONNECT {"verbose":false,"echo":false}\r\nPING\r\n')
results['echo_false_pong_expected_true']=b'PONG' in receive(s)
s.close()
print(json.dumps(results))
