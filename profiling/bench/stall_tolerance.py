#!/usr/bin/env python3
"""Pause a subscriber's reads for PAUSE_MS under 8 raw publishers; report survival.
Usage: stall_tolerance.py <wisp-binary> <pause_ms> [env KEY=VALUE ...]"""
import os, socket, subprocess, sys, threading, time, tempfile
binary, pause_ms = sys.argv[1], int(sys.argv[2])
env = {**{k: v for k, v in os.environ.items() if not k.startswith(('WISP_', 'TOKIO_'))}, 'WISP_PORT': '4333'}
for kv in sys.argv[3:]:
    k, v = kv.split('=', 1); env[k] = v
with tempfile.TemporaryFile('w+b') as log:
    args = [binary] + (['-p', '4333'] if 'nats' in binary else [])
    srv = subprocess.Popen(['taskset', '-c', '0-3,8-11'] + args, env=env, stdout=log, stderr=subprocess.STDOUT)
    try:
        for _ in range(200):
            try:
                socket.create_connection(('127.0.0.1', 4333), timeout=.1).close(); break
            except OSError: time.sleep(.01)
        def conn():
            s = socket.create_connection(('127.0.0.1', 4333)); s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            f = s.makefile('rb'); f.readline()
            s.sendall(b'CONNECT {"verbose":false,"pedantic":false}\r\nPING\r\n'); assert f.readline() == b'PONG\r\n'
            return s, f
        sub, subf = conn(); sub.sendall(b'SUB s 1\r\nPING\r\n'); assert subf.readline() == b'PONG\r\n'
        sub.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 65536)
        stop = threading.Event(); sent = [0] * 8
        frame = b'PUB s 64\r\n' + b'x' * 64 + b'\r\n'; chunk = frame * 512
        def publish(i):
            s, _ = conn()
            while not stop.is_set():
                try: s.sendall(chunk); sent[i] += 512
                except OSError: return
        pubs = [threading.Thread(target=publish, args=(i,), daemon=True) for i in range(8)]
        for t in pubs: t.start()
        received = [0]; closed = [False]
        def read_all(deadline):
            sub.settimeout(0.05)
            while time.monotonic() < deadline:
                try: data = sub.recv(1 << 20)
                except socket.timeout: continue
                if not data: closed[0] = True; return
                received[0] += data.count(b'MSG s 1 64\r\n')
        read_all(time.monotonic() + 0.5)          # warm-up: steady consumption
        before = received[0]
        time.sleep(pause_ms / 1000)               # the stall: no reads at all
        read_all(time.monotonic() + 1.0)          # recover
        stop.set(); read_all(time.monotonic() + 0.3)  # keep draining while publishers exit
        log.seek(0); text = log.read().decode(errors='replace')
        disconnected = 'Slow consumer disconnected' in text or 'Slow Consumer Detected' in text or closed[0]
        print(dict(server=binary.rsplit('/',1)[-1], pause_ms=pause_ms, env={k: v for k, v in env.items() if k.startswith('WISP_MAX')}, disconnected=disconnected,
                   received_before=before, received_after=received[0] - before, published=sum(sent)), flush=True)
    finally:
        srv.kill(); srv.wait(timeout=5)
