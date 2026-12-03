#!/usr/bin/env python3
"""Configuration reload and bounded shutdown over real TCP connections (Unix)."""
import contextlib
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import time
import unittest
from compatibility_integration import Peer
from monitoring_integration import free_port, get, samples, wait_sample


def render(settings, fmt='json'):
    """Writes flat settings plus one level of tables, enough for these tests."""
    if fmt == 'json':
        return json.dumps(settings)
    scalars = {k: v for k, v in settings.items() if not isinstance(v, dict)}
    tables = {k: v for k, v in settings.items() if isinstance(v, dict)}
    if fmt == 'toml':
        lines = [f'{k} = {json.dumps(v)}' for k, v in scalars.items()]
        for name, table in tables.items():
            lines += [f'[{name}]'] + [f'{k} = {json.dumps(v)}' for k, v in table.items()]
    else:  # HUML
        lines = ['%HUML v0.2.0'] + [f'{k}: {json.dumps(v)}' for k, v in scalars.items()]
        for name, table in tables.items():
            lines += [f'{name}::'] + [f'  {k}: {json.dumps(v)}' for k, v in table.items()]
    return '\n'.join(lines) + '\n'


@contextlib.contextmanager
def configured(config=None, fmt='json', files=None, **environment):
    with tempfile.TemporaryDirectory() as folder, tempfile.TemporaryFile() as log:
        path = Path(folder)/f'wisp.{fmt}'
        for name, text in (files or {}).items():
            (Path(folder)/name).write_text(text)
        settings = dict(host='127.0.0.1', port=free_port(),
                        monitor_addr=f'127.0.0.1:{free_port()}', shutdown_grace_ms=300)
        settings.update(config or {})
        path.write_text(render(settings, fmt))
        env = {k:v for k,v in os.environ.items() if not k.startswith('WISP_')}
        env.update(WISP_CONFIG=str(path), **{k:str(v) for k,v in environment.items()})
        process = subprocess.Popen(['target/release/wisp'], env=env, stdout=log, stderr=log)
        port = int(environment.get('WISP_PORT', settings['port']))
        http = int(settings['monitor_addr'].rsplit(':',1)[1])
        try:
            for _ in range(200):
                if process.poll() is not None:
                    log.seek(0); raise RuntimeError(log.read().decode())
                try:
                    if get(http, '/readyz')[0] == 200: break
                except OSError: pass
                time.sleep(.01)
            else: raise RuntimeError('server did not become ready')
            yield process, path, settings, port, http
        finally:
            if process.poll() is None:
                process.terminate()
                try: process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill(); process.wait(); raise


def replace(path, text):
    # Replace atomically so the signal cannot observe a partially written file.
    temporary=path.with_name(path.name+'.new'); temporary.write_text(text); temporary.replace(path)


def reload(process, path, settings):
    fmt = path.suffix.lstrip('.')
    replace(path, render(settings, fmt))
    process.send_signal(signal.SIGHUP)


class OperationsTests(unittest.TestCase):
    def setUp(self):
        self.stack=contextlib.ExitStack(); self.addCleanup(self.stack.close)
    def peer(self, port, **options):
        p=Peer(port, **options); self.stack.callback(p.close); p.flush(); return p
    def test_config_file_and_environment_precedence(self):
        port=free_port()
        _,_,_,actual,http=self.stack.enter_context(configured({'port':0,'resources':{'max_payload':99}}, WISP_PORT=port, WISP_MAX_PAYLOAD=123))
        p=self.peer(actual)
        self.assertEqual(p.info['port'],port); self.assertEqual(p.info['host'],'127.0.0.1')
        self.assertEqual(p.info['max_payload'],123)
        self.assertEqual(get(http,'/readyz')[0],200)
    def test_toml_and_huml_files_configure_security_and_reload(self):
        for fmt in ('toml', 'huml'):
            with self.subTest(fmt), contextlib.ExitStack() as stack:
                security = f'security.{fmt}'
                process,path,c,port,http=stack.enter_context(configured(
                    {'security_config': security, 'resources': {'max_payload': 777}},
                    fmt=fmt, files={security: render({'token': 'first'}, fmt)}))
                denied=Peer(port); stack.callback(denied.close)
                self.assertIn(b'Authorization Violation',denied.read())
                first=Peer(port,auth_token='first'); stack.callback(first.close)
                self.assertEqual(first.flush(),[]); self.assertEqual(first.info['max_payload'],777)
                replace(path.parent/security, render({'token': 'second'}, fmt))
                process.send_signal(signal.SIGHUP)
                wait_sample(http,'wisp_reload_success_total',1)
                second=Peer(port,auth_token='second'); stack.callback(second.close)
                self.assertEqual(second.flush(),[])
                replace(path, 'port = = 1\n' if fmt == 'toml' else 'port: : 1\n')
                process.send_signal(signal.SIGHUP)
                wait_sample(http,'wisp_reload_failure_total',1)
                self.assertEqual(second.flush(),[])
    def test_invalid_and_restart_only_reload_preserve_service(self):
        process,path,c,port,http=self.stack.enter_context(configured())
        p=self.peer(port); p.send(b'SUB a 1\r\n'); p.flush()
        path.write_text('{'); process.send_signal(signal.SIGHUP)
        wait_sample(http,'wisp_reload_failure_total',1)
        reload(process,path,{**c,'resources':{'max_connections':1}})
        wait_sample(http,'wisp_reload_failure_total',2)
        p.send(b'PUB a 1\r\nx\r\n'); self.assertEqual(p.flush()[0][1],b'x')
        q=self.peer(port); self.assertEqual(q.flush(),[])
    def test_security_reload_revokes_existing_clients_and_bad_reload_is_atomic(self):
        process,path,c,port,http=self.stack.enter_context(configured())
        p=self.peer(port); p.send(b'SUB private 1\r\n'); p.flush()
        security=path.parent/'security.json'; security.write_text(json.dumps({'token':'new-token'}))
        c['security_config']='security.json'; reload(process,path,c)
        wait_sample(http,'wisp_reload_success_total',1)
        self.assertEqual(p.read(),b''); wait_sample(http,'wisp_subscriptions',0)
        denied=Peer(port); self.stack.callback(denied.close)
        self.assertIn(b'Authorization Violation',denied.read())
        allowed=self.peer(port,auth_token='new-token')
        security.write_text('{'); reload(process,path,c)
        wait_sample(http,'wisp_reload_failure_total',1)
        self.assertEqual(allowed.flush(),[])
        self.peer(port,auth_token='new-token')
    def test_reload_updates_new_connection_limits_without_interrupting_existing(self):
        process,path,c,port,http=self.stack.enter_context(configured())
        old=self.peer(port)
        c['max_pending_bytes']=1; reload(process,path,c)
        wait_sample(http,'wisp_reload_success_total',1)
        self.assertEqual(old.flush(),[])
        with socket.create_connection(('127.0.0.1',port),timeout=2) as s:
            self.assertEqual(s.recv(1024),b'')  # Initial INFO cannot fit in new output limit.
    def test_shutdown_drains_accepted_output_and_announces_lame_duck(self):
        process,_,_,port,_=self.stack.enter_context(configured({'shutdown_grace_ms':1500}))
        sub=self.peer(port,protocol=1); pub=self.peer(port)
        sub.send(b'SUB a 1\r\n'); sub.flush()
        pub.send(b'PUB a 1\r\nx\r\n'*1000); pub.flush()
        process.terminate()
        received=[]
        while frame:=sub.read(): received.append(frame)
        self.assertEqual(sum(isinstance(f,tuple) for f in received),1000)
        self.assertTrue(any(isinstance(f,bytes) and f.startswith(b'INFO ') and json.loads(f[5:]).get('ldm') for f in received))
        self.assertEqual(process.wait(timeout=3),0)
    def test_stalled_shutdown_is_bounded_and_readiness_goes_false(self):
        process,_,_,port,http=self.stack.enter_context(configured({'shutdown_grace_ms':500,'write_deadline_ms':10000}))
        sub=self.peer(port); sub.socket.setsockopt(socket.SOL_SOCKET,socket.SO_RCVBUF,1024)
        pub=self.peer(port); sub.send(b'SUB a 1\r\n'); sub.flush()
        payload=b'x'*65536
        for _ in range(128): pub.send(b'PUB a 65536\r\n'+payload+b'\r\n')
        pub.flush(); self.assertGreater(samples(http)['wisp_pending_bytes'],0)
        start=time.monotonic(); process.terminate()
        for _ in range(100):
            if get(http,'/readyz')[0]==503: break
            time.sleep(.002)
        else: self.fail('readiness never went false')
        self.assertEqual(get(http,'/healthz')[0],200)
        self.assertEqual(process.wait(timeout=2),0)
        self.assertLess(time.monotonic()-start,1.5)
    def test_sigint_stops_incomplete_publication(self):
        process,_,_,port,http=self.stack.enter_context(configured())
        p=self.peer(port); p.send(b'PUB a 100\r\nx')
        wait_sample(http,'wisp_input_reserved_bytes',100)
        process.send_signal(signal.SIGINT)
        self.assertEqual(process.wait(timeout=2),0)

if __name__=='__main__': unittest.main(verbosity=2)
