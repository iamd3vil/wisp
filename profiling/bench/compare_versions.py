#!/usr/bin/env python3
"""Compare prebuilt versions in rotating/reversed order; no builds during timing.
WISP_VERSIONS is a JSON object mapping version labels to executable paths.
"""
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import time

out = Path(os.environ['BENCH_OUT'])
out.mkdir(parents=True, exist_ok=True)
if (out/'results.json').exists():
    raise SystemExit('Choose a fresh BENCH_OUT')
versions = json.loads(os.environ['WISP_VERSIONS'])
version_env = json.loads(os.environ.get('VERSION_ENV', '{}'))
bench = os.environ.get('BENCH_BIN', '/tmp/wisp-bench-tools/bench')
server_cpus = os.environ.get('SERVER_CPUS', '0-3,8-11')
client_cpus = os.environ.get('CLIENT_CPUS', '4-7,12-15')
msgs = int(os.environ.get('MESSAGES', '20000000'))
subs = int(os.environ.get('SUBSCRIBERS', '1'))
pubs = int(os.environ.get('PUBLISHERS', '1'))
size = int(os.environ.get('PAYLOAD_SIZE', '64'))
repeats = int(os.environ.get('REPEATS', '5'))
assert min(msgs, subs, pubs, repeats) > 0
(out/'environment.json').write_text(json.dumps(dict(
    versions={k:dict(path=v, sha256=hashlib.sha256(Path(v).read_bytes()).hexdigest()) for k,v in versions.items()},
    bench_sha256=hashlib.sha256(Path(bench).read_bytes()).hexdigest(),
    server_cpus=server_cpus,client_cpus=client_cpus,msgs=msgs,subs=subs,pubs=pubs,size=size,repeats=repeats,
    version_env=version_env,
    machine=subprocess.check_output(['uname','-a'],text=True).strip(),
), indent=2)+'\n')
rows=[]
for repeat in range(repeats):
    names=list(versions)
    offset=(repeat // 2) % len(names)
    names=names[offset:]+names[:offset]
    if repeat%2: names.reverse()
    for name in names:
        with socket.socket() as s:
            if s.connect_ex(('127.0.0.1',4222))==0: raise RuntimeError('Port 4222 is occupied')
        env={k:v for k,v in os.environ.items() if not k.startswith(('WISP_','TOKIO_'))}
        env.update(version_env.get(name, {}))
        with (out/f'{repeat}-{name}.log').open('w') as log:
            p=subprocess.Popen(['taskset','-c',server_cpus,versions[name]],env=env,stdout=log,stderr=log)
            try:
                for _ in range(200):
                    if p.poll() is not None: raise RuntimeError(f'{name} exited during startup')
                    with socket.socket() as s:
                        if s.connect_ex(('127.0.0.1',4222))==0: break
                    time.sleep(.01)
                else: raise RuntimeError('Startup timeout')
                command=['taskset','-c',client_cpus,bench,'-size',str(size),'-subs',str(subs),'-pubs',str(pubs)]
                subprocess.run(command+['-msgs','10000'],check=True,capture_output=True,timeout=60)
                time.sleep(.1)
                def cpu():
                    fields=Path(f'/proc/{p.pid}/stat').read_text().split()
                    return sum(map(int, fields[13:15]))/os.sysconf('SC_CLK_TCK')
                before=cpu()
                try:
                    result=subprocess.run(command+['-msgs',str(msgs)],check=True,capture_output=True,text=True,timeout=120)
                    row=json.loads(result.stdout)
                    assert row['errors']==0
                except subprocess.CalledProcessError as exc:
                    row=dict(errors=1, error=exc.stderr, returncode=exc.returncode)
                except subprocess.TimeoutExpired:
                    row=dict(errors=1, error='benchmark exceeded 120 seconds')
                row.update(version=name,repeat=repeat,server_cpu_seconds=cpu()-before)
                status=Path(f'/proc/{p.pid}/status').read_text()
                row['server_peak_rss_kib']=int(next(l.split()[1] for l in status.splitlines() if l.startswith('VmHWM:')))
                rows.append(row)
                (out/'results.json').write_text(json.dumps(rows,indent=2)+'\n')
                print(json.dumps(row),flush=True)
            finally:
                p.terminate()
                try: p.wait(timeout=6)
                except subprocess.TimeoutExpired: p.kill();p.wait()
