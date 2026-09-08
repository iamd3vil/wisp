#!/usr/bin/env python3
"""Run from repository root. NATS_SERVER and BENCH_BIN select local binaries.
Fresh server per run, alternating order, disjoint physical CPU sets on this host.
"""
import datetime, hashlib, json, os, pathlib, socket, subprocess, time
ROOT = pathlib.Path(__file__).resolve().parents[2]
OUT = pathlib.Path(os.environ.get('BENCH_OUT', ROOT / 'profiling/compare' / datetime.datetime.now().strftime('%Y-%m-%d_%H%M%S')))
OUT.mkdir(parents=True, exist_ok=True)
if (OUT / 'results.json').exists():
 raise SystemExit(f'Refusing to overwrite existing results in {OUT}; choose a new BENCH_OUT')
SERVER_CPUS = os.environ.get('SERVER_CPUS', '0-3,8-11')
CLIENT_CPUS = os.environ.get('CLIENT_CPUS', '4-7,12-15')
NATS = os.environ.get('NATS_SERVER', '/tmp/wisp-bench-tools/nats-server')
BENCH = os.environ.get('BENCH_BIN', '/tmp/wisp-bench-tools/bench')
WISP = os.environ.get('WISP_BIN', str(ROOT / 'target/release/wisp'))
(OUT / 'environment.json').write_text(json.dumps({
 'server_cpus': SERVER_CPUS, 'client_cpus': CLIENT_CPUS,
 'nats_version': subprocess.check_output([NATS, '--version'], text=True).strip(),
 'wisp_sha256': hashlib.sha256(pathlib.Path(WISP).read_bytes()).hexdigest(),
 'bench_sha256': hashlib.sha256(pathlib.Path(BENCH).read_bytes()).hexdigest(),
 'source_sha256': {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest()
                  for p in (ROOT / 'src').glob('*.rs')},
 'overrides': {k:v for k,v in os.environ.items() if k.startswith(('WISP_', 'TOKIO_', 'GOMAXPROCS'))},
 'msgs_multiplier': os.environ.get('MSGS_MULTIPLIER', '1'),
}, indent=2) + '\n')
CASES = [
 ('single64',dict(msgs=3000000,size=64)),
 ('single1k',dict(msgs=1000000,size=1024)),
 ('single8k',dict(msgs=200000,size=8192)),
 ('fanout10',dict(msgs=500000,size=64,subs=10)),
 ('fanout100',dict(msgs=100000,size=128,subs=100)),
 ('fanout1000',dict(msgs=100000,size=128,subs=1000)),
 ('publishers8',dict(msgs=3000000,size=64,pubs=8)),
 ('topics5000',dict(msgs=3000000,size=64,topics=5000)),
 ('topics100000',dict(msgs=1000000,size=64,topics=100000)),
 ('rtt64',dict(mode='rtt',msgs=1000,size=64)),

]
if os.environ.get('CACHE_CLIFF'):
 CASES=[('cache_cliff',dict(msgs=110000,size=64,topics=110000))]
if os.environ.get('CASES'):
 CASES=[c for c in CASES if c[0] in os.environ['CASES'].split(',')]

def cpu(pid):
 fields=pathlib.Path(f'/proc/{pid}/stat').read_text().split()
 return (int(fields[13])+int(fields[14]))/os.sysconf('SC_CLK_TCK')

def invoke(args):
 cmd=['taskset','-c',CLIENT_CPUS,BENCH]
 for k,v in args.items():cmd += ['-'+k,str(v)]
 p=subprocess.run(cmd,capture_output=True,text=True,timeout=100)
 if p.returncode:raise RuntimeError(p.stderr)
 return json.loads(p.stdout)

multiplier = int(os.environ.get('MSGS_MULTIPLIER', '1'))
assert multiplier > 0
CASES = [(name, {**args, 'msgs': args['msgs'] * multiplier})
         if args.get('mode') != 'rtt' else (name, args) for name, args in CASES]
results=[]
for repeat in range(int(os.environ.get('REPEATS','3'))):
 for name,args in CASES:
  for server in (['nats','wisp'] if repeat%2==0 else ['wisp','nats']):
   with socket.socket() as s:
    if s.connect_ex(('127.0.0.1',4222))==0:raise RuntimeError('Port 4222 already in use')
   command=[NATS,'-a','127.0.0.1','-p','4222'] if server=='nats' else [WISP]
   log=OUT/f'{name}-{repeat}-{server}.log'
   with log.open('w') as stream:
    proc=subprocess.Popen(['taskset','-c',SERVER_CPUS]+command,stdout=stream,stderr=subprocess.STDOUT)
    try:
     for _ in range(100):
      if proc.poll() is not None:raise RuntimeError(log.read_text())
      with socket.socket() as s:
       if s.connect_ex(('127.0.0.1',4222))==0:break
      time.sleep(.05)
     warm=dict(args);warm['msgs']=min(args['msgs'],10000) if args.get('mode')!='rtt' else 10
     invoke(warm)
     time.sleep(.1)
     before=cpu(proc.pid)
     result=invoke(args)
     result.update(server=server,case=name,repeat=repeat,server_cpu_seconds=cpu(proc.pid)-before)
     status=pathlib.Path(f'/proc/{proc.pid}/status').read_text()
     result['server_peak_rss_kib']=int(next(l.split()[1] for l in status.splitlines() if l.startswith('VmHWM:')))
    except Exception as exc:
     result=dict(server=server,case=name,repeat=repeat,error=str(exc))
    finally:
     proc.terminate()
     try:proc.wait(timeout=5)
     except subprocess.TimeoutExpired:proc.kill();proc.wait()
   results.append(result)
   (OUT/'results.json').write_text(json.dumps(results,indent=2)+'\n')
   print(json.dumps(result),flush=True)
