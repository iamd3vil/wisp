#!/usr/bin/env python3
"""Run from repository root. Two-node cluster comparison: publishers connect to
node A, subscribers (and the RTT responder) to node B, so every message crosses
one route. TOPOLOGIES lists node A-B server pairs, e.g. wisp-wisp,nats-wisp.
A fresh pair starts for every run; each waits until both nodes report the route
and their route connections have been unchanged for 1.5 s.
"""
import datetime, hashlib, json, os, pathlib, re, socket, subprocess, time, urllib.request
ROOT = pathlib.Path(__file__).resolve().parents[2]
OUT = pathlib.Path(os.environ.get('BENCH_OUT', ROOT / 'profiling/compare' / datetime.datetime.now().strftime('cluster-%Y-%m-%d_%H%M%S')))
OUT.mkdir(parents=True, exist_ok=True)
if (OUT / 'results.json').exists():
    raise SystemExit(f'Refusing to overwrite existing results in {OUT}; choose a new BENCH_OUT')
SERVER_CPUS = os.environ.get('SERVER_CPUS', '0-3,8-11')
CLIENT_CPUS = os.environ.get('CLIENT_CPUS', '4-7,12-15')
NATS = os.environ.get('NATS_SERVER', '/tmp/wisp-bench-tools/nats-server')
BENCH = os.environ.get('BENCH_BIN', '/tmp/wisp-bench-tools/bench')
WISP = os.environ.get('WISP_BIN', str(ROOT / 'target/release/wisp'))
TOPOLOGIES = os.environ.get('TOPOLOGIES', 'nats-nats,wisp-wisp').split(',')
CLIENT, ROUTE, MONITOR = (4222, 4223), (6222, 6223), (8222, 8223)
CASES = [
    ('x_single64', dict(msgs=3000000, size=64)),
    ('x_single1k', dict(msgs=1000000, size=1024)),
    ('x_publishers8', dict(msgs=3000000, size=64, pubs=8)),
    ('x_fanout100', dict(msgs=100000, size=128, subs=100)),
    ('x_rtt64', dict(mode='rtt', msgs=1000, size=64)),
]
if os.environ.get('CASES'):
    CASES = [c for c in CASES if c[0] in os.environ['CASES'].split(',')]
(OUT / 'environment.json').write_text(json.dumps({
    'server_cpus': SERVER_CPUS, 'client_cpus': CLIENT_CPUS, 'topologies': TOPOLOGIES,
    'nats_version': subprocess.check_output([NATS, '--version'], text=True).strip(),
    'wisp_sha256': hashlib.sha256(pathlib.Path(WISP).read_bytes()).hexdigest(),
    'bench_sha256': hashlib.sha256(pathlib.Path(BENCH).read_bytes()).hexdigest(),
}, indent=2) + '\n')


def start(kind, i, log):
    peer = ROUTE[1 - i]
    if kind == 'nats':
        cmd = [NATS, '-a', '127.0.0.1', '-p', str(CLIENT[i]), '-m', str(MONITOR[i]), '--cluster_name', 'bench',
               '--cluster', f'nats://127.0.0.1:{ROUTE[i]}', '--routes', f'nats://127.0.0.1:{peer}']
        env = None
    else:
        cmd = [WISP]
        env = {k: v for k, v in os.environ.items() if not k.startswith(('WISP_', 'TOKIO_'))}
        env.update(WISP_HOST='127.0.0.1', WISP_PORT=str(CLIENT[i]), WISP_MONITOR_ADDR=f'127.0.0.1:{MONITOR[i]}',
                   WISP_CLUSTER_NAME='bench', WISP_CLUSTER_HOST='127.0.0.1', WISP_CLUSTER_PORT=str(ROUTE[i]),
                   WISP_CLUSTER_ROUTES=f'nats-route://127.0.0.1:{peer}')
    return subprocess.Popen(['taskset', '-c', SERVER_CPUS] + cmd, env=env, stdout=log, stderr=subprocess.STDOUT)


def routes(kind, i):
    """Peer count and a snapshot of the route connections, to detect churn."""
    if kind == 'nats':
        # nats-server pools several connections (plus $SYS) per peer.
        routez = json.load(urllib.request.urlopen(f'http://127.0.0.1:{MONITOR[i]}/routez', timeout=1))
        conns = routez.get('routes') or []
        return len({r['remote_id'] for r in conns}), sorted(r['rid'] for r in conns)
    text = urllib.request.urlopen(f'http://127.0.0.1:{MONITOR[i]}/metrics', timeout=1).read().decode()
    count = int(re.search(r'^wisp_routes (\d+)', text, re.M).group(1))
    return count, count


def wait_routes(kinds, procs, stable=1.5):
    # Mutually dialed routes can be replaced shortly after they first appear
    # (nats-server closes pooled duplicates), so wait until the set is quiet.
    deadline = time.monotonic() + 15
    seen, since = None, None
    while time.monotonic() < deadline:
        if any(p.poll() is not None for p in procs):
            raise RuntimeError('server exited during startup')
        try:
            state = [routes(k, i) for i, k in enumerate(kinds)]
        except (OSError, AttributeError, KeyError, ValueError):
            state = None
        if state and all(peers == 1 for peers, _ in state):
            if state != seen:
                seen, since = state, time.monotonic()
            elif time.monotonic() - since >= stable:
                return
        else:
            seen = None
        time.sleep(.05)
    raise RuntimeError('route did not form and settle within 15 s')


def cpu(pid):
    fields = pathlib.Path(f'/proc/{pid}/stat').read_text().split()
    return (int(fields[13]) + int(fields[14])) / os.sysconf('SC_CLK_TCK')


def invoke(args):
    cmd = ['taskset', '-c', CLIENT_CPUS, BENCH, '-url', f'nats://127.0.0.1:{CLIENT[0]}',
           '-suburl', f'nats://127.0.0.1:{CLIENT[1]}']
    for k, v in args.items():
        cmd += ['-' + k, str(v)]
    p = subprocess.run(cmd, capture_output=True, text=True, timeout=120)
    if p.returncode:
        raise RuntimeError(p.stderr[-2000:])
    return json.loads(p.stdout)


results = []
for repeat in range(int(os.environ.get('REPEATS', '3'))):
    for name, args in CASES:
        for topology in (TOPOLOGIES if repeat % 2 == 0 else TOPOLOGIES[::-1]):
            kinds = topology.split('-')
            for port in CLIENT + ROUTE + MONITOR:
                with socket.socket() as s:
                    if s.connect_ex(('127.0.0.1', port)) == 0:
                        raise RuntimeError(f'Port {port} already in use')
            logs = [(OUT / f'{name}-{repeat}-{topology}-{n}.log').open('w') for n in 'AB']
            procs = [start(k, i, logs[i]) for i, k in enumerate(kinds)]
            try:
                wait_routes(kinds, procs)
                warm = dict(args)
                warm['msgs'] = 10 if args.get('mode') == 'rtt' else min(args['msgs'], 10000)
                invoke(warm)
                time.sleep(.1)
                before = [cpu(p.pid) for p in procs]
                result = invoke(args)
                after = [cpu(p.pid) for p in procs]
                result.update(topology=topology, case=name, repeat=repeat,
                              server_cpu_seconds=[round(b - a, 2) for a, b in zip(before, after)])
            except Exception as exc:
                result = dict(topology=topology, case=name, repeat=repeat, error=str(exc))
            finally:
                for p in procs:
                    p.terminate()
                for p in procs:
                    try:
                        p.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        p.kill(); p.wait()
                for log in logs:
                    log.close()
            results.append(result)
            (OUT / 'results.json').write_text(json.dumps(results, indent=2) + '\n')
            print(json.dumps(result), flush=True)
