#!/usr/bin/env python3
"""Exercise existing mp3-node builds on vm1..vm10; never pull or build code."""

import base64
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import queue
import re
import shlex
import subprocess
import threading
import time
import traceback


ROOT = Path(__file__).resolve().parents[2]
RUN = datetime.now(timezone.utc).strftime("strong-%Y%m%dT%H%M%SZ")
OUT = ROOT / "demo" / "test-results" / RUN
OUT.mkdir(parents=True)
REMOTE = f"/tmp/mp3-{RUN}"
REPO = os.environ.get("REPO_DIR", "MP3-Distributed-Key-Value-Store")
PROMPT = "Enter command (Press Enter to continue, or type :q to quit):"
HOSTS = [f"fa26-cs425-{7600+i}.cs.illinois.edu:8080" for i in range(1, 11)]
NODES = {}
RESULTS = []
EVENTS = []
HISTORIES = []
GUARD = threading.Lock()


def parallel(fn, items):
    with ThreadPoolExecutor(max_workers=10) as pool:
        return list(pool.map(fn, items))


def ssh(vm, code, timeout=30):
    p = subprocess.run(["ssh", f"vm{vm}", "python3 -"], input=code,
                       text=True, capture_output=True, timeout=timeout)
    if p.returncode:
        raise RuntimeError(f"vm{vm}: {p.stderr.strip()} {p.stdout[-500:]}")
    return json.loads(p.stdout)


def remote(vm, body):
    return ssh(vm, "import pathlib,json,hashlib,os,signal,subprocess,time\n" + body)


def record(event):
    with GUARD:
        EVENTS.append(event)
        with (OUT / "operations.jsonl").open("a") as f:
            f.write(json.dumps(event) + "\n")


class Node:
    def __init__(self, vm):
        self.vm = vm
        self.lock = threading.Lock()
        self.lines = queue.Queue()
        self.pid = None
        command = f"cd {shlex.quote(REPO)} && printf 'TEST_PID=%s\\n' \"$$\" && exec ./mp3-node"
        self.proc = subprocess.Popen(["ssh", f"vm{vm}", command], stdin=subprocess.PIPE,
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                     text=True, bufsize=1)
        threading.Thread(target=self.pump, daemon=True).start()
        deadline = time.monotonic() + 20
        startup = []
        while time.monotonic() < deadline:
            line = self.lines.get(timeout=20)
            if line is None:
                raise RuntimeError(f"vm{vm} exited during startup: {startup[-10:]}")
            startup.append(line)
            if line.startswith("TEST_PID="):
                self.pid = int(line.split("=", 1)[1])
            if line == PROMPT:
                assert self.pid is not None
                return
        raise TimeoutError(f"vm{vm} startup timed out")

    def pump(self):
        with (OUT / f"vm{self.vm}.log").open("a") as log:
            log.write("\n=== process start ===\n")
            for line in self.proc.stdout:
                log.write(line)
                log.flush()
                self.lines.put(re.sub(r"\x1b\[[0-9;]*m", "", line).rstrip("\r\n"))
        self.lines.put(None)

    def command(self, text):
        with self.lock:
            while True:
                try:
                    self.lines.get_nowait()
                except queue.Empty:
                    break
            start = time.monotonic_ns()
            self.proc.stdin.write(text + "\n")
            self.proc.stdin.flush()
            output = []
            deadline = time.monotonic() + 18
            while time.monotonic() < deadline:
                line = self.lines.get(timeout=max(0.1, deadline - time.monotonic()))
                if line is None:
                    raise RuntimeError(f"vm{self.vm} process exited: {output[-10:]}")
                if line == PROMPT:
                    event = {"vm": self.vm, "command": text, "start_ns": start,
                             "end_ns": time.monotonic_ns(), "output": "\n".join(output)}
                    record(event)
                    return event
                output.append(line)
            raise TimeoutError(f"vm{self.vm} command timeout: {text}")


def start(vm):
    NODES[vm] = Node(vm)
    print(f"READY vm{vm}", flush=True)


def kill(vm):
    node = NODES[vm]
    result = remote(vm, f"pid={node.pid}\n"
                    f"assert pathlib.Path('/proc/'+str(pid)+'/exe').resolve()==pathlib.Path({REPO!r}).expanduser().resolve()/'mp3-node'\n"
                    "os.kill(pid,signal.SIGKILL)\nprint(json.dumps({'killed':pid}))")
    node.proc.wait(timeout=10)
    record({"action": "SIGKILL", "vm": vm, **result})
    del NODES[vm]


def replicas(key):
    ordered = sorted(HOSTS, key=lambda x: hashlib.sha256(x.encode()).hexdigest())
    kid = hashlib.sha256(key.encode()).hexdigest()
    index = next((i for i, h in enumerate(ordered)
                  if hashlib.sha256(h.encode()).hexdigest() >= kid), len(ordered))
    return [HOSTS.index(ordered[(index+j) % 10])+1 for j in range(5)]


def fingerprint(vm, path):
    return remote(vm, f"p=pathlib.Path({path!r})\n"
                  "print(json.dumps({'exists':p.exists(), 'size':p.stat().st_size if p.exists() else None,"
                  "'sha256':hashlib.sha256(p.read_bytes()).hexdigest() if p.exists() else None}))")


def write_file(vm, path, value):
    encoded = base64.b64encode(value).decode()
    return remote(vm, "import base64\n" + f"p=pathlib.Path({path!r});p.parent.mkdir(parents=True,exist_ok=True)\n"
                  f"p.write_bytes(base64.b64decode({encoded!r}))\nprint(json.dumps({{'written':str(p)}}))")


def version(text):
    match = re.search(r"version=\((\d+),([^)]*)\)", text)
    assert match, text
    return int(match[1]), match[2]


def put(vm, key, value=None, path=None, ok=True):
    if path is None:
        path = f"{REMOTE}/input-{hashlib.sha256(value).hexdigest()}"
        write_file(vm, path, value)
    event = NODES[vm].command(f"put {key} {path}")
    if ok:
        assert f"put {key} completed OK" in event["output"], event
        acks = re.search(r"acknowledgers=([^\n]+)", event["output"])
        assert acks, event
        acks = re.findall(r"[A-Za-z0-9.-]+:\d+", acks[1])
        assert len(acks) == len(set(acks)) == 3
        assert set(acks) <= {HOSTS[i-1] for i in replicas(key)}
        event.update(kind="put", key=key, version=version(event["output"]),
                     value_hash=hashlib.sha256(value).hexdigest() if value is not None else None,
                     acknowledgers=acks)
    else:
        assert "put ERROR:" in event["output"] and "completed OK" not in event["output"], event
    return event


def get(vm, key, expected=None, missing=False, error=False, replica=None):
    path = f"{REMOTE}/out-{time.monotonic_ns()}-{vm}"
    prefix = "getfromreplica" if replica else "get"
    command = f"getfromreplica {HOSTS[replica-1]} {key} {path}" if replica else f"get {key} {path}"
    if missing or error:
        write_file(vm, path, b"existing-output-must-survive")
    event = NODES[vm].command(command)
    data = fingerprint(vm, path)
    event.update(kind="get", key=key, file=data)
    if error:
        assert f"{prefix} ERROR:" in event["output"], event
        assert "completed NOT_FOUND" not in event["output"] and "completed OK" not in event["output"], event
        assert data["sha256"] == hashlib.sha256(b"existing-output-must-survive").hexdigest()
        assert (event["end_ns"]-event["start_ns"])/1e9 < 9
    elif missing:
        assert f"{prefix} completed NOT_FOUND" in event["output"], event
        assert data["sha256"] == hashlib.sha256(b"existing-output-must-survive").hexdigest()
        event.update(found=False, value_hash=None, version=version(event["output"]))
    else:
        assert f"{prefix} completed OK" in event["output"], event
        assert data["exists"]
        if expected is not None:
            assert data["sha256"] == hashlib.sha256(expected).hexdigest(), event
        event.update(found=True, value_hash=data["sha256"], version=version(event["output"]))
    return event


def read_all(key, value=None, nodes=None):
    return parallel(lambda vm: get(vm, key, value), sorted(NODES) if nodes is None else nodes)


def linearizable(history, initial):
    predecessors = [sum(1 << j for j, prior in enumerate(history)
                        if prior["end_ns"] < op["start_ns"]) for op in history]
    @lru_cache(None)
    def visit(mask, value):
        if mask == (1 << len(history))-1:
            return ()
        for i, op in enumerate(history):
            if mask & (1 << i) or predecessors[i] & ~mask:
                continue
            if op["kind"] == "get" and op["value_hash"] != value:
                continue
            suffix = visit(mask | (1 << i), op["value_hash"] if op["kind"] == "put" else value)
            if suffix is not None:
                return (i,)+suffix
        return None
    return visit(0, initial)


def case(name, fn):
    begin = time.monotonic()
    try:
        detail = fn()
        result = {"name":name,"status":"PASS","seconds":round(time.monotonic()-begin,3),"details":detail}
    except Exception:
        result = {"name":name,"status":"FAIL","seconds":round(time.monotonic()-begin,3),"error":traceback.format_exc()}
    RESULTS.append(result)
    (OUT/"results.json").write_text(json.dumps(RESULTS,indent=2))
    print(json.dumps(result),flush=True)
    return result["status"] == "PASS"


def handoff_to_tmux():
    """Keep the tested cluster available after the controlling SSH sessions end."""
    def transfer(vm):
        pid=NODES[vm].pid
        code="import socket,shlex\n"+f"repo=pathlib.Path({REPO!r}).expanduser().resolve()\npid={pid}\n"
        code+="p=pathlib.Path('/proc/'+str(pid)+'/exe')\n"
        code+="if p.exists():\n assert p.resolve()==repo/'mp3-node'\n os.kill(pid,signal.SIGTERM)\n"
        code+="deadline=time.monotonic()+5\nwhile pathlib.Path('/proc/'+str(pid)).exists() and time.monotonic()<deadline: time.sleep(.05)\n"
        code+="assert not pathlib.Path('/proc/'+str(pid)).exists(),'old test process did not stop'\n"
        code+=f"session='mp3'\nif subprocess.run(['tmux','has-session','-t',session],capture_output=True).returncode==0: session={('mp3-'+RUN)!r}\n"
        code+="subprocess.run(['tmux','new-session','-d','-s',session,'-c',str(repo),'exec '+shlex.quote(str(repo/'mp3-node'))],check=True)\n"
        code+="deadline=time.monotonic()+10\nwhile True:\n try:\n  socket.create_connection(('127.0.0.1',8080),timeout=.5).close();break\n except OSError:\n  if time.monotonic()>deadline: raise\n  time.sleep(.1)\n"
        code+="pids=subprocess.check_output(['pgrep','-u',str(os.getuid()),'-x','mp3-node'],text=True).split()\nassert len(pids)==1,pids\n"
        code+="print(json.dumps({'vm':"+str(vm)+",'pid':int(pids[0]),'session':session}))"
        return remote(vm,code)
    state=parallel(transfer,sorted(NODES))
    if any(r['name'].startswith('TC11 ') and r['status']=='PASS' for r in RESULTS):
        def probe(item):
            vm=item['vm']
            path=f'{REMOTE}/handoff-read-{vm}'
            command=f'get {RUN}-durable {path}'
            code=f"target={item['session']!r}+':0.0'\np=pathlib.Path({path!r})\n"
            code+=f"subprocess.run(['tmux','send-keys','-t',target,'-l','--',{command!r}],check=True)\n"
            code+="subprocess.run(['tmux','send-keys','-t',target,'Enter'],check=True)\n"
            code+="deadline=time.monotonic()+12\nwhile not p.exists() and time.monotonic()<deadline: time.sleep(.1)\n"
            code+="assert p.exists(),'handoff get did not produce its output file'\n"
            code+="print(json.dumps({'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}))"
            result=remote(vm,code)
            assert result['sha256']==hashlib.sha256(b'writer after restart\n').hexdigest(),result
            return {**item,**result,'read_after_handoff':'PASS'}
        state=parallel(probe,state)
    (OUT/'final-cluster.json').write_text(json.dumps(state,indent=2))
    print('RESTORED persistent tmux sessions on all tested VMs',flush=True)
    return state


def main():
    print(f"RUN={RUN}\nRESULTS={OUT}",flush=True)
    # Negative controls ensure the checker rejects stale and future reads.
    assert linearizable([{'kind':'put','start_ns':1,'end_ns':2,'value_hash':'new'},
                         {'kind':'get','start_ns':3,'end_ns':4,'value_hash':'old'}],'old') is None
    assert linearizable([{'kind':'get','start_ns':1,'end_ns':2,'value_hash':'new'},
                         {'kind':'put','start_ns':3,'end_ns':4,'value_hash':'new'}],'old') is None
    assert linearizable([{'kind':'put','start_ns':1,'end_ns':4,'value_hash':'new'},
                         {'kind':'get','start_ns':2,'end_ns':3,'value_hash':'old'}],'old') is not None
    def preflight(vm):
        return remote(vm, f"repo=pathlib.Path({REPO!r}).expanduser().resolve()\n"
            "def run(a):\n p=subprocess.run(a,cwd=repo,capture_output=True,text=True);return p.stdout.strip()\n"
            "env=dict(line.split('=',1) for line in (repo/'.env').read_text().splitlines() if '=' in line)\n"
            "print(json.dumps({'vm':"+str(vm)+",'repo':str(repo),'branch':run(['git','branch','--show-current']),"
            "'commit':run(['git','rev-parse','HEAD']),'tracked_diff':run(['git','diff','HEAD','--name-only']),"
            "'processes':run(['pgrep','-u',str(os.getuid()),'-x','mp3-node']),"
            "'binary_sha256':hashlib.sha256((repo/'mp3-node').read_bytes()).hexdigest(),"
            "'binary_info':run(['go','version','-m',str(repo/'mp3-node')]),"
            "'machines_sha256':hashlib.sha256((repo/'config/machines.json').read_bytes()).hexdigest(),"
            "'env':{k:env.get(k) for k in ['MACHINE_ID','MACHINE_PORT','INTRODUCER_ID','KV_DATA_DIR','KV_TIMEOUT']}}))")
    metadata=parallel(preflight,range(1,11))
    (OUT/"metadata.json").write_text(json.dumps(metadata,indent=2))
    assert len({m['commit'] for m in metadata})==1
    assert len({m['machines_sha256'] for m in metadata})==1
    for m in metadata:
        assert m['branch']=='mathew/strong-consistency' and not m['tracked_diff'], m
        assert not m['processes'], f"vm{m['vm']} already has a running node; refusing a duplicate"
        assert m['env']['MACHINE_PORT']=='8080',m
    parallel(lambda vm:remote(vm,f"pathlib.Path({REMOTE!r}).mkdir(parents=True,exist_ok=True)\nprint(json.dumps({{'ready':True}}))"),range(1,11))
    parallel(start,range(1,11))
    def health():
        modes=parallel(lambda vm: NODES[vm].command('consistency_mode strong'),range(1,11))
        assert all('consistency_mode completed strong' in r['output'] for r in modes),modes
        for attempt in range(12):
            rows=parallel(lambda vm:NODES[vm].command('list_mem_ids'),range(1,11))
            if all(r['output'].count('up=true')==10 for r in rows):
                for row in rows:
                    ids=re.findall(r'nodeID=([0-9a-f]+)',row['output'])
                    assert len(ids)==10 and ids==sorted(ids)
                return {'nodes':10,'members_per_node':10,'mode':'strong'}
            time.sleep(.5)
        raise AssertionError(rows)
    assert case('TC01 cluster Strong mode and fixed membership',health)

    key=RUN+'-sequential'
    value=b'first value\x00\xff\n'
    def sequential():
        coordinator=next(i for i in range(1,11) if i not in replicas(key))
        first=put(coordinator,key,value)
        first_reads=read_all(key,value)
        assert all(r['version']>=first['version'] for r in first_reads)
        second=put(7,key,b'overwritten value\n')
        assert second['version']>first['version']
        assert all(r['version']==second['version'] for r in read_all(key,b'overwritten value\n'))
        return {'key':key,'non_replica_coordinator':coordinator,'replicas':replicas(key),'first_version':first['version'],'second_version':second['version'],'reads':20}
    case('TC02 cross-VM read-after-write and overwrite',sequential)
    case('TC03 NOT_FOUND preserves existing output',lambda:get(1,RUN+'-missing',missing=True))
    def payloads():
        for name,payload in [('empty',b''),('binary-1MiB',bytes(range(256))*4096)]:
            k=RUN+'-'+name
            put(2,k,payload)
            read_all(k,payload)
        put(2,RUN+'-oversized',b'x'*(1048576+1),ok=False)
        get(9,RUN+'-oversized',missing=True)
        return {'payloads':['0 bytes','1 MiB with all byte values'],'oversized_rejected':1048577,'reads':20}
    case('TC04 empty, binary, maximum-size and oversized values',payloads)
    def direct_replicas():
        reps=replicas(key)
        rows=parallel(lambda vm:get(vm,key,b'overwritten value\n',replica=vm),reps)
        assert len({r['version'] for r in rows})==1
        outsider=next(i for i in range(1,11) if i not in reps)
        get(1,key,error=True,replica=outsider)
        ls=NODES[1].command('ls '+key)
        assert all(HOSTS[i-1] in ls['output'] for i in reps)
        return {'replicas':reps,'non_replica_rejected':outsider,'version':rows[0]['version']}
    case('TC05 direct replica reads and placement',direct_replicas)
    def multiput():
        k=RUN+'-multiput'
        result=NODES[1].command('multiput('+k+', '+', '.join(f'machine-{i}' for i in range(1,11))+')')
        assert 'multiput completed' in result['output'] and 'ERROR' not in result['output'],result
        versions=[(int(c),w) for c,w in re.findall(r'version=\((\d+),([^)]*)\)',result['output'])]
        assert len(versions)==len(set(versions))==10,result
        rows=read_all(k)
        assert all(r['version']==max(versions) and r['file']['size']==1024 for r in rows)
        assert len({r['value_hash'] for r in rows})==1
        return {'key':k,'successful_writers':10,'versions':versions,'final_version':max(versions),'final_sha256':rows[0]['value_hash']}
    case('TC06 ten concurrent writers through multiput',multiput)
    def histories():
        for trial in range(5):
            k=f'{RUN}-history-{trial}'
            seed=f'{RUN}/seed/{trial}'.encode()
            put(1,k,seed)
            tasks=[]
            for vm in range(1,11):
                payload=f'{RUN}/trial/{trial}/vm/{vm}'.encode()
                path=f'{REMOTE}/history-{trial}-{vm}'
                if vm%2:
                    write_file(vm,path,payload)
                tasks.append((vm,payload,path))
            barrier=threading.Barrier(10)
            def op(task):
                vm,payload,path=task
                barrier.wait()
                return put(vm,k,payload,path=path) if vm%2 else get(vm,k)
            history=parallel(op,tasks)
            writes=[r for r in history if r['kind']=='put']
            assert len({r['version'] for r in writes})==5
            winner=max(writes,key=lambda r:r['version'])
            final=get(10,k)
            assert final['value_hash']==winner['value_hash'] and final['version']==winner['version']
            history.append(final)
            order=linearizable(history,hashlib.sha256(seed).hexdigest())
            HISTORIES.append({'trial':trial,'key':k,'initial_hash':hashlib.sha256(seed).hexdigest(),'operations':history,'valid_order':order})
            (OUT/'histories.json').write_text(json.dumps(HISTORIES,indent=2))
            assert order is not None,history
        return {'histories':5,'concurrent_operations_per_history':10,'post_history_reads':5,'total_checked_operations':55,'checker':'independent sequential value-register DFS with real-time precedence'}
    case('TC07 concurrent reads/writes checked for linearizability',histories)

    failure_key=RUN+'-failure'
    baseline=b'before replicas crash\n'
    latest=b'written with two replicas down\n'
    put(1,failure_key,baseline)
    read_all(failure_key,baseline)
    reps=replicas(failure_key)
    stopped=reps[:2]
    third=reps[2]
    alive=lambda:[i for i in sorted(NODES)]
    def two_failures():
        parallel(kill,stopped)
        time.sleep(3.2)
        coordinator=next(i for i in alive() if i not in reps)
        write=put(coordinator,failure_key,latest)
        rows=read_all(failure_key,latest)
        assert all(r['version']==write['version'] for r in rows)
        assert set(write['acknowledgers'])=={HOSTS[i-1] for i in reps if i not in stopped}
        return {'replicas':reps,'SIGKILL':stopped,'live_cluster_nodes':len(NODES),'write_version':write['version'],'acknowledgers':write['acknowledgers']}
    case('TC08 read/write availability with two fixed replicas down',two_failures)
    def three_failures():
        kill(third)
        clients=alive()[:3]
        absent=next(f'{RUN}-absent-minority-{i}' for i in range(10000)
                    if replicas(f'{RUN}-absent-minority-{i}')==reps)
        jobs=[lambda:get(clients[0],failure_key,error=True),
              lambda:get(clients[1],absent,error=True),
              lambda:put(clients[2],failure_key,b'must not report success',ok=False)]
        rows=parallel(lambda job:job(),jobs)
        assert len(NODES)==7
        return {'SIGKILL':stopped+[third],'live_cluster_nodes':7,'remaining_key_replicas':2,'absent_key':absent,'absent_replicas':replicas(absent),'errors':[r['output'] for r in rows]}
    case('TC09 minority rejects reads, NOT_FOUND, and writes',three_failures)
    def writeback():
        parallel(start,stopped+[third])
        before=parallel(lambda vm:get(vm,failure_key,replica=vm),reps)
        stale=[r['vm'] for r in before if r['value_hash']!=hashlib.sha256(latest).hexdigest()]
        assert set(stopped)<=set(stale),{'expected_stale':stopped,'actual_stale':stale}
        # Force the write-back quorum to include both stale replicas.
        # Success guarantees a quorum, not immediate agreement on all five.
        temporarily_down=reps[3:]
        parallel(kill,temporarily_down)
        try:
            chosen=get(stopped[0],failure_key,latest)
            quorum=stopped+[third]
            after=parallel(lambda vm:get(vm,failure_key,latest,replica=vm),quorum)
            assert all(r['version']==chosen['version'] for r in after)
        finally:
            parallel(start,temporarily_down)
        final=parallel(lambda vm:get(vm,failure_key,latest,replica=vm),reps)
        return {'recovered_nodes':stopped+[third],'stale_before_get':stale,'forced_quorum':quorum,'read_version':chosen['version'],'replicas_matching_after_restore':len(final)}
    case('TC10 read write-back repairs recovered stale replicas',writeback)
    durable_key=RUN+'-durable'
    durable_value=b'persist across all processes SIGKILL\x00\xff'
    durable=put(1,durable_key,durable_value)
    read_all(durable_key,durable_value)
    def recovery():
        parallel(kill,list(NODES))
        parallel(start,range(2,11))
        rows=read_all(durable_key,durable_value)
        assert all(r['version']==durable['version'] for r in rows)
        start(1)
        updated=put(1,durable_key,b'writer after restart\n')
        assert updated['version']>durable['version']
        final=read_all(durable_key,b'writer after restart\n')
        assert all(r['version']==updated['version'] for r in final)
        return {'SIGKILL_nodes':10,'restarted_without_introducer':list(range(2,11)),'recovered_version':durable['version'],'same_writer_new_version':updated['version'],'final_running_nodes':10}
    case('TC11 full-cluster crash recovery and introducer-down startup',recovery)
    case('TC12 final cluster membership and Strong mode',health)
    (OUT/'summary.json').write_text(json.dumps({'run':RUN,'results':RESULTS,'running_nodes':sorted(NODES)},indent=2))
    print(f"FINISHED {sum(r['status']=='PASS' for r in RESULTS)}/{len(RESULTS)} cases passed",flush=True)
    handoff_to_tmux()
    return 0 if all(r['status']=='PASS' for r in RESULTS) else 1


if __name__=='__main__':
    try:
        raise SystemExit(main())
    except Exception:
        (OUT/'fatal.txt').write_text(traceback.format_exc())
        traceback.print_exc()
        if NODES:
            try:
                handoff_to_tmux()
            except Exception:
                (OUT/'handoff-error.txt').write_text(traceback.format_exc())
                traceback.print_exc()
        raise SystemExit(1)
