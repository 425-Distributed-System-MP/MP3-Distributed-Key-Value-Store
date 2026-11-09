import argparse
import concurrent.futures
import datetime
import hashlib
import json
import os
import pathlib
import shlex
import subprocess
import sys
import time

SSH = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=30"]
REPO = "MP3-Distributed-Key-Value-Store"
BINARY = "/tmp/mp3-benchmark-f12c81a"
REVISION = "f12c81acfe1426552f66848b0ab7e3ade55ed1ba"


def remote(vm, command, timeout=30):
    result = subprocess.run(SSH + [f"vm{vm}", command], text=True, capture_output=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"vm{vm}: {result.stderr.strip()} {result.stdout.strip()}")
    return result.stdout


def health(vm):
    code = r'''import pathlib,subprocess,os,json,hashlib
p=pathlib.Path.home()/"MP3-Distributed-Key-Value-Store"
def run(args):return subprocess.run(args,cwd=p,text=True,capture_output=True)
ps=run(["ps","-u",str(os.getuid()),"-o","args="]).stdout.splitlines()
active=[line for line in ps if line.startswith("/tmp/mp3-benchmark") or (line.split() and line.split()[0].endswith("/exe/benchmark")) or (line.split() and line.split()[0].endswith("/exe/preload"))]
print(json.dumps({"pid":run(["pgrep","-u",str(os.getuid()),"-x","mp3-node"]).stdout.strip(),"tmux":run(["tmux","has-session","-t","mp3"]).returncode,"revision":run(["git","rev-parse","HEAD"]).stdout.strip(),"ntp":run(["timedatectl","show","-p","NTPSynchronized","--value"]).stdout.strip(),"active":active,"benchmark_sha256":hashlib.sha256(pathlib.Path("/tmp/mp3-benchmark-f12c81a").read_bytes()).hexdigest()}))'''
    return vm, json.loads(remote(vm, "python3 -c " + shlex.quote(code)))


def check_cluster(baseline):
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        results = dict(pool.map(health, range(1, 11)))
    for vm, result in results.items():
        if result["pid"] != baseline[vm] or not result["pid"] or result["tmux"] != 0:
            raise RuntimeError(f"vm{vm} server/session changed: {result}")
        if result["revision"] != REVISION or result["ntp"] != "yes" or result["active"]:
            raise RuntimeError(f"vm{vm} configuration or competing workload issue: {result}")
    if len({r["benchmark_sha256"] for r in results.values()}) != 1:
        raise RuntimeError("benchmark binaries differ")
    return results


def stop_clients(processes, trial):
    code = '''import os,pathlib,signal
for path in pathlib.Path("/proc").iterdir():
 if not path.name.isdigit():continue
 try:
  if path.stat().st_uid!=os.getuid():continue
  args=(path/"cmdline").read_bytes().split(b"\\0")
  if args and args[0].startswith(b"/tmp/mp3-benchmark") and TRIAL.encode() in args:
   os.kill(int(path.name),signal.SIGTERM)
 except (FileNotFoundError,ProcessLookupError,PermissionError):pass
'''.replace("TRIAL", repr(trial))
    for vm, process, log in processes:
        if process.poll() is None:
            try:
                remote(vm, "python3 -c " + shlex.quote(code))
            except Exception as error:
                print(f"Unable to cancel vm{vm}: {error}", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", required=True)
    parser.add_argument("--clients", type=int, required=True)
    parser.add_argument("--duration", type=int, default=180)
    parser.add_argument("--point", required=True)
    parser.add_argument("--seed", type=int, default=425)
    args = parser.parse_args()
    if args.clients not in [1, 2, 4, 8, 10] or args.duration < 1:
        raise RuntimeError("invalid client count or duration")
    root = pathlib.Path("demo/test-results") / args.run
    point = root / args.point
    point.mkdir(parents=True, exist_ok=False)
    initial = json.loads((root / "preflight.json").read_text())
    baseline = {r["vm"]: r["pid"] for r in initial}
    before = check_cluster(baseline)
    (point / "health-before.json").write_text(json.dumps(before, indent=2) + "\n")
    scheduled = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=20)
    start_at = scheduled.isoformat(timespec="seconds").replace("+00:00", "Z")
    trial = f"{args.run}-{args.point}"
    processes = []
    remote_point = f"demo/test-results/{args.run}/{args.point}"
    metadata = {"trial": trial, "clients": args.clients, "duration_seconds": args.duration,
                "seed": args.seed, "start_at": start_at, "mode": "strong", "N": 5,
                "allocation": [f"vm{i}" for i in range(1, args.clients + 1)]}
    (point / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    try:
        for vm in range(1, args.clients + 1):
            command = [BINARY, "-clients", "1", "-client-id", f"vm{vm}", "-duration", f"{args.duration}s",
                       "-seed", str(args.seed), "-run-id", trial, "-start-at", start_at,
                       "-keys", "100000", "-prefix", "bench", "-value-size", "1024", "-timeout", "10s",
                       "-output", f"{remote_point}/vm{vm}"]
            remote_command = (f"cd {shlex.quote(REPO)} && mkdir -p {shlex.quote(remote_point)} && "
                              + shlex.join(command) + f" > {shlex.quote(remote_point + f'/vm{vm}.console.log')} 2>&1")
            log = (point / f"vm{vm}.ssh.log").open("w")
            process = subprocess.Popen(SSH + [f"vm{vm}", remote_command], stdout=log, stderr=subprocess.STDOUT)
            processes.append((vm, process, log))
        time.sleep(3)
        with concurrent.futures.ThreadPoolExecutor(max_workers=args.clients) as pool:
            ready = list(pool.map(lambda vm: remote(vm, "head -n 1 " + shlex.quote(f"{REPO}/{remote_point}/vm{vm}.console.log")), range(1, args.clients + 1)))
        if any(not line.startswith("READY:") for line in ready):
            raise RuntimeError(f"clients not ready before scheduled start: {ready}")
        if datetime.datetime.now(datetime.timezone.utc) >= scheduled:
            raise RuntimeError("readiness check missed scheduled start")
        print(f"READY {args.point}: {args.clients} distributed client(s), start {start_at}, duration {args.duration}s", flush=True)
        next_progress = time.monotonic()
        while True:
            codes = [p.poll() for _, p, _ in processes]
            if any(code is not None and code != 0 for code in codes):
                raise RuntimeError(f"benchmark client failure: {codes}")
            if all(code is not None for code in codes):
                break
            elapsed = (datetime.datetime.now(datetime.timezone.utc) - scheduled).total_seconds()
            if elapsed > args.duration + 30:
                raise RuntimeError("clients exceeded workload plus drain timeout")
            if time.monotonic() >= next_progress:
                print(f"PROGRESS {args.point}: elapsed={max(0,elapsed):.1f}s/{args.duration}s, finished={sum(c is not None for c in codes)}/{args.clients}", flush=True)
                next_progress = time.monotonic() + 30
            time.sleep(1)
    except BaseException:
        stop_clients(processes, trial)
        raise
    finally:
        for _, process, log in processes:
            log.close()
    for vm, _, _ in processes:
        subprocess.run(["scp", "-q", "-r", f"vm{vm}:{REPO}/{remote_point}/vm{vm}", str(point)], check=True, timeout=90)
        subprocess.run(["scp", "-q", f"vm{vm}:{REPO}/{remote_point}/vm{vm}.console.log", str(point)], check=True, timeout=30)
    summaries = []
    for vm, _, _ in processes:
        s = json.loads((point / f"vm{vm}/summary.json").read_text())
        if not s["complete"] or s["statistics"]["attempts"] != s["statistics"]["successful"]:
            raise RuntimeError(f"vm{vm} incomplete or unsuccessful benchmark")
        if any(c["elapsed_seconds"] < args.duration for c in s["clients"]):
            raise RuntimeError(f"vm{vm} ran too briefly")
        summaries.append(point / f"vm{vm}/summary.json")
    merge = ["go", "run", "./demo/benchmark", "merge", "-output", str(point / "summary.json")] + list(map(str, summaries))
    env = dict(os.environ, GOCACHE="/tmp/mp3-codex-go-cache")
    subprocess.run(merge, check=True, env=env)
    after = check_cluster(baseline)
    (point / "health-after.json").write_text(json.dumps(after, indent=2) + "\n")
    combined = json.loads((point / "summary.json").read_text())
    starts = [datetime.datetime.fromisoformat(c["started_utc"].replace("Z", "+00:00")) for c in combined["clients"]]
    skew = (max(starts) - min(starts)).total_seconds()
    metadata["actual_start_skew_seconds"] = skew
    metadata["valid"] = skew <= 1 and combined["complete"]
    (point / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    if not metadata["valid"]:
        raise RuntimeError(f"client start skew too large: {skew}s")
    print(json.dumps({"point":args.point,"clients":args.clients,"successful":combined["statistics"]["successful"],"throughput":combined["successful_ops_per_second"],"mean_latency_ms":combined["mean_latency_ms_all_attempts"],"start_skew_seconds":skew,"valid":True}), flush=True)


if __name__ == "__main__":
    main()
