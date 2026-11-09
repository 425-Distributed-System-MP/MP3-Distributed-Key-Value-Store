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
BINARY = "/tmp/mp3-benchmark-eventual"
MODE = "eventual-noRR"
CONFIGURATION = {}


def remote(vm, command, timeout=30):
    result = subprocess.run(SSH + [f"vm{vm}", command], text=True, capture_output=True, timeout=timeout)
    if result.returncode:
        raise RuntimeError(f"vm{vm}: {result.stderr.strip()} {result.stdout.strip()}")
    return result.stdout


def check_idle():
    code = r'''import os,subprocess,json
lines=subprocess.check_output(["ps","-u",str(os.getuid()),"-o","args="],text=True).splitlines()
active=[s for s in lines if s.startswith("/tmp/mp3-benchmark") or (s.split() and (s.split()[0].endswith("/exe/benchmark") or s.split()[0].endswith("/exe/preload")))]
print(json.dumps(active))'''
    def inspect(vm):
        return vm, json.loads(remote(vm, "python3 -c " + shlex.quote(code)))
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        results = dict(pool.map(inspect, range(1, 11)))
    busy = {vm: active for vm, active in results.items() if active}
    if busy:
        raise RuntimeError(f"workloads are still running; finish them before deploying: {busy}")
    print("IDLE: no preload or benchmark clients on the ten VMs", flush=True)


def health(vm):
    code = r'''import pathlib,subprocess,os,json,hashlib
p=pathlib.Path.home()/"MP3-Distributed-Key-Value-Store"
def run(args):return subprocess.run(args,cwd=p,text=True,capture_output=True)
ps=run(["ps","-u",str(os.getuid()),"-o","args="]).stdout.splitlines()
active=[line for line in ps if line.startswith("/tmp/mp3-benchmark") or (line.split() and line.split()[0].endswith("/exe/benchmark")) or (line.split() and line.split()[0].endswith("/exe/preload"))]
env=dict(line.strip().split("=",1) for line in (p/".env").read_text().splitlines() if "=" in line)
mode_path=p/env["KV_DATA_DIR"]/"MODE"
mode=json.loads(mode_path.read_text())["mode"] if mode_path.exists() else "strong"
identity=(p/env["KV_DATA_DIR"]/"IDENTITY").read_text().splitlines()
pid=run(["pgrep","-u",str(os.getuid()),"-x","mp3-node"]).stdout.strip()
build=run(["go","version","-m",f"/proc/{pid}/exe"]).stdout if len(pid.split())==1 else ""
server_revision=next((line.split("vcs.revision=",1)[1].strip() for line in build.splitlines() if "vcs.revision=" in line),"")
running_hash=hashlib.sha256(pathlib.Path(f"/proc/{pid}/exe").read_bytes()).hexdigest() if len(pid.split())==1 else ""
print(json.dumps({"pid":pid,"tmux":run(["tmux","has-session","-t","mp3"]).returncode,"revision":run(["git","rev-parse","HEAD"]).stdout.strip(),"tracked_changes":run(["git","status","--porcelain","--untracked-files=no"]).stdout,"server_revision":server_revision,"server_sha256":running_hash,"server_file_sha256":hashlib.sha256((p/"mp3-node").read_bytes()).hexdigest(),"ntp":run(["timedatectl","show","-p","NTPSynchronized","--value"]).stdout.strip(),"active":active,"benchmark_sha256":hashlib.sha256(pathlib.Path("/tmp/mp3-benchmark-eventual").read_bytes()).hexdigest(),"env":env,"saved_mode":mode,"ring_digest":identity[2]}))'''
    return vm, json.loads(remote(vm, "python3 -c " + shlex.quote(code)))


def validate_cluster(results, configuration, baseline=None):
    if configuration["mode"] != MODE or set(results) != set(range(1, 11)):
        raise RuntimeError("this driver requires Eventual-noRR and all ten VMs")
    for vm, result in results.items():
        if not result["pid"] or len(result["pid"].split()) != 1 or result["tmux"] != 0:
            raise RuntimeError(f"vm{vm} server/session unavailable")
        if baseline is not None and result["pid"] != baseline[vm]:
            raise RuntimeError(f"vm{vm} server restarted; prepare a new run")
        if result["revision"] != configuration["revision"] or result["tracked_changes"] or result["ntp"] != "yes" or result["active"]:
            raise RuntimeError(f"vm{vm} revision, clock, or competing workload issue: {result}")
        if result["server_revision"] != configuration["revision"] or result["server_sha256"] != result["server_file_sha256"]:
            raise RuntimeError(f"vm{vm} running server does not match the deployed revision/binary")
        expected = {"MACHINE_ID": f"machine-{vm}", "REPLICATION_FACTOR": "5",
                    "READ_QUORUM": str(configuration["R"]), "WRITE_QUORUM": str(configuration["W"]),
                    "KV_TIMEOUT": configuration["server_timeout"], "MACHINE_PORT": "8080"}
        if any(result["env"].get(key) != value for key, value in expected.items()):
            raise RuntimeError(f"vm{vm} unexpected configuration: {result['env']}")
        if result["saved_mode"].lower() != MODE.lower():
            raise RuntimeError(f"vm{vm} mode is {result['saved_mode']}; switch to {MODE} and wait for propagation/store clearing")
        if result["benchmark_sha256"] != configuration["benchmark_sha256"] or result["ring_digest"] != configuration["ring_digest"]:
            raise RuntimeError(f"vm{vm} benchmark binary or ring changed")


def check_cluster(baseline):
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        results = dict(pool.map(health, range(1, 11)))
    validate_cluster(results, CONFIGURATION, baseline)
    return results


def prepare(args, root):
    if args.read_quorum is None or args.write_quorum is None or not 1 <= args.read_quorum <= 5 or not 1 <= args.write_quorum <= 5:
        raise RuntimeError("prepare requires --read-quorum and --write-quorum, each between 1 and 5")
    if root.exists():
        raise RuntimeError("run directory already exists; choose a new Eventual run name")
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        results = dict(pool.map(health, range(1, 11)))
    configuration = {"mode": MODE, "N": 5, "R": args.read_quorum, "W": args.write_quorum,
                     "revision": results[1]["revision"], "binary": BINARY,
                     "server_timeout": results[1]["env"]["KV_TIMEOUT"],
                     "benchmark_sha256": results[1]["benchmark_sha256"], "ring_digest": results[1]["ring_digest"]}
    validate_cluster(results, configuration)
    root.mkdir(parents=True, exist_ok=False)
    (root / "configuration.json").write_text(json.dumps(configuration, indent=2) + "\n")
    (root / "preflight.json").write_text(json.dumps([{"vm": vm, **r} for vm, r in sorted(results.items())], indent=2) + "\n")
    print(f"PREPARED {args.run}: {MODE}, N=5, R={args.read_quorum}, W={args.write_quorum}; ten healthy nodes", flush=True)


def validate_preload(manifest, configuration):
    expected = {"requested_keys": 100000, "value_bytes": 1024, "prefix": "bench", "seed": 425}
    if (not manifest.get("complete") or manifest.get("verified_keys") != 100000
            or manifest.get("verified_replica_copies") != 500000
            or manifest.get("ring_digest") != configuration["ring_digest"]
            or any(manifest.get("settings", {}).get(k) != v for k, v in expected.items())):
        raise RuntimeError("preload must verify all 100,000 bench keys / 500,000 replica copies for this ring before measuring")


def stop_clients(processes, trial):
    code = '''import os,pathlib,signal
for path in pathlib.Path("/proc").iterdir():
 if not path.name.isdigit():continue
 try:
  if path.stat().st_uid!=os.getuid():continue
  args=(path/"cmdline").read_bytes().split(bytes([0]))
  if args and args[0]==b"/tmp/mp3-benchmark-eventual" and TRIAL.encode() in args:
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
    global CONFIGURATION
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", required=True)
    parser.add_argument("--prepare", action="store_true")
    parser.add_argument("--check", action="store_true", help="check prepared environment without starting a workload")
    parser.add_argument("--check-idle", action="store_true", help="refuse deployment while benchmark/preload clients are running")
    parser.add_argument("--read-quorum", type=int)
    parser.add_argument("--write-quorum", type=int)
    parser.add_argument("--clients", type=int, default=1)
    parser.add_argument("--duration", type=int, default=180)
    parser.add_argument("--point")
    parser.add_argument("--seed", type=int, default=425)
    args = parser.parse_args()
    if args.clients not in [1, 2, 4, 8, 10] or args.duration < 1:
        raise RuntimeError("invalid client count or duration")
    root = pathlib.Path("demo/test-results") / args.run
    if not args.run.startswith("eventual-") or pathlib.Path(args.run).name != args.run:
        raise RuntimeError("use a separate --run directory name starting with eventual-")
    if args.check_idle:
        if args.prepare or args.check or args.point:
            raise RuntimeError("check-idle cannot be combined with another action")
        check_idle()
        return
    if args.prepare:
        if args.check or args.point:
            raise RuntimeError("prepare cannot be combined with check or a measurement point")
        prepare(args, root)
        return
    CONFIGURATION = json.loads((root / "configuration.json").read_text())
    if CONFIGURATION["mode"] != MODE:
        raise RuntimeError("this is not an Eventual-noRR run")
    initial = json.loads((root / "preflight.json").read_text())
    baseline = {r["vm"]: r["pid"] for r in initial}
    before = check_cluster(baseline)
    if args.check:
        print(f"CHECKED {args.run}: ten healthy {MODE} nodes", flush=True)
        return
    if not args.point or args.point in [".", ".."] or pathlib.Path(args.point).name != args.point:
        raise RuntimeError("point must be a directory name without path separators")
    validate_preload(json.loads((root / "preload-manifest.json").read_text()), CONFIGURATION)
    point = root / args.point
    point.mkdir(parents=True, exist_ok=False)
    (point / "health-before.json").write_text(json.dumps(before, indent=2) + "\n")
    scheduled = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=20)).replace(microsecond=0)
    start_at = scheduled.isoformat(timespec="seconds").replace("+00:00", "Z")
    trial = f"{args.run}-{args.point}"
    processes = []
    remote_point = f"demo/test-results/{args.run}/{args.point}"
    metadata = {"trial": trial, "clients": args.clients, "duration_seconds": args.duration,
                "seed": args.seed, "start_at": start_at, **CONFIGURATION,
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
