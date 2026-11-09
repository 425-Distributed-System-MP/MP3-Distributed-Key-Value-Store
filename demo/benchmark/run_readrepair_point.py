import argparse
import concurrent.futures
import datetime
import json
import math
import os
import pathlib
import re
import shlex
import subprocess
import time

SSH = ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=30"]
REPO = "MP3-Distributed-Key-Value-Store"
BINARY = "/tmp/mp3-benchmark-readrepair"
MODES = ("eventual-noRR", "eventual-RR")
PROFILE = {"workload": "hotspot", "hot_keys": 10, "hot_probability": .99,
           "keys": 100000, "value_bytes": 1024, "prefix": "rrbench"}
CONFIGURATION = {}


def duration_seconds(value):
    match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)(ms|s|m|h)", value)
    if not match:
        raise RuntimeError("timeout must be positive with unit ms, s, m, or h (e.g. 10s)")
    seconds = float(match[1]) * {"ms": .001, "s": 1, "m": 60, "h": 3600}[match[2]]
    if not math.isfinite(seconds) or seconds <= 0:
        raise RuntimeError("timeout must be finite and positive")
    return seconds


def validate_configuration(configuration):
    expected = {"N": 5, "R": 1, "W": 1, "binary": BINARY, **PROFILE}
    if configuration.get("mode") not in MODES or any(configuration.get(k) != v for k, v in expected.items()):
        raise RuntimeError("experiment (ii) requires noRR/RR, N=5, R=W=1 and the rrbench hotspot workload")
    if duration_seconds(configuration["client_timeout"]) <= duration_seconds(configuration["server_timeout"]):
        raise RuntimeError("client RPC timeout must be greater than KV_TIMEOUT")


def validate_summary(summary, configuration, duration, seed, trial, client_id):
    expected = {**PROFILE, "clients": 1, "duration_ns": duration * 1000000000,
                "rpc_timeout_ns": round(duration_seconds(configuration["client_timeout"]) * 1000000000),
                "seed": seed, "run_id": trial, "client_id": client_id}
    if any(summary["settings"].get(k) != v for k, v in expected.items()):
        raise RuntimeError(f"{client_id}: result uses a different workload/configuration")
    counts = summary["statistics"]
    for op in ("get", "put"):
        if counts.get(f"{op}_attempts", 0) <= 0 or counts.get(f"hot_{op}_attempts", 0) + counts.get(f"cold_{op}_attempts", 0) != counts[f"{op}_attempts"]:
            raise RuntimeError(f"{client_id}: missing or inconsistent hot/cold {op} accounting")


def collect_artifacts(processes, remote_point, point):
    def collect(item):
        vm = item[0]
        errors = []
        for suffix, recursive in ((f"vm{vm}", True), (f"vm{vm}.console.log", False)):
            command = ["scp", "-q", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10"]
            if recursive:
                command.append("-r")
            try:
                subprocess.run(command + [f"vm{vm}:{REPO}/{remote_point}/{suffix}", str(point)],
                               check=True, timeout=90, capture_output=True, text=True)
            except (subprocess.SubprocessError, OSError) as error:
                errors.append(f"{suffix}: {error}")
        return errors
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        errors = [error for group in pool.map(collect, processes) for error in group]
    if errors:
        (point / "collection-errors.json").write_text(json.dumps(errors, indent=2) + "\n")
        print(f"Some artifacts remain on VMs: {errors}", flush=True)
    return errors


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
print(json.dumps({"pid":pid,"tmux":run(["tmux","has-session","-t","mp3"]).returncode,"revision":run(["git","rev-parse","HEAD"]).stdout.strip(),"tracked_changes":run(["git","status","--porcelain","--untracked-files=no"]).stdout,"server_revision":server_revision,"server_sha256":running_hash,"server_file_sha256":hashlib.sha256((p/"mp3-node").read_bytes()).hexdigest(),"ntp":run(["timedatectl","show","-p","NTPSynchronized","--value"]).stdout.strip(),"active":active,"benchmark_sha256":hashlib.sha256(pathlib.Path("/tmp/mp3-benchmark-readrepair").read_bytes()).hexdigest(),"env":env,"saved_mode":mode,"ring_digest":identity[2]}))'''
    return vm, json.loads(remote(vm, "python3 -c " + shlex.quote(code)))


def validate_cluster(results, configuration, baseline=None):
    validate_configuration(configuration)
    if set(results) != set(range(1, 11)):
        raise RuntimeError("this driver requires all ten VMs")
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
        if result["saved_mode"].lower() != configuration["mode"].lower():
            raise RuntimeError(f"vm{vm} mode is {result['saved_mode']}; switch to {configuration['mode']} and wait for propagation/store clearing")
        if result["benchmark_sha256"] != configuration["benchmark_sha256"] or result["ring_digest"] != configuration["ring_digest"]:
            raise RuntimeError(f"vm{vm} benchmark binary or ring changed")


def check_cluster(baseline):
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        results = dict(pool.map(health, range(1, 11)))
    validate_cluster(results, CONFIGURATION, baseline)
    return results


def prepare(args, root):
    if args.mode not in MODES:
        raise RuntimeError("prepare requires --mode eventual-noRR or eventual-RR")
    if root.exists():
        raise RuntimeError("run directory already exists; choose a new readrepair run name")
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        results = dict(pool.map(health, range(1, 11)))
    configuration = {"mode": args.mode, "N": 5, "R": 1, "W": 1, **PROFILE,
                     "client_timeout": args.rpc_timeout,
                     "revision": results[1]["revision"], "binary": BINARY,
                     "server_timeout": results[1]["env"]["KV_TIMEOUT"],
                     "benchmark_sha256": results[1]["benchmark_sha256"], "ring_digest": results[1]["ring_digest"]}
    validate_cluster(results, configuration)
    root.mkdir(parents=True, exist_ok=False)
    (root / "configuration.json").write_text(json.dumps(configuration, indent=2) + "\n")
    (root / "preflight.json").write_text(json.dumps([{"vm": vm, **r} for vm, r in sorted(results.items())], indent=2) + "\n")
    print(f"PREPARED {args.run}: {args.mode}, N=5, R=1, W=1; ten healthy nodes", flush=True)


def validate_preload(manifest, configuration):
    expected = {"requested_keys": 100000, "value_bytes": 1024, "prefix": "rrbench", "seed": 425}
    if (not manifest.get("complete") or manifest.get("verified_keys") != 100000
            or manifest.get("verified_replica_copies") != 500000
            or manifest.get("ring_digest") != configuration["ring_digest"]
            or any(manifest.get("settings", {}).get(k) != v for k, v in expected.items())):
        raise RuntimeError("preload must verify all 100,000 rrbench keys / 500,000 replica copies for this ring before measuring")


def stop_clients(processes, trial):
    code = '''import os,pathlib,signal
for path in pathlib.Path("/proc").iterdir():
 if not path.name.isdigit():continue
 try:
  if path.stat().st_uid!=os.getuid():continue
  args=(path/"cmdline").read_bytes().split(bytes([0]))
  if args and args[0]==b"/tmp/mp3-benchmark-readrepair" and TRIAL.encode() in args:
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
    parser.add_argument("--mode", choices=MODES, help="required for prepare")
    parser.add_argument("--rpc-timeout", default="10s", help="client RPC deadline, recorded at prepare")
    parser.add_argument("--clients", type=int, default=10)
    parser.add_argument("--duration", type=int, default=180)
    parser.add_argument("--point")
    parser.add_argument("--seed", type=int, default=425)
    args = parser.parse_args()
    if args.clients != 10 or args.duration < 1:
        raise RuntimeError("experiment (ii) requires exactly ten clients and positive duration")
    root = pathlib.Path("demo/test-results") / args.run
    if not args.run.startswith("readrepair-") or pathlib.Path(args.run).name != args.run:
        raise RuntimeError("use a separate --run directory name starting with readrepair-")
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
    validate_configuration(CONFIGURATION)
    initial = json.loads((root / "preflight.json").read_text())
    baseline = {r["vm"]: r["pid"] for r in initial}
    before = check_cluster(baseline)
    if args.check:
        print(f"CHECKED {args.run}: ten healthy {CONFIGURATION['mode']} nodes", flush=True)
        return
    if not args.point or args.point in [".", ".."] or pathlib.Path(args.point).name != args.point:
        raise RuntimeError("point must be a directory name without path separators")
    validate_preload(json.loads((root / "preload-manifest.json").read_text()), CONFIGURATION)
    if args.point != "smoke":
        if args.duration < 180:
            raise RuntimeError("formal readings require at least 180 seconds per client")
        smoke = json.loads((root / "smoke/metadata.json").read_text())
        if not smoke.get("valid") or smoke.get("clients") != 10:
            raise RuntimeError("a successful ten-client smoke test is required first")
    point = root / args.point
    point.mkdir(parents=True, exist_ok=False)
    (point / "health-before.json").write_text(json.dumps(before, indent=2) + "\n")
    scheduled = (datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(seconds=20)).replace(microsecond=0)
    start_at = scheduled.isoformat(timespec="seconds").replace("+00:00", "Z")
    trial = f"{args.run}-{args.point}"
    processes = []
    remote_point = f"demo/test-results/{args.run}/{args.point}"
    metadata = {"valid": False, "trial": trial, "clients": args.clients, "duration_seconds": args.duration,
                "seed": args.seed, "start_at": start_at, **CONFIGURATION,
                "allocation": [f"vm{i}" for i in range(1, args.clients + 1)]}
    (point / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    try:
        for vm in range(1, args.clients + 1):
            command = [BINARY, "-clients", "1", "-client-id", f"vm{vm}", "-duration", f"{args.duration}s",
                       "-seed", str(args.seed), "-run-id", trial, "-start-at", start_at,
                       "-keys", "100000", "-prefix", "rrbench", "-value-size", "1024", "-timeout", CONFIGURATION["client_timeout"],
                       "-workload", "hotspot", "-hot-keys", "10", "-hot-probability", "0.99",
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
            if elapsed > args.duration + duration_seconds(CONFIGURATION["client_timeout"]) + 30:
                raise RuntimeError("clients exceeded workload plus drain timeout")
            if time.monotonic() >= next_progress:
                print(f"PROGRESS {args.point}: elapsed={max(0,elapsed):.1f}s/{args.duration}s, finished={sum(c is not None for c in codes)}/{args.clients}", flush=True)
                next_progress = time.monotonic() + 30
            time.sleep(1)
    except BaseException as error:
        stop_clients(processes, trial)
        metadata.update(valid=False, error=str(error))
        (point / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
        raise
    finally:
        # Preserve partial CSV/summary/console even on a failed measurement.
        print(f"COLLECTING {args.point}: waiting for clients and preserving VM logs/results", flush=True)
        for vm, process, log in processes:
            try:
                process.wait(timeout=duration_seconds(CONFIGURATION["client_timeout"]) + 10)
            except subprocess.TimeoutExpired:
                print(f"vm{vm}: SSH still running; inspect remote artifacts before proceeding", flush=True)
            log.close()
        artifact_errors = collect_artifacts(processes, remote_point, point)
    if artifact_errors:
        raise RuntimeError("artifact collection incomplete; see collection-errors.json; no valid result recorded")
    summaries = []
    for vm, _, _ in processes:
        s = json.loads((point / f"vm{vm}/summary.json").read_text())
        validate_summary(s, CONFIGURATION, args.duration, args.seed, trial, f"vm{vm}")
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
    metadata["observed_hot_get_fraction"] = combined["statistics"].get("hot_get_attempts", 0) / combined["statistics"]["get_attempts"]
    metadata["observed_hot_put_fraction"] = combined["statistics"].get("hot_put_attempts", 0) / combined["statistics"]["put_attempts"]
    metadata["actual_start_skew_seconds"] = skew
    metadata["valid"] = skew <= 1 and combined["complete"]
    (point / "metadata.json").write_text(json.dumps(metadata, indent=2) + "\n")
    if not metadata["valid"]:
        raise RuntimeError(f"client start skew too large: {skew}s")
    print(json.dumps({"point":args.point,"clients":args.clients,"successful":combined["statistics"]["successful"],"throughput":combined["successful_ops_per_second"],"mean_latency_ms":combined["mean_latency_ms_all_attempts"],"start_skew_seconds":skew,"valid":True}), flush=True)


if __name__ == "__main__":
    main()
