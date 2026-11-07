# MP3-Distributed-Key-Value-Store

This repository is the MP3 distributed key-value store project. `cmd/main.go`
is the entrypoint, with the core implementation and tests in `internal/`,
replica placement in `internal/ring/`, persistence in `internal/store/`, and
protocol definitions in `api/`. `mp1/` and `mp2/` retain the earlier projects
used by MP3.

This implementation provides single-key multi-writer ABD registers over **N=5**
fixed replicas, with **three** distinct qualifying responses in each phase.
Eventual modes and switching between Strong and Eventual are not implemented yet;
the CLI rejects those switches explicitly.

## Build and run

Run from the repository root with the Go version in `go.mod`:

```sh
go build -o mp3-node ./cmd
./mp3-node
# Optional port override, identical on every VM:
./mp3-node 8080
```

Use the existing per-VM `.env` configuration:

```dotenv
MACHINE_ID=machine-1
MACHINE_PORT=8080
INTRODUCER_ID=machine-1
INTRODUCER_PORT=8080
LOGS_FILE=logs/machine.1.log
KV_DATA_DIR=data/mp3/machine-1
KV_TIMEOUT=5s
```

Change `MACHINE_ID`, `LOGS_FILE`, and `KV_DATA_DIR` for each VM. The last two KV
settings are optional; their defaults are `data/mp3/<MACHINE_ID>` and `5s`.
`config/machines.json` must contain exactly the initial cluster's hosts on every
VM (at least five, normally ten). Every VM must use the same membership/KV port.
The deploy script updates all ten VMs in parallel. Each VM pulls, builds `./cmd`
as `mp3-node`, and writes `.env` in that order. The tmux launch script runs only
after all ten deployments succeed.

To generate `.env` on all ten VMs from the local `.env.example`, run from the
repository root using your existing `vm1` through `vm10` SSH aliases:

```sh
bash demo/scripts/setup_env.sh
# Or configure selected VMs:
bash demo/scripts/setup_env.sh 1 5 10
```

The repository must already exist on each VM, at `~/MP3-Distributed-Key-Value-Store`
by default. Set `REPO_DIR` for a different remote path. The script sets
`MACHINE_ID=machine-i`, `LOGS_FILE=logs/machine.i.log`, and
`KV_DATA_DIR=data/mp3/machine-i` on VM i. Shared values come from the template;
`MACHINE_PORT`, `INTRODUCER_ID`, `INTRODUCER_PORT`, and `KV_TIMEOUT` can also be
overridden through the script's environment. Existing `.env` files are backed
up as `.env.bak`. The script only configures files; it does not start nodes.

The configured addresses are the immutable initial membership manifest. Node and
key IDs are SHA-256 hashes; placement uses the first five clockwise successors,
including wraparound. The manifest and local address are recorded in the data
directory and checked on restart. A mismatching configuration fails startup
instead of silently changing replicas. Keys are never mapped in a global table.

MP2 starts this fixed group with peers marked suspected until their gossip is
received. It retains failed nodes and recognizes their restarted runs. Starting
or recovering a node does not depend on the introducer being available. Gossip
tracks liveness; KV operations always contact the five fixed replicas, including
suspected/down ones, so false suspicions cannot change quorum membership.

Do not delete the data directory between crashes/restarts. To demonstrate
recovery, force-kill the process with `kill -9 <pid>`, then start the same binary
on the same VM with the same configuration. A file lock prevents two processes
from opening one data directory concurrently. Fresh, independent experiments
should use fresh data directories on **every** node.

## Commands

Commands run on every VM; the input/output file is local to the initiating VM.

```text
put key localfilename
get key localfilename
ls key
liststore
getfromreplica VMaddress key localfilename
list_mem_ids
multiput key machine-1,machine-2,machine-3
multiput(key, machine-1, machine-2, machine-3)
consistency_mode strong
```

VM addresses can be configured hostnames, machine IDs, or exact `host:port`
addresses. `multiput` dispatches concurrently to the requested VMs; each creates
a temporary random 1 KiB local input file and performs its own full ABD put.

`put` prints the key ID, proposed version, and three durable acknowledging
replicas. It continues propagation to the other reachable replicas in the
background, bounded by `KV_TIMEOUT`. An acknowledgment can represent a replica
already holding a higher durable tag because of a concurrent write.

`get` performs both ABD phases before printing the returned version and writing
the file. Empty bytes produce an empty file with `OK`; an absent key produces
`NOT_FOUND` with bottom version `(0,)`. A quorum failure produces an explicit
error. Failed/absent reads leave an existing output file untouched.

`getfromreplica` queries only the addressed replica's local record, without
write-back. Use `ls key` to identify the five replicas. `list_mem_ids` includes
down members and sorts by ring ID. `liststore` excludes writer-only metadata on
coordinators that do not hold a replica.

The MP3 CLI is managed in `internal/cli.go`. It also provides `list_mem`,
`list_self`, `display_suspects`, `switch`, `display_protocol`, `set_drop_rate`,
and MP1 `grep` for membership inspection and debugging. `mode` is an alias for
`consistency_mode`. The `join` and `leave` commands are excluded because the
MP3 ring remains fixed after initial setup.

Replica reads and updates emit the following to both the terminal and `LOGS_FILE`:

```text
2026-10-31 12:00:00.000000: receivedget key
2026-10-31 12:00:00.001000: respondedget key
2026-10-31 12:00:00.002000: receivedput key
2026-10-31 12:00:00.003000: respondedput key
```

These are per-phase replica messages: a full get includes query and write-back
messages. MP1 `grep receivedput` can inspect the persisted traces.

## Protocol and persistence

Versions are lexicographically ordered `(counter, writer-address)` pairs.

* A put queries all five replicas, takes the maximum version from the first
  three qualifying responses, then reserves a greater counter on the initiating
  VM's disk. It sends its new version/value to all five replicas and returns
  after three durable acknowledgments of that version or a greater one.
* A get queries all five replicas, selects the maximum version/value among the
  first three qualifying responses, then writes it back to all five. It returns
  only after three durable acknowledgments. Missing values undergo this phase
  too. This prevents a read from exposing an interrupted write and a later
  read returning an older value.
* A replica only advances its version, never overwrites a higher version with
  a lower one, and rejects different values bearing the same version.

The majority sets intersect, and their durable tags never decrease across
restarts. Together with unique write tags and read write-back, this gives
per-key linearizability. Persisted counter reservations prevent one writer from
reusing a tag for different bytes after an interrupted minority write, even if
its next query misses that minority copy. Concurrent requests from the same VM
reserve distinct counters. There is no global data/operation lock: records have
individual reader/writer locks and a concurrent map indexes them.

Values (up to 1 MiB), versions, and writer reservations use one JSON file per
key, named by the key's SHA-256 hash. Each change writes and fsyncs a temporary
file, atomically renames it, and fsyncs the containing directory before becoming
visible or being acknowledged. JSON uses base64 for arbitrary bytes. Recovery
loads and validates all committed records before KV requests are enabled.
Uncommitted temporary files are discarded. A disk error disables that key until
recovery, rather than acknowledging an uncertain state. No external storage or
distributed replication library is used.

Both phases need three of the same five replicas. Up to two unavailable replicas
per key are tolerated; smaller partitions cannot successfully read or write.
An operation that times out may still take effect, as in other linearizable
stores with uncertain outcomes. Background propagation is best effort; a
successful operation guarantees a majority, and does not promise simultaneous
equality at all five replicas during concurrent writes or failures.

The assignment's [ABD reference](https://muratbuffalo.blogspot.com/2012/05/replicatedfault-tolerant-atomic-storage.html)
and the MWMR ABD discussion in
[Tseng et al., SPAA 2023, §2.2](https://arxiv.org/pdf/2304.09382)
provide protocol background. The implementation uses the two-phase MWMR variant
for both reads and writes, without fast-read optimizations.

## Preload the benchmark dataset

The specification requires **100,000 keys**, with **1 KiB values**, before each
performance experiment. All five replicas must be populated before measurement
begins. With the cluster already running, execute from a course VM or another
machine with direct network access to all KV ports:

```sh
bash demo/scripts/preload.sh
```

The manual script runs a separate Go preload client; it does not restart or
rebuild the node servers. It defaults to ten concurrent clients, seed `425`, and
keys `bench-000000` through `bench-099999`. Values are deterministic and distinct
per key. Reuse the same prefix and seed across compared configurations. Workload
request-generation seeds must al$$so be reused separately during measurements.

For a small trial or custom settings:

```sh
bash demo/scripts/preload.sh -count 20 -prefix preload-smoke -seed 425
bash demo/scripts/preload.sh -count 100000 -workers 10 -seed 425 \
  -manifest demo/test-results/preload-manifest.json
```

The client first checks connectivity to every configured node. Each key is put
through a coordinator, then queried on all five fixed replicas to verify the
exact value and version. If propagation missed a replica, it resends the same
already-assigned version and verifies again. A missing replica, conflicting
version, or timeout prevents a successful completion result. Each worker issues
one put at a time; verification RPCs are bounded by the worker count.

Wait for `PRELOAD COMPLETE` and a manifest with `complete: true` before starting
the workload. The default JSON manifest under `demo/test-results/` records the
key range, seed, value format/size, ring digest, coordinator addresses, and the
number of verified keys/copies. A complete default run verifies **500,000 replica
copies**. RPC and per-key verification timeouts are configurable with `-timeout`
and `-verify-timeout`; use `-port` if the cluster uses a port other than 8080.

Run preloading while benchmark clients are idle. Rerunning with the same prefix
updates those keys through ordinary puts, preserving other keys and existing
data directories. If a run fails partway, its manifest has `complete: false`;
rerun the full range before measurement. The script only preloads data; it does
not run the three-minute workload or switch consistency modes.

Validation includes tests for completing missing replica copies and rejecting
offline, misidentified, newer-version, and conflicting replicas. A
[20-key live smoke run](demo/test-results/preload-smoke-20261107T072015Z.json)
completed with all **100 replica copies** verified.

## Tests

```sh
go test ./...
go test -race ./...
go test ./internal -run TestGRPCQuorumsAndSIGKILLRecovery -v
```

The actual ten-VM Strong validation, its cases, and raw evidence are recorded in
[the live test report](demo/STRONG_CONSISTENCY_TEST_RESULTS_2026-11-07.md).
The reusable driver is `demo/scripts/test_strong_vms.py`; it runs existing builds
and restores persistent tmux sessions after its fault tests.

The tests cover binary/empty/1 MiB values, version monotonicity, wrong ring
configuration, disk failures, crash recovery, quorum availability, second-phase
read failures, interrupted writes followed by recovery, delayed stale updates,
independent-key concurrency, and small concurrent histories checked against an
independent sequential-register linearizability model.

The gRPC test starts five actual subprocesses on ephemeral loopback ports,
force-kills replicas, verifies two-failure availability and minority rejection,
then force-kills/restarts the whole cluster on preserved disks. It requires
permission to bind local TCP sockets. In a restricted development sandbox, point
`GOCACHE` at a writable directory and allow local networking for this test.

Regenerate checked-in protobuf bindings only when the schema changes:

```sh
protoc --go_out=. --go_opt=module=MP3-Distributed-Key-Value-Store \
  --go-grpc_out=. --go-grpc_opt=module=MP3-Distributed-Key-Value-Store \
  api/proto/kv.proto
```

The full 10-VM demo and required performance measurements still need to be run
on the course VMs. LLM transcript export instructions are in [llm_use/README.md](llm_use/README.md).
