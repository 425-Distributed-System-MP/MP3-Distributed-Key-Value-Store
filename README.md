# Distributed Key-Value Store

A replicated key-value store written in Go. Each key is stored on N of the cluster's nodes (`REPLICATION_FACTOR`, 5 in the examples), chosen by consistent hashing, and any node can serve any request. The cluster runs in one of three consistency modes, which you can change at runtime:

| Mode | Behaviour |
| --- | --- |
| `strong` (default) | Linearizable per key (multi-writer ABD). Reads and writes need a majority of the key's N replicas (3 of 5). |
| `eventual-norr` | A put waits for W replicas and a get for R (`WRITE_QUORUM`, `READ_QUORUM`). A replica that missed a write stays stale. |
| `eventual-rr` | As `eventual-norr`, and a get also repairs stale replicas in the background. |

Which nodes are up is tracked by the gossip membership protocol from MP2. The design is in [docs/design.md](docs/design.md).

## Requirements

- Go (version in `go.mod`), Linux or macOS. The store uses file locks, so it does not build on Windows; use WSL.
- To use the deploy scripts: `ssh vm1` through `ssh vm10` must each log in to one of the ten VMs (add them to `~/.ssh/config`), and this repo must already be cloned in your home directory on each VM.

## Configuration

Each node reads a `.env` file in the repository root (see `.env.example`):

| Variable | Meaning |
| --- | --- |
| `MACHINE_ID` | This node's ID in `config/machines.json`, such as `machine-1`. Unique per node. |
| `MACHINE_PORT` | Port for gossip and KV traffic. Must be the same on every node. |
| `INTRODUCER_ID`, `INTRODUCER_PORT` | The node new members contact to join the membership group: its ID and port, the same on every node (`machine-1`, `8080`). |
| `LOGS_FILE` | Log file path. Unique per node. |
| `REPLICATION_FACTOR` | Replicas per key (N). |
| `READ_QUORUM`, `WRITE_QUORUM` | Eventual's R and W. Each is at most N. If R + W is not greater than N, a get can miss the latest put; the node logs a note at startup. |
| `KV_DATA_DIR` | Optional. Data directory, default `data/mp3/<MACHINE_ID>`. |
| `KV_TIMEOUT` | Optional. Per-operation timeout, default `5s`. |

`config/machines.json` lists the cluster's nodes and must be identical on every node. It needs at least `REPLICATION_FACTOR` entries.

## Compile

From the repository root:

```sh
go build -o mp3-node ./cmd
```

Go downloads the dependencies (gRPC, protobuf) on the first build. This produces the `mp3-node` binary. `deploy.sh` runs the same command on each VM.

## Run a node

```sh
cp .env.example .env      # then set MACHINE_ID, LOGS_FILE and KV_DATA_DIR for this node
./mp3-node
```

Run it from the repository root, since it reads `.env` and `config/machines.json` from the current directory. Start it on every node in `machines.json`, in any order; the nodes find each other by gossip. An optional argument overrides `MACHINE_PORT`: `./mp3-node 9000`. The node prints a prompt, and the [commands](#commands) are typed there. Stop it by killing the process.

## Run on the 10 VMs

```sh
cd demo/scripts
./deploy.sh [branch]      # branch defaults to main
```

`deploy.sh` stops the nodes, then on each VM pulls the branch, builds `mp3-node`, writes `.env`, and starts the node in a tmux session named `mp3`. The branch must be pushed first. Override the settings it writes through its environment, for example `REPLICATION_FACTOR=5 READ_QUORUM=2 WRITE_QUORUM=4 ./deploy.sh`.

| Script | Does |
| --- | --- |
| `run_mp.sh [vm numbers]` | Start the nodes, e.g. `./run_mp.sh 3 5`. All ten by default. |
| `kill_mp.sh [vm numbers]` | Stop the nodes, same arguments. |
| `copy_dataset.sh DIR` | Copy `business_1` to `business_20` from `DIR` to `~/dataset` on every VM. |
| `test1_put_get_replicas.sh`, `test2_failures_strong.sh`, `test3_eventual_rr.sh` | Run the three demo tests against the running cluster (see [Demo tests](#demo-tests)). |

The scripts must be executable: `chmod +x demo/scripts/*.sh`.

To use a node, attach to its session: `ssh -t vm3 tmux attach-session -t mp3`. Detach with Ctrl-b then d; the node keeps running.

## Commands

Type these at the node's prompt. Files are on the local machine.

| Command | Does |
| --- | --- |
| `put key file` | Store the file's contents (up to 1 MiB) under `key`. |
| `get key file` | Read `key` into `file`. |
| `ls key` | Show the key's ID and its replicas. |
| `liststore` | List the keys this node stores. |
| `getfromreplica VM key file` | Read `key` from one replica only. |
| `list_mem_ids` | List all members with their ring IDs and up/down state. |
| `multiput key VM1,VM2,...` | Have each listed VM put a random 1 KiB value to `key` at the same time. |
| `consistency_mode strong\|eventual-norr\|eventual-rr` | Change the mode for the whole cluster. |

`VM` is a machine ID, hostname or `host:port`. Switching between `strong` and either eventual mode erases all stored data on every node; switching between the two eventual modes keeps it.

The prompt also has the MP1 and MP2 commands `grep`, `list_mem`, `list_self`, `display_suspects`, `switch`, `display_protocol` and `set_drop_rate`.

Every replica read and write is logged to the terminal and `LOGS_FILE`, as `receivedget`, `respondedget`, `receivedput` and `respondedput` with the key. Use `grep` to search them across nodes. Read repairs are logged as `READ_REPAIR`.

## Failures and restarts

Data survives a crash or a stop (`kill_mp.sh`, or `kill -9 <pid>` to simulate a crash). To restart a node, run `./mp3-node` again from the repo root, or `./run_mp.sh 3` from `demo/scripts` for VM 3. Both reuse the existing `.env` and data directory. If you change `machines.json`, `REPLICATION_FACTOR` or the port, the node refuses to start with `stored node/ring identity differs from configuration`, because its stored data was placed under the old settings. Either restore the old settings, or delete the node's data directory (default `data/mp3/<MACHINE_ID>`) to start empty. Do this on every node.

## Demo

On the VMs after `deploy.sh`, attach to one node (`ssh -t vm1 tmux attach-session -t mp3`) and try:

1. `list_mem_ids`: all ten members are listed as up.
2. In a second `ssh vm1` session, in the repo directory, run `echo hello > hello.txt`. At the node's prompt, `put k1 hello.txt`. It prints the version and the replicas that acknowledged.
3. `ls k1` shows the key's five replicas. On one of them, `liststore` lists `k1`. `grep receivedput` (press Enter at the flags prompt) searches the logs of the other nodes and finds their `receivedput k1` lines.
4. On a different node, `get k1 out.txt` reads it back. `getfromreplica machine-3 k1 out.txt` reads one replica directly.
5. Stop two of the replicas listed by `ls k1` with `kill_mp.sh`; for machine-2 and machine-3 that is `./kill_mp.sh 2 3`. Strong still works with 3 of the 5 replicas up. Stop a third and `put` and `get` of `k1` time out. Restart them with `run_mp.sh`.
6. `consistency_mode eventual-rr` on any node. It spreads to all nodes and erases the stored data. Use `ls k1` to find a replica and stop it, `put k1` with a new file, then restart that replica and wait a few seconds for it to be seen as up. It missed the write, so `get k1` repairs it: `grep READ_REPAIR` shows the repair, and `liststore` on that replica now lists `k1`.
7. `multiput k2 machine-1,machine-2,machine-3` has three nodes write `k2` at once; `get k2` returns the value with the highest version.

## Demo tests

Run these from `demo/scripts` on your own machine, after `deploy.sh` and `copy_dataset.sh`. They log in to `vm1` to `vm10`, type the commands at each node's prompt, and report PASS or FAIL for each check. Everything a TA picks is an environment variable, for example:

```sh
./test1_put_get_replicas.sh                            # 5 puts, get on another VM, replicas on the ring
KEY=k3 NEW_FILE=business_6 ./test2_failures_strong.sh  # strong mode: crash 2 replicas, put, restart, crash 2 more, get
KEY=k3 FILE=business_7 ./test3_eventual_rr.sh          # eventual-RR, R=2 W=2: concurrent puts and read repair
```

Run them in order: tests 2 and 3 use the key test 1 stored, and test 3 needs every node running. Crashes use `kill -9` on the node process only. The variables, the order and a practice setup with Docker are in [demo/README.md](demo/README.md).

## Benchmarks

For the performance experiments, preload 100,000 keys with 1 KiB values once the cluster is running, then run the workload:

```sh
bash demo/scripts/preload.sh      # puts bench-000000 .. bench-099999 and verifies every replica; ends with PRELOAD COMPLETE
bash demo/scripts/benchmark.sh -clients 4 -duration 3m -client-id vm1 -run-id strong-c4-r1 -output demo/test-results/strong-c4-r1
```

Do not preload before the demo tests, which expect an empty store. The options, the experiment runners and the plots are described in [demo/benchmark/README.md](demo/benchmark/README.md) and [demo/plots/README.md](demo/plots/README.md).

## Tests

```sh
go test ./...                 # unit and integration tests, all packages
go test -race ./...           # the same with the race detector
go test ./internal/modes/eventual -v          # one package
go test ./internal -run TestGRPCQuorumsAndSIGKILLRecovery -v   # one test
```

The tests use temporary data directories and need no `.env` or running cluster. `TestGRPCQuorumsAndSIGKILLRecovery` starts five real processes on loopback ports, kills and restarts them, and needs permission to open local sockets. The other tests run replicas in-process; they cover both Strong and Eventual, mode switching, and crash recovery of the store.

Known failure: with `-race`, `TestStrongBinaryEmptyMissingAndLimit` fails. Without `-race` all tests pass.

The checked-in protobuf code in `api/` only needs regenerating when `api/proto/kv.proto` changes:

```sh
protoc --go_out=. --go_opt=module=MP3-Distributed-Key-Value-Store \
  --go-grpc_out=. --go-grpc_opt=module=MP3-Distributed-Key-Value-Store \
  api/proto/kv.proto
```

## Layout

| Path | Contents |
| --- | --- |
| `cmd/` | Entry point. |
| `internal/` | Coordinator, CLI, mode switching, startup. |
| `internal/modes/` | The `strong` and `eventual` implementations. |
| `internal/ring/`, `store/`, `replica/` | Placement, durable storage, the replica-side handlers. |
| `internal/query/`, `replication/`, `transport/` | Quorum broadcast, replica groups, gRPC. |
| `api/` | Protobuf definitions and generated code. |
| `config/` | `.env` and `machines.json` loading. |
| `mp1/`, `mp2/` | Earlier projects: log grep and gossip membership. |
| `demo/scripts/` | VM deployment scripts. |
