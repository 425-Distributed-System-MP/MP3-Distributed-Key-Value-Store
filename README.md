# MP2-Distributed-Group-Membership

CS 425 MP2 - Distributed Group Membership

A full-membership service written in Go. Each machine runs a daemon that keeps a
list of the group's members and updates it on joins, voluntary leaves, and
crashes (fail-stop model). Failure detection uses gossip-style heartbeating in
two variants that can be switched at runtime without restarting:

- **Gossip**: a member whose heartbeat goes stale is marked FAILED.
- **Gossip+S**: a stale member is first SUSPECTED, then confirmed FAILED after a
  suspicion timeout. A suspected node refutes the suspicion by bumping its
  incarnation number (SWIM-style).

Nodes talk over gRPC. Node IDs are `<ip, port, joined_timestamp>`, so a rejoin
of the same machine is distinguishable from its previous run. MP1's distributed
log querier is embedded, so the `grep` command can search the logs of all
members.

## Layout

```
config/               machines.json (the 10 VMs), .env loading
mp1/                  MP1 log querier (reused for grep over machine.i.log)
mp2/
  api/proto/          membership.proto (gRPC service and messages)
  cmd/mp2/            main.go (startup) and cli.go (demo commands)
  internal/server/    gossip, failure detection, suspicion, join/leave, drop rate
  internal/client/    outgoing gRPC calls (gossip, join)
  internal/logging/   terminal + machine.i.log logging
demo/scripts/         deploy / run / kill scripts for the VMs
```

## Configuration

Each machine reads a `.env` file from the repository root (see `.env.example`):

| Variable          | Meaning                                                        |
| ----------------- | -------------------------------------------------------------- |
| `MACHINE_ID`      | This machine's `id` in `config/machines.json`                  |
| `MACHINE_PORT`    | Port of the membership service (a CLI argument overrides it)   |
| `INTRODUCER_ID`   | Machine ID of the well-known introducer                        |
| `INTRODUCER_PORT` | Port the introducer listens on                                 |
| `LOGS_FILE`       | Log file path, e.g. `logs/machine.1.log`                       |

The MP1 log query service listens on its own fixed port, `8081`.

## Build and run

Requires Go (see `go.mod`). From the repository root:

```sh
go build -o mp2-node ./mp2/cmd/mp2
./mp2-node            # or: ./mp2-node <port>
```

On start the node joins through the introducer (the introducer itself starts the
group), then begins gossiping. If the introducer is down, new nodes cannot join,
but the existing group keeps detecting failures and allows leaves.

Regenerate the protobuf code after editing `membership.proto`:

```sh
cd mp2 && make proto-tools && make proto
```

## Demo commands

Type these at the node's terminal (`:q` closes the prompt; the node keeps
running until killed).

| Command                       | Description                                                        |
| ----------------------------- | ------------------------------------------------------------------ |
| `list_mem`                    | Print the membership list (status, heartbeat, incarnation)         |
| `list_self`                   | Print this node's ID                                               |
| `join`                        | Rejoin the group (with a new timestamp)                            |
| `leave`                       | Voluntarily leave the group                                        |
| `display_suspects`            | Every process this node suspected, and when (since launch)         |
| `switch suspect\|nosuspect`   | Enable or disable suspicion for the whole group                    |
| `display_protocol`            | Show whether suspicion is enabled                                  |
| `set_drop_rate <0-100>`       | Set the group-wide receiver-side message drop rate (percent)       |
| `grep <pattern>`              | Search every member's log through MP1 (prompts for grep flags)     |

## Logging

Every node logs to the terminal and to `LOGS_FILE` (`machine.i.log`), each entry
timestamped. Entries are tagged `DETECTED`, `INFORMED`, or `SYSTEM` and cover
membership changes (`JOIN`, `LEAVE`, `FAIL`), suspicions (`SUSPECT`,
`INCARNATION`), dropped messages (`MSG_DROP`), and drop-rate changes
(`DROP_RATE`).

## Scripts

Run from `demo/scripts/` on the machine with SSH access to `vm1`..`vm10`:

```sh
./deploy.sh [branch]   # stop nodes, pull + build on every VM, write .env, restart
./run_mp.sh [vm...]    # start mp2-node in a tmux session (default: all 10 VMs)
./kill_mp.sh [vm...]   # stop mp2-node and its tmux session
```

Attach to a node's terminal with `ssh -t vmN tmux attach-session -t mp2`. To
simulate a crash, force-kill the process (`kill -9`) instead of using `leave`.

## Tests

```sh
go test ./mp2/internal/server/...
```
