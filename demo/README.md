# MP3 demo runbook

All commands run from `demo/scripts/` on a machine with ssh aliases `vm1`..`vm10`.
Every parameter below is an env var; defaults are in each script's header.

For a step-by-step Chinese command sheet matching the TA checks, see [TA demo commands](TA_COMMANDS.md).

## Before the slot (outside the room)

1. Deploy, build and start all 10 nodes: `./deploy.sh <branch>` (kills old nodes, pulls, builds, writes `.env`, starts tmux session `mp3` on each VM).
2. Put dataset files `business_1..business_20` in `~/dataset` on **every** VM (or set `DATASET_DIR`). `./copy_dataset.sh PATH_TO_DATASET` copies them to all 10 VMs.
3. Confirm membership converged and the store is empty and in strong mode:
   `ssh -t vm1 tmux attach -t mp3` then `list_mem_ids` (10 up), `liststore` (no keys), `consistency_mode strong`.
   For a clean slate remove old data: `ssh vmN 'rm -rf ~/MP3-Distributed-Key-Value-Store/data'` before step 1.
4. Dry run the scripts once, then reset (step 1 plus step 3's cleanup).

## Test 1: put, get, replicas (~3 min)

```sh
# TA picks keys/files, the key to get, and the liststore VM
KEYS="k1 k2 k3 k4 k5" FILES="business_1 business_2 business_3 business_4 business_5" \
  WRITER=1 GET_KEY=k3 STORE_VM=6 ./test1_put_get_replicas.sh
```

Shows: 5 puts, `get` on a different reader + `tail` + `diff`, `ls KEY` + `list_mem_ids`, per-replica log lines, `liststore` on the TA's VM. `READER` is random (not the writer) unless set.

## Test 2: failures + strong consistency (~4 min)

```sh
KEY=k3 NEW_FILE=business_6 ./test2_failures_strong.sh
# optional: KILL1="2 5" KILL2="7 8" WRITER=1 READER=4 PAUSE=1
```

Flow: kill -9 two replicas, put succeeds, restart them, kill two of the other three, `getfromreplica` on the restarted pair (data on disk, same ring IDs), `get` + diff, `getfromreplica` on the 3 live replicas + diffs.
Afterwards restart the nodes it left dead: `./run_mp.sh <KILL2 vms>` (the script prints them).

## Test 3: concurrent puts under eventual-RR, R=2 W=2 (~5 min)

```sh
./run_mp.sh 7 8        # only if test 2 left nodes down
KEY=k3 FILE=business_7 ./test3_eventual_rr.sh
# optional: FAIL_VM=4 MULTI_VMS="1 2 3 5 6 7 8" SETTLE=20
```

Flow: `consistency_mode eventual-RR` on all 10, put, wait, get, kill a replica, `multiput` from 7 live VMs, restart the replica and `getfromreplica` it (stale), `get` (read repair), wait, `getfromreplica` on all 5 replicas and compare version and sha256 against the multiput hashes.

## Manual CLI cheat sheet (inside `tmux attach -t mp3`, detach with Ctrl-b d)

| Command | Use |
|---|---|
| `put KEY FILE` / `get KEY FILE` | write / read |
| `getfromreplica HOST:8080 KEY FILE` | read one replica's local copy and version |
| `ls KEY` | key ID and its replicas |
| `list_mem_ids` | ring-sorted membership |
| `liststore` | keys stored on this node |
| `multiput KEY HOST:8080,HOST:8080,...` | concurrent puts of random values |
| `consistency_mode strong\|eventual-noRR\|eventual-RR` | switch mode |

Kill a node (never the VM): `ssh vmN 'pkill -9 -x mp3-node'`. Restart: `./run_mp.sh N`.

## Practicing locally (docker, no VMs)

`demo/sim/up.sh` creates 10 containers `vm1..vm10` with the node binary, tmux and a dataset; `demo/sim/bin/ssh` is a fake `ssh` that maps `vmN` to `docker exec`.

```sh
./demo/sim/up.sh
export PATH="$PWD/demo/sim/bin:$PATH"; cd demo/scripts
./run_mp.sh && ./test1_put_get_replicas.sh
./../sim/down.sh      # remove everything
```
