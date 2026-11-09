# MP3 design

## Overview

Any node can coordinate a request for any key. The coordinator (`internal/coordinator.go`) finds the key's replicas, sends them `Query` (read the record) and `Update` (store a record if it is newer) over gRPC, and decides the result from the replies. The group's consistency mode, which comes from MP2's membership, picks the algorithm:

| Mode | Code | Replicas contacted | Waits for |
| --- | --- | --- | --- |
| Strong | `internal/modes/strong` | all N, including ones marked down | a majority, in each of two rounds |
| Eventual-noRR / RR | `internal/modes/eventual` | the ones membership says are up | R answers for a get, W for a put |

The pieces below the coordinator are shared: `internal/query` sends a call to a set of replicas and returns once a quorum has answered, and `internal/replication` wraps it with the key's replica set. `internal/replica` serves `Query` and `Update` on the replica side, and `internal/store` is the durable storage.

## Placement

Node and key IDs are the SHA-256 of the address and of the key. Nodes are sorted by ID on a ring, and a key is stored on the N nodes that follow its ID, wrapping around. The member list is fixed by `config/machines.json`; nodes do not join or leave, so a key's replicas never change. Failure detection (gossip) only decides which replicas Eventual contacts.

Every request carries a digest of the ring (member list and N). A replica rejects a request whose digest differs from its own, and a node refuses to start on a data directory written with another digest, so nodes with different configurations cannot silently disagree about placement.

## Strong

A multi-writer ABD register per key. A version is `(counter, writer address)`, ordered by counter and then writer. The quorum is a majority of N.

- **Put:** query the replicas and take the highest version from a majority. Reserve a counter above it on the coordinator's disk. Send the value with the new version to the replicas and return once a majority holds it or something newer.
- **Get:** query the replicas, take the highest record from a majority, write that record back to the replicas and return once a majority holds it. A key that is not found is written back too.

Two majorities always share a replica, so a put's first round sees every completed put and its value gets a higher version. The get's write-back makes sure that once a get has returned a value, every later get sees it or something newer; without it a get could return a half-written value that the next get misses. Together these make each key linearizable.

The counter is reserved on disk before it is sent, so a coordinator that crashes and restarts never reuses a version for different bytes, even if its first attempt reached only a minority. Up to N − majority replicas can be down; an operation that cannot reach a majority fails with a timeout. One that times out may still take effect.

## Storage

`internal/store` keeps one JSON file per key, named by the SHA-256 of the key, holding the value (up to 1 MiB), its version and the node's reserved writer counter. A write goes to a temporary file, which is fsynced and renamed into place, and then the directory is fsynced, all before the new state is visible or acknowledged. The store only moves a key forward: an update with an older version is ignored, and the reply carries what is held. On startup all records are read and checked before the node serves, leftover temporary files are discarded, and a lock stops a second process from opening the same directory. If a write to disk fails, the key is marked failed and returns errors rather than acknowledging an uncertain state.

## Eventual-noRR

`internal/modes/eventual/eventual.go`. A put returns after W replicas acknowledge it and a get after R replicas answer (`WRITE_QUORUM` and `READ_QUORUM`, required). When R + W is greater than the replication factor a read quorum always overlaps a write quorum, so a get sees the latest completed put; with a smaller sum, as in R = W = 2 with five replicas, it can miss it, and the node logs that at startup. It is one of the two consistency modes of the `Coordinator`: `Put` and `Get` follow the group mode, and replicas answer `Query` and `Update` in either. Nothing repairs the replicas that missed a write.

### Versions

A version is `(counter, writer)`: the counter is the clock in nanoseconds and the writer is the issuing node's address, the same one Strong uses. The node keeps the last counter it issued, and if the clock gives the same or a smaller number it issues last + 1, so two puts in the same instant never share a version. The highest counter wins; the writer breaks ties between nodes.

### Does a "not applied" reply count as an ack?

Yes. A replica's reply to a write carries the record it holds afterwards. When it already holds a version newer than the one written, it keeps that version and the reply shows it: the write was not applied. That replica holds a version at least this new, so the put is on that replica at least as durably as an applied write. Counting it keeps a put from timing out only because other writers got there first. The put still lists the replica in its acknowledgers.

### Put

1. Build the record with the next version.
2. Take the key's replicas from the ring and keep the ones membership says are up.
3. Send `Update` to all of them and return once W have answered, with the replicas that had acknowledged by then. If fewer than W answer before the timeout, fail with `DeadlineExceeded` (the CLI shows it as an error).

The replicas that have not answered are not waited for. Each call has its own op timeout, independent of the caller, so those writes finish in the background and the write still propagates.

### Get

1. Send `Query` to the key's up replicas and return once R have answered.
2. A replica that does not have the key counts towards R.
3. Return the highest version among the R answers. If none of them has the key, report NOT_FOUND. If fewer than R answered, fail with `DeadlineExceeded`.
4. A found key with an empty value is found with empty bytes, never NOT_FOUND.

Answers that arrive after the R-th are ignored.

## Eventual-RR

`internal/modes/eventual/repair.go`. The same code as Eventual-noRR, selected as a group mode like Strong and Eventual-noRR: `consistency_mode eventual-rr` (or `eventual-norr`, `strong`) on any node, carried to the others by gossip. After a get returns, a background step reads the rest of the late-reply channel until every replica the get was sent to has answered or timed out, takes the highest version across all of those answers, and sends it with a normal `Update` to each replica that answered with an older version or none. The repairs use their own context bounded by `KV_TIMEOUT`. A replica keeps a version newer than the repair, so a repair cannot overwrite a put that landed after the get read. A key no replica has is not repaired. `WaitForPropagation` also waits for repairs.

### Log lines

They carry the `READ_REPAIR` operation:

```
read repair get key=k returned=(7,b:1) reachable=[a:1 b:1 c:1] responses=[a:1=(1,a:1) b:1=(7,b:1) c:1=NOT_FOUND]
read repair key=k replica=a:1 (1,a:1) -> (7,b:1)
```

`reachable` is the up replicas the get was sent to and `responses` is each answer that came back (`NOT_FOUND` means the replica does not have the key). A repair that finds the replica already newer logs `skipped: it already holds <version>`; a failed repair logs an error line.

## Mode switching

`internal/mode.go`. The group's mode (`strong`, `eventual-norr` or `eventual-rr`) and its version live in MP2's membership and spread by gossip; every `Put` and `Get` reads the current one, so nothing else holds the mode. What a switch adds is what to do with the stored data.

### What a switch does

When the group's mode changes, each node runs `SwitchMode`:

- **Strong ↔ either Eventual mode:** clear the store (`Store.Clear`: every record and every reserved writer counter, memory and disk), then act on the new mode. Eventual acknowledges a put after W replicas, which can be fewer than a Strong majority, so a strong read could miss a write that Eventual had acknowledged; clearing gives Strong a clean start. The two modes use the same version pair, so mixed data would still compare correctly.
- **Eventual-noRR ↔ Eventual-RR:** swap only, no clear. They use the same records, versions and write-if-newer rule, and RR only adds a repair after a get. A repair already running when the switch happens is safe: a replica keeps a newer version.

### Operations in flight

`Put` and `Get` hold a read lock for their whole run, and `SwitchMode` takes the write lock, so an operation never runs across the clearing and none starts halfway through a switch. The switch waits for the operations in flight, which end within `KV_TIMEOUT`. It runs in its own goroutine, so it does not hold up gossip.

### Restarts

The mode and version the node last applied are saved in the data directory (`MODE`, beside the records, so a clear leaves it), after the clear. On startup, before the node serves, `ResumeMode` hands that saved mode to the membership. When gossip then brings the group's current mode, it arrives as a change from the mode the data was written in: a restart in the same mode clears nothing, and a node that was down during a Strong ↔ Eventual switch clears. A node with nothing saved starts in Strong at version 0, where every node starts.

A mode version grows by one per real switch (setting the mode the group already has is not a switch). If the clear fails nothing is saved and the error is logged; nothing retries it, so records that could not be removed stay until the next mode change runs the switch again.

### The window

Nodes hear about a switch at different times, so for a few gossip rounds the group runs in two modes, and a write coordinated by a node that has not switched yet can land on one that has. A node does not wait to learn the mode before serving; it serves the mode it last applied, and the correction is the clear above. The spec allows this.
