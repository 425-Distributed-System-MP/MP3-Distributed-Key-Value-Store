# KV benchmark client

Run after preloading has completed on all five replicas and the ten servers are
healthy. This tool sends coordinated `Get`/`Put` RPCs; it does not preload data,
switch consistency mode, restart nodes, or verify linearizability.

The defaults match experiment (i): 100,000 `bench-%06d` keys, uniform key
selection, 1 KiB values, and three minutes per client. Each randomly ordered pair
contains one GET and one PUT, so counts differ by at most one per client. A
client waits for its current RPC before issuing another. There are no
application retries.

## One VM

From the repository root on a VM with direct access to the servers:

```sh
# Smoke test only; not a formal three-minute measurement.
bash demo/scripts/benchmark.sh -duration 10s -client-id vm1 \
  -output demo/test-results/strong-smoke

# First formal point: one client on vm1, targeting vm1's local coordinator.
bash demo/scripts/benchmark.sh -clients 1 -duration 3m -seed 425 \
  -client-id vm1 -run-id strong-c1-r1 \
  -output demo/test-results/strong-c1-r1

# Four sequential clients executing concurrently on this VM.
bash demo/scripts/benchmark.sh -clients 4 -duration 3m -seed 425 \
  -client-id vm1 -run-id strong-c4-r1 \
  -output demo/test-results/strong-c4-r1
```

Use `-addr host:port` to select another coordinator. All ten servers remain
running regardless of the number of clients. Repeating this for client counts
1, 2, 4, 8, and 10 produces one round; the specification requires three rounds.

Result directories must be new: the tool refuses to overwrite previous runs.
Short durations are allowed for smoke testing. Formal readings must use at
least `-duration 3m`. Compilation, connection setup, and waiting for a scheduled
start happen outside the measured workload. Build before coordinating starts:

```sh
go build -o /tmp/mp3-benchmark ./demo/benchmark
```

## Clients on separate VMs

For the previously planned VM1 through VMC allocation, build on each participating
VM and run with `-clients 1` and distinct `-client-id` values. Choose one common
future RFC3339 UTC timestamp and set `START_AT` to it in each shell; keep VM
clocks synchronized. Use the same run ID, duration, dataset, seed, and timeout.

Example for two clients, after setting the common `START_AT`:

```sh
# On vm1:
/tmp/mp3-benchmark -clients 1 -client-id vm1 -duration 3m -seed 425 \
  -run-id strong-c2-r1 -start-at "${START_AT:?Set a common future UTC timestamp}" \
  -output demo/test-results/strong-c2-r1-vm1

# On vm2, start this before the same scheduled time:
/tmp/mp3-benchmark -clients 1 -client-id vm2 -duration 3m -seed 425 \
  -run-id strong-c2-r1 -start-at "${START_AT:?Set a common future UTC timestamp}" \
  -output demo/test-results/strong-c2-r1-vm2
```

After collecting both result directories on one machine:

```sh
bash demo/scripts/benchmark.sh merge \
  -output demo/test-results/strong-c2-r1.json \
  demo/test-results/strong-c2-r1-vm1/summary.json \
  demo/test-results/strong-c2-r1-vm2/summary.json
```

Merge rejects mismatched settings, incomplete runs, and duplicate client IDs.
Distributed elapsed time is the interval from the earliest actual client start
to the latest finish, using the recorded UTC timestamps. This requires
synchronized VM clocks; a shared timestamp alone does not synchronize clocks.

## Measurements and reproducibility

Each result directory contains:

- `summary.json`: settings, per-client and aggregate counts, start/end times,
  successful operations/second, mean latency of all attempts, mean latency of
  successful operations, and errors grouped by status.
- `client-001.csv`, etc.: sequence, operation, key, monotonic start offset,
  RPC latency in nanoseconds, status, and error for every request.

Throughput is successful operations divided by the shared actual elapsed time;
do not add per-client elapsed times. Means use total latency divided by operation
count, rather than averaging per-client averages. The measured latency covers
the synchronous gRPC call including server coordination. Request generation,
response validation, and buffered sample writes are outside individual latency
measurements, but their time remains part of throughput's workload interval.
The final in-flight RPC may finish after the requested duration; its full time
and result are included.

GET `NOT_FOUND`, malformed responses, and unexpected value sizes are unsuccessful
operations because this workload expects every key to be preloaded. RPC failures
are counted separately from successes. A timed run can have `complete: true`
and still contain failures; the command exits nonzero in either an incomplete
run or a run with unsuccessful operations. Interrupted workloads save partial
results with `complete: false`.

Reuse the same seed and client IDs across compared consistency configurations
to reproduce each client's request sequence. Choose different seeds for the
three repetitions and reuse each repetition's seed in compared configurations.
Run ID does not affect request selection. Give every trial a unique run ID;
clients participating in one distributed trial share it. PUT values encode a
trial/client tag and operation sequence, making them distinct across puts and
clients without changing their fixed size. Preserve the raw CSVs and summary
files before calculating averages and standard deviations across repetitions.

This implements the uniform workload for experiment (i). The 99% hot-key
workload for experiment (ii) is not implemented.
