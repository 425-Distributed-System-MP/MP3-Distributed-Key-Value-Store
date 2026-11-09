# Eventual-noRR: experiment (i)

Use the dedicated entry point `demo/scripts/eventual_experiment.sh` and Python
driver `demo/benchmark/run_eventual_point.py`. They do not edit or reuse the
Strong run's configuration, PID snapshot, or result directories. The Go gRPC
workload client is shared; its Eventual executable has the separate path
`/tmp/mp3-benchmark-eventual` on each VM.

Run every shell command below on your local machine. The wrapper finds the
repository root, so it also works from `demo/scripts/`. Execute one stage at a
time and stop on an error; the scripts never retry a failed measurement.
Finish all Strong readings before deploying Eventual. Deploy refuses to stop
servers while a preload or benchmark client is still running on a VM.

## R=1, W=1

```sh
cd "$(git rev-parse --show-toplevel)"
EVENTUAL_RUN="eventual-norr-r1w1-$(date -u +%Y%m%dT%H%M%SZ)"

# Deploy the desired committed/pushed branch. Existing deployment scripts
# remain unchanged; the wrapper checks processes and builds the Eventual client.
bash demo/scripts/eventual_experiment.sh deploy 1 1 mathew/experiment

# Attach interactively. No capture-pane is used.
bash demo/scripts/eventual_experiment.sh mode
```

In the MP3 CLI, enter:

```text
consistency_mode eventual-noRR
list_mem_ids
```

Confirm all ten members are up. Detach with Ctrl+B then D. Switching from Strong
to Eventual clears KV data as required by the specification, while saved Strong
benchmark result files remain. Let the mode propagate and clearing finish on
every VM before continuing. Prepare will refuse nodes whose saved mode is still
Strong, or whose R/W, binary, revision, ring, or clock differs.

```sh
# Snapshot the new server PIDs and actual mode/R/W. Wait for PREPARED.
bash demo/scripts/eventual_experiment.sh prepare "$EVENTUAL_RUN" 1 1

# Execute preload.sh on vm1 with five workers. No timeout changes.
bash demo/scripts/eventual_experiment.sh preload "$EVENTUAL_RUN" 5

# Only after PRELOAD VERIFIED (100000 keys, 500000 copies):
bash demo/scripts/eventual_experiment.sh smoke "$EVENTUAL_RUN"

# Optional: one point at a time. CLIENTS then ROUND.
bash demo/scripts/eventual_experiment.sh point "$EVENTUAL_RUN" 1 1
bash demo/scripts/eventual_experiment.sh point "$EVENTUAL_RUN" 2 1
bash demo/scripts/eventual_experiment.sh point "$EVENTUAL_RUN" 4 1
bash demo/scripts/eventual_experiment.sh point "$EVENTUAL_RUN" 8 1
bash demo/scripts/eventual_experiment.sh point "$EVENTUAL_RUN" 10 1

# After the five individual points above, complete rounds 2 and 3:
bash demo/scripts/eventual_experiment.sh run "$EVENTUAL_RUN" 2 3
```

Alternatively, after smoke and before running any formal points, execute all
three rounds with:

```sh
bash demo/scripts/eventual_experiment.sh run "$EVENTUAL_RUN" 1 3
```

Choose either individual first-round points or the full three-round command.
Already-existing point directories are never overwritten. Running just the first
round is `run "$EVENTUAL_RUN" 1 1`; subsequent rounds are `run "$EVENTUAL_RUN" 2 3`.

## R=2, W=2

Finish and save the R=1/W=1 measurements first. Then use a new directory and
repeat the same stages with the new configuration:

```sh
EVENTUAL_RUN="eventual-norr-r2w2-$(date -u +%Y%m%dT%H%M%SZ)"
bash demo/scripts/eventual_experiment.sh deploy 2 2 mathew/experiment
bash demo/scripts/eventual_experiment.sh mode
```

In the CLI, confirm `consistency_mode eventual-noRR` and `list_mem_ids`, then
detach with Ctrl+B, D. Continue locally:

```sh
bash demo/scripts/eventual_experiment.sh prepare "$EVENTUAL_RUN" 2 2
bash demo/scripts/eventual_experiment.sh preload "$EVENTUAL_RUN" 5
bash demo/scripts/eventual_experiment.sh smoke "$EVENTUAL_RUN"
bash demo/scripts/eventual_experiment.sh run "$EVENTUAL_RUN" 1 3
```

## Measurements and results

Each formal point runs for at least 180 seconds on each participating VM. Client
counts are 1, 2, 4, 8, and 10, allocated one client per VM from vm1 through vmC;
all ten servers remain running. The workload uses 100000 preloaded `bench` keys,
1 KiB unique PUT values, uniform key selection, and a 50/50 GET/PUT mix. Seeds
are 425, 426, and 427 in rounds 1, 2, and 3, matching the Strong rounds.

One configuration requires 45 minutes of measured workload plus synchronization,
preloading, smoke, and collection. Three rounds for both Eventual configurations
require 90 minutes of measured workload. Preload is not repeated between client
counts or rounds of a configuration. Changing configuration requires a new
snapshot and verified preload.

Local results are under `demo/test-results/$EVENTUAL_RUN/`:

```text
configuration.json                 actual Eventual mode, R/W, revision and ring
preflight.json                     new server PIDs and environment snapshot
preload-*-manifest.json             each preload attempt, including failures
preload-*.log                       preload console log
preload-manifest.json               latest successful verified preload only
smoke/                             ten-second test, excluded from formal results
c1-r1/summary.json                  combined 1-client, round-1 statistics
c2-r1/summary.json                  combined 2-client, round-1 statistics
... c4-r1, c8-r1, c10-r1, ... r2, r3
```

Each point also contains per-VM CSV/JSON files, console logs, actual mode/R/W
metadata, and before/after health checks. No Strong result directory is read or
written. Check the prepared environment without starting a workload with:

```sh
bash demo/scripts/eventual_experiment.sh check "$EVENTUAL_RUN"
```

This runner supports Eventual-noRR with the uniform workload for experiment (i).
It refuses Strong and Eventual-RR environments. The separate hot-key/read-repair
experiment (ii) still requires its own workload support.
