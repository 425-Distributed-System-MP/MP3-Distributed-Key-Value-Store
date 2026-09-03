

# Design Decisions Documentation

## Membership state
How do we track which machines are in the distributed network?

Options: 
1. Hardcode available machine list for all instances
2. Detect peer machines in real time

**Decision:**
Hard code machine list

**Rationale:**
This is the simplest solution to kick off with. We can switch to real-time detection later.


## Query execution model
How do we execute the core distributed search logic?

Options: 
1. Pull context from all machines and do a full search locally.
2. Search on each machine in isolation and merge results locally.

**Decision:**
Search on each machine in isolation and merge results locally.

**Rationale:**
We optimize for memory and network bandwidth, allowing each machine to perform its search in isolation and only send a condensed result over the network for the running machine to collate. For now, we're treating frequent/infrequent patterns as the same and we can optimize for different query patterns when we have things running with real metrics to evaluate e.g caching 
Reversibility is also easier to achieve if we need to switch from this to a full context local search.


## Fault tolerance & alive status tracking

How do we track which machines are alive?

Options:
1. Do a health check before every search query
2. Poll machines intermittently and record when any fails to respond

**Decision:**
Poll all currently alive machines every xxx (TBD) seconds. Store alive status in a local map for all machines in the network. An actual search query that fails should also update the alive status of the associated machine.

**Rationale:**
Sending a health check before the actual search query adds latency overhead for every query execution.


## Transport Protocol

Options: net/rpc, gRPC, or raw sockets

**Decision:**
gRPC

**Rationale:**
Familiarity.

## Benchmarking & Graph Plotting

How do we trace query execution and measure latency?

Options:
1. Use the trace package for Go and manage traces using visualization tools like Grafana
2. Manually record start and end times for each request/operation and plot end-to-end latency using recorded datapoints.

**Decision:**
Manual record

**Rationale:**
Easy to implement for this project.