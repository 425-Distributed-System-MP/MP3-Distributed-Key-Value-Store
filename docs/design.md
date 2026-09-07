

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


## grep Command Validation

How do we validate a grep command construct? Including what options are available.

Options:
1. No validation. Rely on native grep execution to validate the command at each machine
2. Keep a list/mapping of all valid grep flags and argument constructs, perform full validation locally at the querying machine
3. Some combination

**Decision:**
Combination: Local semantic command validation using regex, native grep validation as fallback. If the local search (or any 1 VM) fails on an invalid command construct, return early. 

What the regex covers? Syntax
- Flags preceded by dashes (single or double dash)
- Only alphanumeric characters within flag names
- Syntactically appropriate regex expressions (must compile)
- Assumes `grep` and filename presence are covered at the query level

What the regex doesnt cover?
- Invalid flags
- Missing/invalid flag arguments


**Rationale**
Relying on native grep exection at each machine causes latency overhead in the worst case scenario (invalid grep commands). However, maintaining and validating every possible grep construct locally is also non-trivial and adds latency for the good path. So we perform a lightweight semantic validation to catch the basic invalid constructs before the network requests are made, while relying on native grep parsing as a fallback. Since an invalid command decision is deterministic, we can short-circuit the query if any one machine reports a validation error.