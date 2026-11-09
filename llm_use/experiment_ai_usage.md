# LLM use: performance experiments

We used OpenAI Codex to assist with planning, scripting, and troubleshooting our performance experiments. It helped translate the assignment requirements into experiment configurations, including replication factors, read/write quorums, client counts, workload distributions, durations, and repeated measurements.

Codex helped implement Go benchmark clients and Python/Bash scripts for coordinating clients across ten VMs, verifying preloaded data on all replicas, collecting raw latency samples, and aggregating results. For the read-repair experiment, it helped implement the workload in which 99% of GET and PUT operations select from ten hot keys. It also helped create plotting tools that calculate averages and sample standard deviations across repeated runs.

We used AI assistance to investigate deployment problems, configuration mismatches, file-path errors, and request timeouts. Validation included local Go race tests and Python tests. Synthetic fixtures were used only to test the aggregation and plotting pipeline, separately from actual experiment measurements.

AI reduced the effort required to prepare repeatable experiments and diagnose operational issues. However, its suggestions still required checking against the assignment and project implementation, especially regarding runtime configuration, preload completion, and timeout settings. Actual performance measurements must come from benchmark runs on the deployed VMs; AI-generated examples are not substitutes for experimental results.
