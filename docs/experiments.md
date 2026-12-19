# Experiment Plan (Flink Parallelism and Performance)

This document defines the test plan for the demo environment.

## Scope

- compare `parallelism = 1`, `2`, `4`,
- measure throughput and latency,
- observe operator placement across TaskManagers,
- test behavior under different generator loads.

## Parallelism Scenarios

1. **Parallelism = 1**
   - baseline (minimum resources),
   - reference point for later measurements.
2. **Parallelism = 2**
   - parallel execution distributed across TaskManagers.
3. **Parallelism = 4**
   - fuller utilization of `sensor-data` partitions (4 partitions),
   - requires 4 available task slots across the cluster.

## Metrics to Collect

- **Throughput**:
  - input and output records per second.
- **Latency**:
  - end-to-end latency (generator -> sink).
- **Resource usage**:
  - CPU and RAM on control/worker hosts (for example `192.168.0.100`, `192.168.0.101`, `192.168.0.102`).

## Operator Placement Observation

- check where subtasks are scheduled in the Flink UI,
- record how evenly load is distributed across TaskManagers,
- compare whether higher parallelism reduces bottlenecks.

## Generator Load Tests

Planned levels:

- **low** (for example 50 msg/s),
- **medium** (for example 200 msg/s),
- **high** (for example 500+ msg/s).

TODO (next phase):

- define final load values,
- add a results table template,
- document the latency measurement method.
