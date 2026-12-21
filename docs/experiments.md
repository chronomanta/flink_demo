# Experiment Plan (Flink Parallelism and Processing Rate)

This document describes the experiment scenarios used in the demo environment. The cluster has two TaskManagers with 4 task slots each.

## Scope

- compare `parallelism = 1`, `2`, `4`, and `8`,
- observe input and output throughput,
- observe operator placement across TaskManagers,
- compare resource usage, active subtasks, backpressure, and busy time.

## Experiment A - Streaming at 1000 records/s

| Scenario | Parallelism |
|---:|---:|
| A1 | 1 |
| A2 | 2 |

The generator publishes at a target rate of approximately 1000 records/s. The pipeline processes incoming records continuously.

## Experiment B - Streaming at 15000 records/s

| Scenario | Parallelism |
|---:|---:|
| B1 | 1 |
| B2 | 2 |
| B3 | 4 |

The generator publishes at a target rate of approximately 15000 records/s. The purpose is to compare operator placement and resource usage while keeping the generator load constant.

## Experiment C - Preloaded Kafka backlog

| Scenario | Parallelism |
|---:|---:|
| C1 | 1 |
| C2 | 2 |
| C3 | 4 |
| C4 | 8 |

Before starting the Flink job, the generator writes approximately 9 million records to `sensor-data`. The job then reads the backlog from Kafka, so this is streaming processing over previously accumulated data rather than a Batch API job.

The input topic has 4 partitions. Parallelism 8 is diagnostic: source subtasks can use at most one subtask per available partition, while downstream operators may still have 8 subtasks.

## Metrics

- `Records In/s` and `Records Out/s`,
- `Records In/s per TaskManager`,
- active subtasks and cluster slots,
- CPU and memory usage,
- backpressure and busy time.

## Methodological Limitation

Each scenario was executed once. The results describe the tested hardware and software configuration and do not quantify measurement variability or provide universal Apache Flink performance guarantees.
