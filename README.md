# TARDEM

[![CI](https://github.com/littlecrawler/ICRAIC_2026_SourceCode/actions/workflows/ci.yml/badge.svg)](https://github.com/littlecrawler/ICRAIC_2026_SourceCode/actions/workflows/ci.yml)

The **Task Allocation and Resource Dispatch Engine for Multi-Robot Systems
(TARDEM)** is a Rust-based concurrency testbed for healthcare service robot
coordination.

The [2026-10-06 dispatch study](benchmark-results/revision-20261006/README.md)
adds blocking FIFO and ready-scan policies alongside the original tail retry,
with **540 new measured runs, six workload families, and 64,800 task traces**.
The manuscript also retains the original **60-run, 3,600-completion scalability
study** before these direct comparisons. The two datasets have different
protocols and are analyzed separately.
See the [point-by-point changes](docs/revision_changes.md) for the implementation
and evidence added in this revision. All 14 automated tests pass locally.

TARDEM is a compact, in-process simulator for studying shared task dispatch,
exclusive zone access, and heartbeat-based liveness monitoring. It makes the
coordination state and failure modes small enough to inspect and reproduce.

This repository does not implement robot navigation, networking, sensing,
actuation, or clinical safety. A passing simulation is not evidence that a
physical robot system is safe for hospital deployment.

## What is implemented

- A mutex-protected FIFO task queue shared by worker threads.
- One mutex per zone, allowing work in different zones to overlap
  while preventing simultaneous occupancy of the same zone.
- A read-write-locked robot registry with idle, busy, and offline transitions.
- A three-second heartbeat timeout and offline-to-idle recovery path.
- Retry-safe dispatch: if a task's zone is occupied, the task moves to the back
  of the queue instead of being discarded.
- Configurable task-preserving blocking FIFO and order-preserving ready scan.
- Runtime counters, twelve integration tests, two benchmark tests, and
  reproducible scalability and policy-comparison experiments with raw observations.

```mermaid
flowchart LR
    W[Robot worker threads] --> C
    M[Heartbeat monitor] --> R
    subgraph C[RobotCoordinator]
      Q[FIFO task queue] <--> Z[Per-zone locks]
      Q <--> R[Robot registry]
      R --> S[Statistics]
    end
```

The default dispatch API, `dispatch_next_task`, uses tail retry (R).
`dispatch_next_task_with_policy` also supports blocking FIFO (B) and ready
scan (S). The steps below describe tail retry when a task is available.

1. Validate that the robot is registered, responsive, and idle.
2. Pop the queue head while holding the queue lock.
3. Attempt its zone lock without blocking.
4. If the zone is busy, move the task to the tail and return `ZoneBusy`.
5. After acquiring the lock, recheck the worker. If the check fails, release
   the lock and restore the task to the queue front.
6. Mark the eligible worker as busy and return the task with its lock guard.
   The worker holds the guard during service, releases the zone and records
   completion.

## Quick start

Install a stable Rust toolchain with Rust 2024 edition support, then run:

```powershell
cd robot_coordination
cargo run
```

The demonstration covers concurrent processing, occupied-zone retry, and
heartbeat timeout/recovery. It takes several seconds because task durations and
the timeout are simulated with wall-clock sleeps.

## Validate the implementation

From `robot_coordination`:

```powershell
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets
```

The current suite checks unique registration, FIFO queue behavior, zone mutual
exclusion, retry without task loss, heartbeat timeout and recovery, and a
concurrent ten-task run. Tests provide regression evidence for the exercised
schedules; they are not formal verification.

## Reproduce the scalability experiment

```powershell
cd robot_coordination
cargo run --release --bin benchmark
```

Defaults: 60 deterministic tasks, three round-robin zones, 20 ms of simulated
work per task, one through six worker threads, and ten runs per worker count.
The executable asserts complete task accounting in every run and writes both
raw and aggregated CSV files to the Git-ignored `benchmark-results/local/`
directory. This keeps new reproduction runs separate from the original
2026-09-15 measurements used by the paper.

| Workers | Mean throughput (tasks/s) | Mean per-run p95 completion time (ms) | Mean denials | Jain fairness |
| ------: | ------------------------: | ----------------: | ------------: | ------------: |
| 1 | 49.074 | 1161.474 | 0.0 | 1.0000 |
| 2 | 98.123 | 590.254 | 0.0 | 1.0000 |
| 3 | 142.053 | 402.045 | 27.0 | 1.0000 |
| 4 | 141.733 | 402.907 | 284.9 | 0.9838 |
| 5 | 142.949 | 399.366 | 541.5 | 0.9660 |
| 6 | 144.282 | 395.400 | 792.2 | 0.9350 |

All 60 runs completed all 60 tasks with an empty residual queue. Throughput
plateaus once worker count reaches the three independent zones; extra workers
mainly add failed lock attempts. Both the [raw runs](benchmark-results/raw_runs.csv)
and [summary](benchmark-results/summary.csv) are versioned so readers can audit
individual observations or inspect the aggregate. See the
[benchmark protocol and environment](benchmark-results/README.md) for the
separate local-output workflow.

## Repository map

```text
.
|-- robot_coordination/                 Rust library, demos, tests, benchmarks
|-- benchmark-results/                  Separate September and October datasets
|-- scripts/                            Independent analysis and hash verification
|-- docs/revision_changes.md            Point-by-point technical changes
`-- .github/workflows/ci.yml            Formatting, lint, and test checks
```

Unpublished manuscripts, figure assets, and submission materials are maintained
locally. The `/paper/` and `/manuscript/` directories are Git-ignored.
After publication, we will add the paper and its figures to this repository
in accordance with the publisher's sharing policy.

## Experimental data used in the paper

The original scalability study used measurements recorded on 2026-09-15:

- [`benchmark-results/raw_runs.csv`](benchmark-results/raw_runs.csv) contains
  the original measurements for each of the 60 runs.
- [`benchmark-results/summary.csv`](benchmark-results/summary.csv) contains
  statistics calculated from those measurements.

The experiment was run after the retry-safe dispatch fix: one through six
workers, ten runs per worker count, 60 tasks per run, three zones, and 20 ms
per task.

The revised comparison uses the separate **2026-10-06 measurements** in
[`benchmark-results/revision-20261006/`](benchmark-results/revision-20261006/README.md).
They directly compare three dispatch policies across six workload families with
1, 3, and 6 workers, ten repetitions, and 120 tasks per run. The dated directory
includes inputs, per-task events, independent validation, and paired uncertainty
estimates. The original measurements above support the manuscript's initial
scalability experiment (Sections IV-A and V-A, Table III); the new results support
the direct comparisons (Table IV and [Fig. 3](benchmark-results/revision-20261006/README.md#reading-figure-3)).
The two studies are analyzed separately.

From the repository root, use Node.js 22 or later to verify the SHA-256
manifest and check the original summaries against the recorded runs.

```powershell
node scripts/verify_snapshot.mjs
node scripts/analyze_original_scalability.mjs benchmark-results
```

The [policy comparison guide](benchmark-results/revision-20261006/README.md#reproduce)
explains how to reconstruct the metrics from the 64,800 task records or run
the experiment again.

## Repository availability

The source code and reference benchmark data are included in the supplementary
archive as a fixed snapshot for reproduction. The
[project repository](https://github.com/littlecrawler/ICRAIC_2026_SourceCode)
is publicly accessible at the time of submission. Its visibility may change
in the future.

This statement concerns repository access and does not alter the terms of the
MIT License.

## License

This project is licensed under the [MIT License](LICENSE).
