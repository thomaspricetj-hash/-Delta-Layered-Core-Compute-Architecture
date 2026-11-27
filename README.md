# Delta Layered Compute Architecture Simulator

A Rust software simulator for a GPU-like Delta Layered Compute Architecture.

## Overview

The simulator models a GPU-style compute fabric with:

* **Master Delta Core** – monitors all workload queues, computes workload deltas, predicts future demand from sliding windows, and sends optimization recommendations.
* **Hierarchical Scheduler** – Global Scheduler routes tasks to Regional Schedulers; Regional Schedulers manage groups of cores and rebalance locally.
* **Layered Compute Core** – Layer1 local cache, Layer2 arithmetic execution, Layer3 local scheduling, Layer4 prediction agent with sliding window address history.
* **Master Register + Delta-only memory model** – delta-only memory storage with predictive prefetch broadcasts.
* **Sliding Window Workload Prediction** – monitors last 1000 operations, predicts next workload distribution, preallocates resources.
* **Dynamic Load Balancing** – affinity-aware dispatch, chunked layered roundabout queue, warp grouping.
* **Split functional units** – each logical core contains ALU and FPU sub-units for Add/Sub and Mul/Div, enabling unit-aware dispatch.

The simulator answers: *Does Layered Core + Master Delta + Sliding Window design outperform a traditional GPU architecture?*

## Architecture

### Master Delta Core
* Monitors all workload queues
* Computes workload deltas
* Predicts future demand from sliding windows
* Sends optimization recommendations e.g. Increase preallocation, Queue depth high

### Global Scheduler
* Receives tasks
* Routes tasks to regional schedulers by smallest queue depth
* Collects utilization metrics

### Regional Scheduler
* Manages groups of cores
* Rebalances workloads locally
* Reports metrics upward
* Implements chunked layered roundabout queue, affinity index dispatch, warp grouping, skim prefetch

### Layered Core
* **Layer 1:** Local cache
* **Layer 2:** Arithmetic execution – Add, Subtract, Multiply, Divide
* **Layer 3:** Local scheduling / timing
* **Layer 4:** Prediction agent with sliding window address history and prefetch

### Sliding Window
* Monitor last 1000 operations
* Predict next workload distribution
* Preallocate resources

### Metrics
* Throughput – tasks completed per second
* Utilization %
* Scheduler overhead
* Queue depth
* Prediction accuracy
* Cache hit rate
* Delta memory entries

## Project Structure

```
src/
  main.rs                Benchmark entry point, auto-tune logic
  core.rs                Layered Core with split ALU/FPU units, cache, predictor
  task.rs                Task + OpType
  queue.rs               Queue wrapper
  regional_scheduler.rs  Regional Scheduler with chunking, grouping, skim
  global_scheduler.rs    Global Scheduler with hierarchical routing
  master_delta_core.rs   Master Delta Core + PredictionWindow
  master_register.rs     Master Register + DeltaMemory
  delta_memory.rs        Delta-only memory storage
  prediction_window.rs   Sliding window predictor
  scheduler.rs           Traditional flat scheduler baseline
Cargo.toml
```

## Build & Run

```bash
cd D:\gpu core
cargo run --release
```

The benchmark runs a 2 000-step simulation with seed 42.

Current default params:
* Regions: 4
* Cores per region: 2  → 8 logical cores total
* Chunk size: 64
* Cache limit: 256
* Prefetch depth: 2
* Warp / group size: 32
* Arrivals per step: 0..12

Output includes:
* Tasks completed
* Final utilization %
* Avg queue depth
* Cache hit rate
* Delta memory entries
* Improvement vs traditional

### Customizing the run

Edit `src/main.rs`:

```rust
let best_chunk = 64usize;
let best_cache = 256usize;
let best_prefetch = 2usize;
```

`run_delta(seed, steps, chunk_size, cache_limit, prefetch_depth)` controls the Delta run.
`run_traditional(seed, steps)` controls the baseline.

## Benchmark Results

Example run with high load:

Traditional GPU Scheduler – 8 cores
* Tasks completed: 6 839
* Avg queue depth: 2 449
* Cache hit rate: 70.8 %

Delta Layered + Master Register + Delta Memory + split core + unit-aware dispatch
* Tasks completed: 10 968
* Avg queue depth: 9.5
* Cache hit rate: 90.3 %

Improvement: +60.4 % tasks completed, ~257× lower queue depth, +19.5 pp cache hit.

## Design Notes

* Core splitting: each logical core contains ALU and FPU sub-units. Scheduler is unit-aware via `is_idle_for_op`.
* Grouping / Warp: tasks are sorted by address and dispatched in warps of 32 for coalescing.
* Skim prefetch: optional look-ahead prefetch of upcoming addresses via Master Register.
* Auto-tune: sweep over chunk_size, cache_limit, prefetch_depth, skim_depth, group_size with tie-break on queue depth.

## How to extend

* Add new OpType variants in `task.rs`
* Change warp size in `RegionalScheduler::with_params`
* Adjust arrival distribution in `main.rs` `run_*` functions
* Add new metrics in `SimulationResult`

## License

This design is exclusively licensed to NVIDIA Corporation. See [license.md](license.md) for the full exclusive license agreement. No third-party use, reproduction or distribution is permitted.
