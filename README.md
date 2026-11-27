# Delta Layered Compute Architecture Simulator

A Rust software simulator for a GPU-like Delta Layered Compute Architecture.

## Overview

The simulator models a GPU-style compute fabric with:

* **Master Delta Core** – monitors all workload queues, computes workload deltas, predicts future demand from multi-scale sliding windows, and sends optimization recommendations.
* **Hierarchical Scheduler** – 3-level hierarchy Global Scheduler → ClusterScheduler → Regional Scheduler → Core; routing by smallest queue depth with per-cluster rebalance.
* **Layered Compute Core** – Layer1 local cache, Layer2 arithmetic execution, Layer3 local scheduling, Layer4 prediction agent with sliding window address history. L1/L2 layered cache with 4-directional sliding-window prefetch and per-core result memoisation for repeated work.
* **Master Register + Delta-only memory model** – delta-only memory storage with predictive prefetch broadcasts.
* **Sliding Window Workload Prediction** – multi-scale windows 128/1000/4000 ops for short/medium/long-term demand prediction, preallocates resources.
* **Dynamic Load Balancing** – affinity-aware dispatch, chunked layered roundabout queue, warp grouping, skim prefetch.
* **Split functional units** – each logical core contains ALU and FPU sub-units for Add/Sub and Mul/Div, enabling unit-aware dispatch.
* **Answer reuse** – per-core result cache for repeated `(op,a,b)` work to avoid redundant computation.

The simulator answers: *Does Layered Core + Master Delta + Sliding Window design outperform a traditional GPU architecture?*

## Architecture

### Master Delta Core
* Monitors all workload queues
* Computes workload deltas
* Predicts future demand from multi-scale sliding windows 128/1000/4000
* Sends optimization recommendations e.g. Increase preallocation, Medium-term demand surge, Queue depth high

### Global Scheduler
* Receives tasks
* Routes tasks to clusters by smallest queue depth
* Collects utilization metrics

### Cluster Scheduler
* Manages groups of regional schedulers
* Routes tasks to least-loaded region within cluster
* Enables sharding of Master Delta / Master Register for scale

### Regional Scheduler
* Manages groups of cores
* Rebalances workloads locally per cluster
* Reports metrics upward
* Implements chunked layered roundabout queue, affinity index dispatch, warp grouping, skim prefetch

### Layered Core
* **Layer 1:** Local L1 cache with L2 backing store, promotion on L2 hit, 4-directional sliding-window prefetch into L2→L1 with up/down cache sliding
* **Layer 2:** Arithmetic execution – Add, Subtract, Multiply, Divide with split ALU/FPU units
* **Layer 3:** Local scheduling / timing with unit-aware dispatch
* **Layer 4:** Prediction agent with sliding window address history and forward/backward prefetch
* **Answer reuse:** Per-core memoisation of `(op,a,b)` results to avoid redundant computation

### Sliding Window
* Multi-scale windows: short 128, medium 1000, long 4000 ops
* Predict next workload distribution and address stride
* Preallocate resources and pre-warm caches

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
  core.rs                Layered Core with split ALU/FPU units, L1/L2 cache, predictor, result memoisation
  cluster_scheduler.rs   Cluster Scheduler for 3-level hierarchy
  task.rs                Task + OpType
  queue.rs               Queue wrapper
  regional_scheduler.rs  Regional Scheduler with chunking, grouping, skim
  global_scheduler.rs    Global Scheduler with 3-level routing
  master_delta_core.rs   Master Delta Core + multi-scale PredictionWindow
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
* Hierarchy: 64 clusters × 8 regions × 8 cores = 4 096 logical cores
* Chunk size: 2 (auto-tuned best)
* Cache limit L1: 256, L2 = 4× L1
* Prefetch depth: 2 (auto-tuned best)
* Warp / group size: 32
* Arrivals per step: 0..6144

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
let best_chunk = 2usize;
let best_cache = 256usize;
let best_prefetch = 2usize;
```

`run_delta(seed, steps, chunk_size, cache_limit, prefetch_depth)` controls the Delta run.
`run_traditional(seed, steps)` controls the baseline.

## Benchmark Results

### 8-core baseline with layered L1/L2 + multi-scale windows + result reuse
Traditional GPU Scheduler – 8 cores
* Tasks completed: 6 839
* Avg queue depth: 2 449
* Cache hit rate: 70.8 %

Delta Layered + Master Register + Delta Memory + 3-level hierarchy + layered L1/L2 + multi-scale sliding windows + result reuse
* Tasks completed: 10 971
* Avg queue depth: 8.5
* Cache hit rate: 97.5 %

Improvement: +60.4 % tasks completed, ~287× lower queue depth, +26.7 pp cache hit.

### 4 k-core scale test
Traditional GPU Scheduler – 4 096 cores
* Tasks completed: 3 524 157
* Avg queue depth: 1 546 089
* Cache hit rate: 71.3 %

Delta Layered + 3-level hierarchy + layered L1/L2 + multi-scale windows + result reuse + 4-directional sliding + micro-split core + roundabout cache
* Tasks completed: 6 117 494
* Avg queue depth: 110
* Cache hit rate: 97.6 %

Improvement: +73.6 % tasks completed, ~14 000× lower queue depth, +26.3 pp cache hit.

### Scaling vs SIMT warp baseline
SIMT model is NVIDIA-like warp scheduler. Arrivals are fixed, so task count is arrival limited.

**8 192 cores – Delta 128×8×8 vs SIMT 256 SMs**
* SIMT: 6 100 111 tasks, 37.2 % util, avg queue 2 978.7
* Delta: 6 117 507 tasks, 77.5 % util, avg queue 1.56, cache hit 96.7 %
* vs SIMT: +0.29 % tasks, +40.2 pp util, ~1 900× lower queue depth

**16 384 cores – Delta 256×8×8 vs SIMT 512 SMs**
* SIMT: 6 100 111 tasks, 18.6 % util, avg queue 2 978.7
* Delta: 6 117 507 tasks, 38.5 % util, avg queue 0.00, cache hit 95.5 %
* vs SIMT: +0.29 % tasks, +19.9 pp util, queue depth ~2 978× lower

Delta maintains throughput with SIMT while keeping utilization ~2× higher and queue depth near zero as core count scales.

## Design Notes

* Core splitting: each logical core contains ALU and FPU sub-units, micro-split into Add/Sub/Mul/Div units. Scheduler is unit-aware via `is_idle_for_op`.
* Grouping / Warp: tasks are sorted by address and dispatched in warps of 32 for coalescing.
* Skim prefetch: optional look-ahead prefetch of upcoming addresses via Master Register.
* Auto-tune: sweep over chunk_size, cache_limit, prefetch_depth with tie-break on queue depth.
* Layered cache: L1 + L2 with promotion on L2 hit and 4-directional sliding-window prefetch into L2→L1. Up/down cache sliding demotes L1 evictions to L2 with roundabout eviction order inside core. Caches are fixed-size ring buffers linked layer-to-layer for speed.
* Multi-scale prediction: short/medium/long sliding windows in Master Delta Core for immediate / near-term / long-term guidance.
* 3-level hierarchy: Global → Cluster → Region → Core enables sharding of control plane for GPU-scale fabrics.
* Result reuse: per-core memoisation of `(op,a,b)` avoids redundant arithmetic for repeated work.
* Fixed-size layers: all hot structures are pre-allocated with fixed capacity and only grow with depth, keeping layers linked for cache-friendly access.

## How to extend

* Add new OpType variants in `task.rs`
* Change warp size in `RegionalScheduler::with_params`
* Adjust arrival distribution in `main.rs` `run_*` functions
* Add new metrics in `SimulationResult`

## License

This design is exclusively licensed to NVIDIA Corporation. See [license.md](license.md) for the full exclusive license agreement. No third-party use, reproduction or distribution is permitted.
