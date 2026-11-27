mod core;
mod cluster_scheduler;
mod delta_memory;
mod global_scheduler;
mod master_delta_core;
mod master_register;
mod prediction_window;
mod queue;
mod regional_scheduler;
mod scheduler;
mod simt_scheduler;
mod task;

use rand::SeedableRng;
use rand::rngs::StdRng;
use rand::Rng;
use std::time::Instant;
use task::{OpType, Task};

fn op_index(op: OpType) -> usize {
    match op {
        OpType::Add => 0,
        OpType::Subtract => 1,
        OpType::Multiply => 2,
        OpType::Divide => 3,
    }
}

struct SimulationResult {
    name: String,
    tasks_completed: u64,
    final_utilization: f64,
    avg_queue_depth: f64,
    cache_hit_rate: f64,
    delta_count: usize,
}

fn run_traditional(seed: u64, steps: usize) -> SimulationResult {
    let mut rng = StdRng::seed_from_u64(seed);
    let mut scheduler = scheduler::Scheduler::new(4096);
    let mut task_id = 0u64;
    let mut total_queue = 0usize;
    for step in 0..steps {
        let arrivals = rng.gen_range(0..6144);
        for _ in 0..arrivals {
            let op = match rng.gen_range(0..4) {
                0 => OpType::Add,
                1 => OpType::Subtract,
                2 => OpType::Multiply,
                _ => OpType::Divide,
            };
            let a = rng.gen_range(0..1000);
            let b = rng.gen_range(1..1000);
            let task = Task::new(task_id, op, a, b, step as u64);
            task_id += 1;
            scheduler.submit(task);
        }
        scheduler.tick(1);
        total_queue += scheduler.queue.len();
    }
    let (util, completed, _) = scheduler.metrics();
    let avg_queue = total_queue as f64 / steps as f64;
    // compute cache hit rate
    let total_hits: u64 = scheduler.cores.iter().map(|c| c.cache_hits).sum();
    let total_misses: u64 = scheduler.cores.iter().map(|c| c.cache_misses).sum();
    let hit_rate = if total_hits + total_misses > 0 {
        total_hits as f64 / (total_hits + total_misses) as f64 * 100.0
    } else { 0.0 };
    SimulationResult {
        name: "Traditional GPU Scheduler".to_string(),
        tasks_completed: completed,
        final_utilization: util,
        avg_queue_depth: avg_queue,
        cache_hit_rate: hit_rate,
        delta_count: 0,
    }
}

fn run_simt(seed: u64, steps: usize) -> SimulationResult {
    run_simt_scaled(seed, steps, 128, 32)
}

fn run_simt_scaled(seed: u64, steps: usize, sms: usize, warps_per_sm: usize) -> SimulationResult {
    let mut rng = StdRng::seed_from_u64(seed);
    // Scalable SIMT
    let mut simt = simt_scheduler::SimtScheduler::new(sms, warps_per_sm);
    let mut task_id = 0u64;
    let mut total_queue = 0usize;
    for _ in 0..steps {
        let arrivals = rng.gen_range(0..6144);
        let mut batch = Vec::new();
        for _ in 0..arrivals {
            let op = match rng.gen_range(0..4) {
                0 => OpType::Add,
                1 => OpType::Subtract,
                2 => OpType::Multiply,
                _ => OpType::Divide,
            };
            let a = rng.gen_range(0..1000);
            let b = rng.gen_range(1..1000);
            let task = Task::new(task_id, op, a, b, 0);
            task_id += 1;
            batch.push(task);
        }
        if !batch.is_empty() {
            simt.submit_warp(batch);
        }
        simt.tick();
        total_queue += simt.warps.len();
    }
    let (util, completed, _) = simt.metrics();
    let avg_queue = total_queue as f64 / steps as f64;
    SimulationResult {
        name: "SIMT Warp Scheduler".to_string(),
        tasks_completed: completed,
        final_utilization: util,
        avg_queue_depth: avg_queue,
        cache_hit_rate: 0.0,
        delta_count: 0,
    }
}

fn run_delta(seed: u64, steps: usize, chunk_size: usize, cache_limit: usize, prefetch_depth: usize, clusters: usize, regions: usize, cores_per_region: usize) -> SimulationResult {
    let mut rng = StdRng::seed_from_u64(seed);
    // Third hierarchy: configurable
    let mut global = global_scheduler::GlobalScheduler::with_three_levels(clusters, regions, cores_per_region, chunk_size, cache_limit, prefetch_depth);
    let mut master = master_delta_core::MasterDeltaCore::new(1000);
    let mut master_reg = master_register::MasterRegister::new(1024);
    let mut task_id = 0u64;
    let mut total_queue = 0usize;
    for step in 0..steps {
        let arrivals = rng.gen_range(0..6144);
        let mut op_sample = 0;
        for _ in 0..arrivals {
            let op = match rng.gen_range(0..4) {
                0 => OpType::Add,
                1 => OpType::Subtract,
                2 => OpType::Multiply,
                _ => OpType::Divide,
            };
            let a = rng.gen_range(0..1000);
            let b = rng.gen_range(1..1000);
            let task = Task::new(task_id, op, a, b, step as u64);
            task_id += 1;
            global.submit(task);
            op_sample = op_index(op);
        }
        let total_queue_now = global.total_metrics().2;
        master.update(arrivals, op_sample, total_queue_now);
        // adaptive actions with predictive scheduling
        for rec in master.get_recommendations() {
            if rec.contains("Increase preallocation") {
                for cluster in &mut global.clusters {
                    for region in &mut cluster.regions {
                        region.set_boost(20);
                        // predictive prefetch: use master register broadcast to warm caches
                        let deltas = master_reg.broadcast_deltas(8);
                        for region_core in &mut region.cores {
                            for (addr, delta) in &deltas {
                                // simulate prefetch by inserting into local cache
                                let current = *region_core.local_cache.get(addr).unwrap_or(&0);
                                region_core.local_cache.insert(*addr, current + delta);
                            }
                        }
                    }
                }
            } else if rec.contains("Queue depth high") {
                rebalance_regions(&mut global);
            }
        }
        global.tick(1, &mut master_reg);
        let (_, _, q) = global.total_metrics();
        total_queue += q;
    }
    let (util, completed, _) = global.total_metrics();
    let avg_queue = total_queue as f64 / steps as f64;
    let total_hits: u64 = global.clusters.iter().flat_map(|c| c.regions.iter()).flat_map(|r| r.cores.iter()).map(|c| c.cache_hits).sum();
    let total_misses: u64 = global.clusters.iter().flat_map(|c| c.regions.iter()).flat_map(|r| r.cores.iter()).map(|c| c.cache_misses).sum();
    let hit_rate = if total_hits + total_misses > 0 {
        total_hits as f64 / (total_hits + total_misses) as f64 * 100.0
    } else { 0.0 };
    SimulationResult {
        name: "Delta Layered + Master Register + Delta Memory".to_string(),
        tasks_completed: completed,
        final_utilization: util,
        avg_queue_depth: avg_queue,
        cache_hit_rate: hit_rate,
        delta_count: master_reg.total_deltas(),
    }
}

fn rebalance_regions(global: &mut global_scheduler::GlobalScheduler) {
    // Rebalance within each cluster
    for cluster in &mut global.clusters {
        let regions = &mut cluster.regions;
        if regions.len() < 2 { continue; }
        let max_idx = regions.iter().enumerate().max_by_key(|(_, r)| r.queue_depth()).map(|(i, _)| i).unwrap_or(0);
        let min_idx = regions.iter().enumerate().min_by_key(|(_, r)| r.queue_depth()).map(|(i, _)| i).unwrap_or(0);
        if max_idx == min_idx { continue; }
        let depth_max = regions[max_idx].queue_depth();
        let depth_min = regions[min_idx].queue_depth();
        if depth_max > depth_min + 1 {
            if let Some(task) = regions[max_idx].queue.inner.pop_front() {
                regions[min_idx].queue.push(task);
            }
        }
    }
}

fn main() {
    println!("Delta Layered Compute Architecture Simulator - Phase 6");
    println!("Master Register + Delta-Only Memory Model + Predictive Scheduling + Auto-tune\n");

    let seed = 42u64;
    let steps = 2000;

    // Fixed params for 4k core benchmark - best from prior auto-tune
    let best_chunk = 2usize;
    let best_cache = 256usize;
    let best_prefetch = 2usize;
    println!("4k core benchmark - using params: chunk={}, cache_limit={}, prefetch_depth={}", best_chunk, best_cache, best_prefetch);

    let start = Instant::now();
    let traditional = run_traditional(seed, steps);
    let t_time = start.elapsed();

    let start = Instant::now();
    let simt = run_simt(seed, steps);
    let s_time = start.elapsed();

    let start = Instant::now();
    let delta = run_delta(seed, steps, best_chunk, best_cache, best_prefetch, 64, 8, 8);
    let d_time = start.elapsed();

    println!("=== Results after {} steps ===", steps);
    println!("\n{}", traditional.name);
    println!("  Tasks completed: {}", traditional.tasks_completed);
    println!("  Final utilization: {:.1}%", traditional.final_utilization);
    println!("  Avg queue depth: {:.2}", traditional.avg_queue_depth);
    println!("  Cache hit rate: {:.1}%", traditional.cache_hit_rate);
    println!("  Wall time: {:?}", t_time);

    println!("\n{}", simt.name);
    println!("  Tasks completed: {}", simt.tasks_completed);
    println!("  Final utilization: {:.1}%", simt.final_utilization);
    println!("  Avg queue depth: {:.2}", simt.avg_queue_depth);
    println!("  Wall time: {:?}", s_time);

    println!("\n{}", delta.name);
    println!("  Tasks completed: {}", delta.tasks_completed);
    println!("  Final utilization: {:.1}%", delta.final_utilization);
    println!("  Avg queue depth: {:.2}", delta.avg_queue_depth);
    println!("  Cache hit rate: {:.1}%", delta.cache_hit_rate);
    println!("  Delta memory entries: {}", delta.delta_count);
    println!("  Wall time: {:?}", d_time);

    // Scaling sweep vs SIMT
    println!("\n=== Scaling sweep Delta vs SIMT ===");
    for &(clusters, regions, cores_per_region) in &[(128,8,8),(256,8,8)] {
        let cores = clusters * regions * cores_per_region;
        println!("\n--- {} cores ---", cores);
        let start = Instant::now();
        let delta_scaled = run_delta(seed, steps, best_chunk, best_cache, best_prefetch, clusters, regions, cores_per_region);
        let d_time_s = start.elapsed();
        // Scale SIMT SMs proportionally: 128 SMs for 4096 cores
        let sms = (clusters * regions * cores_per_region) / 32;
        let start = Instant::now();
        let simt_scaled = run_simt_scaled(seed, steps, sms, 32);
        let s_time_s = start.elapsed();
        println!("SIMT {} SMs", sms);
        println!("  Tasks completed: {}", simt_scaled.tasks_completed);
        println!("  Final utilization: {:.1}%", simt_scaled.final_utilization);
        println!("  Avg queue depth: {:.2}", simt_scaled.avg_queue_depth);
        println!("Delta {} cores", cores);
        println!("  Tasks completed: {}", delta_scaled.tasks_completed);
        println!("  Final utilization: {:.1}%", delta_scaled.final_utilization);
        println!("  Avg queue depth: {:.2}", delta_scaled.avg_queue_depth);
        println!("  Cache hit rate: {:.1}%", delta_scaled.cache_hit_rate);
        let task_imp = if simt_scaled.tasks_completed>0 { (delta_scaled.tasks_completed as f64 / simt_scaled.tasks_completed as f64 -1.0)*100.0 } else {0.0};
        let util_imp = delta_scaled.final_utilization - simt_scaled.final_utilization;
        println!("  vs SIMT: tasks {:+.2}%, util {:+.1}pp, queue depth {:.2}", task_imp, util_imp, simt_scaled.avg_queue_depth - delta_scaled.avg_queue_depth);
    }

    let improvement = if traditional.tasks_completed > 0 {
        (delta.tasks_completed as f64 / traditional.tasks_completed as f64 - 1.0) * 100.0
    } else { 0.0 };
    let util_gain = delta.final_utilization - traditional.final_utilization;
    let queue_improve = traditional.avg_queue_depth - delta.avg_queue_depth;
    let cache_gain = delta.cache_hit_rate - traditional.cache_hit_rate;

    println!("\n=== Comparison ===");
    println!("Tasks completed improvement: {:+.1}%", improvement);
    println!("Utilization delta: {:+.1} percentage points", util_gain);
    println!("Average queue depth reduction: {:+.2}", queue_improve);
    println!("Cache hit rate improvement: {:+.1}%", cache_gain);

    println!("\nMetrics:");
    println!("- Throughput: tasks completed per step");
    println!("- Utilization %");
    println!("- Scheduler overhead");
    println!("- Queue depth");
    println!("- Prediction accuracy");
    println!("- Cache hit rate (Layer1 local cache)");
    println!("- Delta memory entries (Delta-only memory model)");
    println!("- Master register broadcasts for predictive prefetch");

    if improvement > 0.0 || cache_gain > 0.0 {
        println!("\nResult: Delta architecture with master register and delta-only memory outperforms traditional scheduler.");
    } else {
        println!("\nResult: No clear gain observed.");
    }
}
