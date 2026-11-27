use crate::cluster_scheduler::ClusterScheduler;
use crate::regional_scheduler::RegionalScheduler;
use crate::task::Task;

pub struct GlobalScheduler {
    pub clusters: Vec<ClusterScheduler>,
    pub time: u64,
}

impl GlobalScheduler {
    pub fn new(num_regions: usize, cores_per_region: usize) -> Self {
        Self::with_params(num_regions, cores_per_region, 4, 256, 2)
    }

    pub fn with_params(num_regions: usize, cores_per_region: usize, chunk_size: usize, cache_limit: usize, prefetch_depth: usize) -> Self {
        // Legacy 2-level API: treat num_regions as clusters with 1 region each for backward compat
        let clusters = (0..num_regions)
            .map(|i| ClusterScheduler::with_params(i, 1, cores_per_region, chunk_size, cache_limit, prefetch_depth))
            .collect();
        Self { clusters, time: 0 }
    }

    pub fn with_three_levels(num_clusters: usize, regions_per_cluster: usize, cores_per_region: usize, chunk_size: usize, cache_limit: usize, prefetch_depth: usize) -> Self {
        let clusters = (0..num_clusters)
            .map(|i| ClusterScheduler::with_params(i, regions_per_cluster, cores_per_region, chunk_size, cache_limit, prefetch_depth))
            .collect();
        Self { clusters, time: 0 }
    }

    pub fn with_chunk(num_regions: usize, cores_per_region: usize, chunk_size: usize) -> Self {
        Self::with_params(num_regions, cores_per_region, chunk_size, 256, 2)
    }

    pub fn submit(&mut self, task: Task) {
        // route to cluster with smallest queue depth
        if let Some(cluster) = self.clusters.iter_mut().min_by_key(|c| c.queue_depth()) {
            cluster.submit(task);
        } else {
            self.clusters[0].submit(task);
        }
    }

    pub fn tick(&mut self, duration: u64, master_register: &mut crate::master_register::MasterRegister) {
        self.time += duration;
        for cluster in &mut self.clusters {
            cluster.tick(duration, master_register);
        }
    }

    pub fn total_metrics(&self) -> (f64, u64, usize) {
        let total_tasks: u64 = self.clusters.iter().map(|c| c.tasks_completed).sum();
        let total_busy: u64 = self.clusters.iter().flat_map(|c| c.regions.iter()).flat_map(|r| r.cores.iter()).map(|c| c.total_busy_time).sum();
        let total_cores: usize = self.clusters.iter().flat_map(|c| c.regions.iter()).map(|r| r.cores.len()).sum();
        let utilization = if self.time > 0 && total_cores > 0 {
            total_busy as f64 / (total_cores as f64 * self.time as f64) * 100.0
        } else { 0.0 };
        let total_queue: usize = self.clusters.iter().map(|c| c.queue_depth()).sum();
        (utilization, total_tasks, total_queue)
    }

    pub fn region_metrics(&self) -> Vec<(usize, f64, u64, usize)> {
        self.clusters.iter().flat_map(|c| c.regions.iter()).map(|r| {
            let (util, total, qlen) = r.metrics();
            (r.id, util, total, qlen)
        }).collect()
    }
}
