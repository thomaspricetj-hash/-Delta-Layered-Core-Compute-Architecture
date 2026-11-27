use crate::regional_scheduler::RegionalScheduler;
use crate::task::Task;

pub struct ClusterScheduler {
    pub id: usize,
    pub regions: Vec<RegionalScheduler>,
    pub time: u64,
    pub tasks_completed: u64,
}

impl ClusterScheduler {
    pub fn with_params(cluster_id: usize, regions_per_cluster: usize, cores_per_region: usize, chunk_size: usize, cache_limit: usize, prefetch_depth: usize) -> Self {
        let regions = (0..regions_per_cluster)
            .map(|i| {
                let region_id = cluster_id * 1000 + i;
                RegionalScheduler::with_params(region_id, cores_per_region, chunk_size, cache_limit, prefetch_depth, 0)
            })
            .collect();
        Self { id: cluster_id, regions, time: 0, tasks_completed: 0 }
    }

    pub fn submit(&mut self, task: Task) {
        // route to region with smallest queue depth within cluster
        if let Some(region) = self.regions.iter_mut().min_by_key(|r| r.queue_depth()) {
            region.submit(task);
        } else {
            self.regions[0].submit(task);
        }
    }

    pub fn tick(&mut self, duration: u64, master_register: &mut crate::master_register::MasterRegister) {
        self.time += duration;
        for region in &mut self.regions {
            region.tick(duration, Some(master_register));
        }
        self.tasks_completed = self.regions.iter().map(|r| r.tasks_completed).sum();
    }

    pub fn queue_depth(&self) -> usize {
        self.regions.iter().map(|r| r.queue_depth()).sum()
    }

    pub fn total_metrics(&self) -> (f64, u64, usize) {
        let total_tasks: u64 = self.regions.iter().map(|r| r.tasks_completed).sum();
        let total_busy: u64 = self.regions.iter().flat_map(|r| r.cores.iter()).map(|c| c.total_busy_time).sum();
        let total_cores: usize = self.regions.iter().map(|r| r.cores.len()).sum();
        let utilization = if self.time > 0 && total_cores > 0 {
            total_busy as f64 / (total_cores as f64 * self.time as f64) * 100.0
        } else { 0.0 };
        let total_queue = self.queue_depth();
        (utilization, total_tasks, total_queue)
    }
}
