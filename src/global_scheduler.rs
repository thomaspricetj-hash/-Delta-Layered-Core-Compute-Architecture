use crate::regional_scheduler::RegionalScheduler;
use crate::task::Task;

pub struct GlobalScheduler {
    pub regions: Vec<RegionalScheduler>,
    pub time: u64,
}

impl GlobalScheduler {
    pub fn new(num_regions: usize, cores_per_region: usize) -> Self {
        Self::with_params(num_regions, cores_per_region, 4, 256, 2)
    }

    pub fn with_params(num_regions: usize, cores_per_region: usize, chunk_size: usize, cache_limit: usize, prefetch_depth: usize) -> Self {
        let regions = (0..num_regions)
            .map(|i| RegionalScheduler::with_params(i, cores_per_region, chunk_size, cache_limit, prefetch_depth, 0))
            .collect();
        Self { regions, time: 0 }
    }

    pub fn with_chunk(num_regions: usize, cores_per_region: usize, chunk_size: usize) -> Self {
        Self::with_params(num_regions, cores_per_region, chunk_size, 256, 2)
    }

    pub fn submit(&mut self, task: Task) {
        // route to region with smallest queue depth
        if let Some(region) = self.regions.iter_mut().min_by_key(|r| r.queue_depth()) {
            region.submit(task);
        } else {
            // fallback
            self.regions[0].submit(task);
        }
    }

    pub fn tick(&mut self, duration: u64, master_register: &mut crate::master_register::MasterRegister) {
        self.time += duration;
        for region in &mut self.regions {
            region.tick(duration, Some(master_register));
        }
    }

    pub fn total_metrics(&self) -> (f64, u64, usize) {
        let total_tasks: u64 = self.regions.iter().map(|r| r.tasks_completed).sum();
        let total_busy: u64 = self.regions.iter().flat_map(|r| r.cores.iter()).map(|c| c.total_busy_time).sum();
        let total_cores: usize = self.regions.iter().map(|r| r.cores.len()).sum();
        let utilization = if self.time > 0 && total_cores > 0 {
            total_busy as f64 / (total_cores as f64 * self.time as f64) * 100.0
        } else { 0.0 };
        let total_queue: usize = self.regions.iter().map(|r| r.queue_depth()).sum();
        (utilization, total_tasks, total_queue)
    }

    pub fn region_metrics(&self) -> Vec<(usize, f64, u64, usize)> {
        self.regions.iter().map(|r| {
            let (util, total, qlen) = r.metrics();
            (r.id, util, total, qlen)
        }).collect()
    }
}
