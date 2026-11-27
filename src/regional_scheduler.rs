use crate::core::Core;
use crate::queue::Queue;
use crate::task::Task;

pub struct RegionalScheduler {
    pub id: usize,
    pub cores: Vec<Core>,
    pub queue: Queue,
    pub time: u64,
    pub tasks_completed: u64,
    pub boost_ticks_remaining: u64,
    pub chunk_size: usize,
    pub cache_limit: usize,
    pub prefetch_depth: usize,
    pub skim_depth: usize,
    pub group_size: usize,
}

impl RegionalScheduler {
    pub fn new(id: usize, num_cores: usize) -> Self {
        Self::with_params(id, num_cores, 4, 256, 2, 4)
    }

    pub fn with_params(id: usize, num_cores: usize, chunk_size: usize, cache_limit: usize, prefetch_depth: usize, skim_depth: usize) -> Self {
        let cores = (0..num_cores).map(|i| Core::with_params(id * 100 + i, cache_limit, prefetch_depth)).collect();
        Self { id, cores, queue: Queue::new(), time: 0, tasks_completed: 0, boost_ticks_remaining: 0, chunk_size, cache_limit, prefetch_depth, skim_depth, group_size: 32 }
    }

    pub fn with_chunk(id: usize, num_cores: usize, chunk_size: usize) -> Self {
        Self::with_params(id, num_cores, chunk_size, 256, 2, 4)
    }

    pub fn set_boost(&mut self, ticks: u64) {
        self.boost_ticks_remaining = ticks.max(self.boost_ticks_remaining);
    }

    pub fn submit(&mut self, task: Task) {
        self.queue.push(task);
    }

    pub fn tick(&mut self, duration: u64, mut master_register: Option<&mut crate::master_register::MasterRegister>) {
        self.time += duration;
        // apply boost decay
        if self.boost_ticks_remaining > 0 {
            self.boost_ticks_remaining -= duration;
        }
        // Skim pass: look ahead in queue and prefetch addresses into core caches
        if self.skim_depth > 0 {
            if let Some(mr) = master_register.as_deref() {
                let peek_count = self.skim_depth.min(self.queue.len());
                // collect peeked tasks addresses
                let peeked_addrs: Vec<u64> = self.queue.inner.iter().take(peek_count).map(|t| t.addr).collect();
                for core in &mut self.cores {
                    if !core.is_idle(self.time) { continue; }
                    for &addr in &peeked_addrs {
                        if !core.local_cache.contains_key(&addr) {
                            let val = mr.read(addr);
                            if core.local_cache.len() < core.cache_limit {
                                core.local_cache.insert(addr, val);
                            }
                        }
                    }
                }
            }
        }
        // Chunked layered processing: process tasks in chunks per core
        let chunk_size = self.chunk_size;
        let mut reassigned = Vec::new();
        // First collect a chunk from the queue to improve locality
        let mut chunk = Vec::new();
        while chunk.len() < chunk_size * self.cores.len() {
            if let Some(t) = self.queue.pop() {
                chunk.push(t);
            } else { break; }
        }
        // Layered roundabout reordering: sort by address to improve locality
        chunk.sort_by_key(|t| t.addr);
        // Grouped dispatch: assign tasks to cores with best affinity and unit-aware idle check
        let mut remaining_tasks = chunk;
        let group_size = self.group_size;
        for core in &mut self.cores {
            if remaining_tasks.is_empty() { break; }
            let take = chunk_size.min(group_size);
            let mut assigned = 0;
            while assigned < take && !remaining_tasks.is_empty() {
                // Find best task for this core where the functional unit is idle
                let mut best_idx = None;
                let mut best_score = -1isize;
                for i in 0..remaining_tasks.len() {
                    let t = &remaining_tasks[i];
                    if !core.is_idle_for_op(self.time, &t.op) { continue; }
                    let score = if core.local_cache.contains_key(&t.addr) { 2 } else { 0 } as isize;
                    if score > best_score {
                        best_score = score;
                        best_idx = Some(i);
                    }
                }
                if let Some(idx) = best_idx {
                    let task = remaining_tasks.remove(idx);
                    let mut exec = task.complexity();
                    if self.boost_ticks_remaining > 0 {
                        exec = (exec * 8 + 9) / 10;
                        if exec == 0 { exec = 1; }
                    }
                    let mr_for_core = master_register.as_deref();
                    core.assign(&task, self.time, exec, mr_for_core);
                    self.tasks_completed += 1;
                    if let Some(mr) = master_register.as_mut() {
                        let result = task.execute();
                        mr.write(task.addr, result);
                    }
                    assigned += 1;
                } else {
                    break;
                }
            }
        }
        // Return any leftover tasks to the queue
        for t in remaining_tasks { reassigned.push(t); }
        // Requeue tasks that couldn't be assigned
        for t in reassigned {
            self.queue.push(t);
        }
    }

    pub fn utilization(&self) -> f64 {
        if self.time == 0 { return 0.0; }
        let busy: u64 = self.cores.iter().map(|c| c.total_busy_time).sum();
        busy as f64 / (self.cores.len() as f64 * self.time as f64) * 100.0
    }

    pub fn queue_depth(&self) -> usize {
        self.queue.len()
    }

    pub fn metrics(&self) -> (f64, u64, usize) {
        let total = self.cores.iter().map(|c| c.tasks_completed).sum::<u64>();
        (self.utilization(), total, self.queue.len())
    }
}
