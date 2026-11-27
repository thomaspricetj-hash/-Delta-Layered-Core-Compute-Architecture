use crate::task::{OpType, Task};
use std::collections::VecDeque;

const WARP_SIZE: usize = 32;

#[derive(Debug)]
pub struct Warp {
    pub tasks: Vec<Task>,
    pub pc: usize,
    pub active_mask: u32,
    pub diverged: bool,
}

impl Warp {
    pub fn new(tasks: Vec<Task>) -> Self {
        let len = tasks.len();
        Self {
            tasks,
            pc: 0,
            active_mask: if len == WARP_SIZE { u32::MAX } else { (1u32 << len) - 1 },
            diverged: false,
        }
    }

    pub fn is_complete(&self) -> bool {
        self.pc >= self.tasks.len()
    }
}

pub struct SimtScheduler {
    pub sm_count: usize,
    pub warps_per_sm: usize,
    pub warps: VecDeque<Warp>,
    pub tasks_completed: u64,
    pub total_cycles: u64,
}

impl SimtScheduler {
    pub fn new(sm_count: usize, warps_per_sm: usize) -> Self {
        Self {
            sm_count,
            warps_per_sm,
            warps: VecDeque::new(),
            tasks_completed: 0,
            total_cycles: 0,
        }
    }

    pub fn submit_warp(&mut self, tasks: Vec<Task>) {
        if tasks.len() > WARP_SIZE {
            for chunk in tasks.chunks(WARP_SIZE) {
                self.warps.push_back(Warp::new(chunk.to_vec()));
            }
        } else {
            self.warps.push_back(Warp::new(tasks));
        }
    }

    pub fn tick(&mut self) {
        self.total_cycles += 1;
        let active_warps = self.sm_count * self.warps_per_sm;
        let mut issued = 0;
        let mut new_warps = VecDeque::new();
        while let Some(mut warp) = self.warps.pop_front() {
            if issued >= active_warps {
                new_warps.push_back(warp);
                continue;
            }
            // simple divergence model: if op changes within warp, mark diverged and serialize
            let op = warp.tasks[warp.pc].op;
            let divergent = warp.tasks.iter().skip(warp.pc).take(WARP_SIZE).any(|t| t.op != op);
            if divergent && !warp.diverged {
                warp.diverged = true;
            }
            // issue one instruction per warp per cycle, serialized if diverged
            if warp.diverged {
                // execute one lane per cycle
                warp.pc += 1;
            } else {
                // execute whole warp
                warp.pc += WARP_SIZE;
            }
            issued += 1;
            if warp.is_complete() {
                self.tasks_completed += warp.tasks.len() as u64;
            } else {
                new_warps.push_back(warp);
            }
        }
        self.warps.append(&mut new_warps);
    }

    pub fn metrics(&self) -> (f64, u64, usize) {
        let utilization = if self.total_cycles > 0 {
            self.tasks_completed as f64 / (self.total_cycles as f64 * self.sm_count as f64 * self.warps_per_sm as f64) * 100.0
        } else { 0.0 };
        (utilization, self.tasks_completed, self.warps.len())
    }
}
