use crate::delta_memory::DeltaMemory;
use std::collections::VecDeque;

pub struct MasterRegister {
    pub delta_memory: DeltaMemory,
    pub delta_log: VecDeque<(u64, i64)>,
    pub max_log: usize,
}

impl MasterRegister {
    pub fn new(max_log: usize) -> Self {
        Self {
            delta_memory: DeltaMemory::new(),
            delta_log: VecDeque::with_capacity(max_log),
            max_log,
        }
    }

    pub fn write(&mut self, addr: u64, val: i64) {
        let old = self.delta_memory.read(addr);
        let delta = val - old;
        if delta != 0 {
            self.delta_memory.write(addr, val);
            if self.delta_log.len() >= self.max_log {
                self.delta_log.pop_front();
            }
            self.delta_log.push_back((addr, delta));
        }
    }

    pub fn read(&self, addr: u64) -> i64 {
        self.delta_memory.read(addr)
    }

    pub fn broadcast_deltas(&self, n: usize) -> Vec<(u64, i64)> {
        self.delta_log.iter().rev().take(n).cloned().collect()
    }

    pub fn total_deltas(&self) -> usize {
        self.delta_memory.delta_count()
    }
}
