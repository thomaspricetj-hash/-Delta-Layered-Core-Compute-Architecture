use std::collections::HashMap;

pub struct DeltaMemory {
    storage: HashMap<u64, i64>,
    deltas: Vec<(u64, i64)>, // address, delta
}

impl DeltaMemory {
    pub fn new() -> Self {
        Self {
            storage: HashMap::new(),
            deltas: Vec::new(),
        }
    }

    pub fn read(&self, addr: u64) -> i64 {
        *self.storage.get(&addr).unwrap_or(&0)
    }

    pub fn write(&mut self, addr: u64, new_val: i64) {
        let old = self.storage.get(&addr).copied().unwrap_or(0);
        let delta = new_val - old;
        if delta != 0 {
            self.deltas.push((addr, delta));
            self.storage.insert(addr, new_val);
        }
    }

    pub fn delta_count(&self) -> usize {
        self.deltas.len()
    }

    pub fn recent_deltas(&self, n: usize) -> Vec<(u64, i64)> {
        self.deltas.iter().rev().take(n).cloned().collect()
    }
}
