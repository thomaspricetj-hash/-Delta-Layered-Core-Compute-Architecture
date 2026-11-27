use crate::task::Task;
use std::collections::{HashMap, VecDeque};

pub struct Core {
    pub id: usize,
    pub alu_busy_until: u64,
    pub fpu_busy_until: u64,
    pub tasks_completed: u64,
    pub total_busy_time: u64,
    pub local_cache: HashMap<u64, i64>,
    pub l2_cache: HashMap<u64, i64>,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub addr_history: VecDeque<u64>,
    pub result_cache: HashMap<(crate::task::OpType, i64, i64), i64>,
    pub cache_limit: usize,
    pub l2_limit: usize,
    pub prefetch_depth: usize,
}

impl Core {
    pub fn new(id: usize) -> Self {
        Self::with_params(id, 256, 2)
    }

    pub fn with_params(id: usize, cache_limit: usize, prefetch_depth: usize) -> Self {
        let l2_limit = cache_limit * 4;
        Self { id, alu_busy_until: 0, fpu_busy_until: 0, tasks_completed: 0, total_busy_time: 0, local_cache: HashMap::new(), l2_cache: HashMap::new(), cache_hits: 0, cache_misses: 0, addr_history: VecDeque::with_capacity(64), result_cache: HashMap::new(), cache_limit, l2_limit, prefetch_depth }
    }

    pub fn is_idle(&self, now: u64) -> bool {
        // Conservative: core idle only when both units idle
        now >= self.alu_busy_until && now >= self.fpu_busy_until
    }

    pub fn is_idle_for_op(&self, now: u64, op: &crate::task::OpType) -> bool {
        match op {
            crate::task::OpType::Add | crate::task::OpType::Subtract => now >= self.alu_busy_until,
            _ => now >= self.fpu_busy_until,
        }
    }

    pub fn assign(&mut self, task: &Task, now: u64, duration: u64, master_register: Option<&crate::master_register::MasterRegister>) {
        // Layered cache check: L1 then L2
        let addr = task.addr;
        let l1_hit = self.local_cache.contains_key(&addr);
        let l2_hit = !l1_hit && self.l2_cache.contains_key(&addr);
        let miss_penalty = if l1_hit { 0 } else if l2_hit { 1 } else { 2 };
        if l1_hit {
            self.cache_hits += 1;
        } else if l2_hit {
            self.cache_hits += 1;
            // promote to L1
            if let Some(v) = self.l2_cache.get(&addr).cloned() {
                self.local_cache.insert(addr, v);
            }
        } else {
            self.cache_misses += 1;
            if let Some(mr) = master_register {
                let val = mr.read(addr);
                self.l2_cache.insert(addr, val);
                self.local_cache.insert(addr, val);
            }
        }
        // Layer4 prediction with sliding window on address access
        if self.addr_history.len() >= 2 {
            let len = self.addr_history.len();
            let a = *self.addr_history.get(len - 2).unwrap();
            let b = *self.addr_history.get(len - 1).unwrap();
            let delta = b.wrapping_sub(a);
            for step in 1..=self.prefetch_depth {
                let predicted = b.wrapping_add(delta.wrapping_mul(step as u64));
                if let Some(mr) = master_register {
                    // prefetch into L2 then L1
                    if !self.l2_cache.contains_key(&predicted) {
                        let v = mr.read(predicted);
                        if self.l2_cache.len() < self.l2_limit {
                            self.l2_cache.insert(predicted, v);
                        }
                    }
                    if !self.local_cache.contains_key(&predicted) {
                        if let Some(v) = self.l2_cache.get(&predicted).cloned() {
                            if self.local_cache.len() < self.cache_limit {
                                self.local_cache.insert(predicted, v);
                            }
                        }
                    }
                }
            }
        }
        if self.addr_history.len() >= 64 {
            self.addr_history.pop_front();
        }
        self.addr_history.push_back(addr);

        // Result reuse: check answer cache for repeated same work
        let key = (task.op, task.a, task.b);
        let result = if let Some(&cached) = self.result_cache.get(&key) {
            cached
        } else {
            let r = task.execute();
            self.result_cache.insert(key, r);
            r
        };
        // write back to both levels
        self.local_cache.insert(addr, result);
        self.l2_cache.insert(addr, result);
        if self.local_cache.len() > self.cache_limit {
            if let Some(key) = self.local_cache.keys().next().cloned() {
                self.local_cache.remove(&key);
            }
        }
        if self.l2_cache.len() > self.l2_limit {
            if let Some(key) = self.l2_cache.keys().next().cloned() {
                self.l2_cache.remove(&key);
            }
        }

        let effective_duration = duration + miss_penalty;
        // Choose functional unit based on operation type
        let is_alu = matches!(task.op, crate::task::OpType::Add | crate::task::OpType::Subtract);
        let start = now;
        if is_alu {
            let unit_start = self.alu_busy_until.max(start);
            self.alu_busy_until = unit_start + effective_duration;
            self.total_busy_time += effective_duration;
        } else {
            let unit_start = self.fpu_busy_until.max(start);
            self.fpu_busy_until = unit_start + effective_duration;
            self.total_busy_time += effective_duration;
        }
        self.tasks_completed += 1;
    }
}
