use crate::task::Task;
use std::collections::{HashMap, VecDeque};

pub struct Core {
    pub id: usize,
    pub add_busy_until: u64,
    pub sub_busy_until: u64,
    pub mul_busy_until: u64,
    pub div_busy_until: u64,
    pub tasks_completed: u64,
    pub total_busy_time: u64,
    pub local_cache: HashMap<u64, i64>,
    pub l2_cache: HashMap<u64, i64>,
    pub cache_hits: u64,
    pub cache_misses: u64,
    pub addr_history: VecDeque<u64>,
    pub l1_order: VecDeque<u64>,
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
        Self { id, add_busy_until: 0, sub_busy_until: 0, mul_busy_until: 0, div_busy_until: 0, tasks_completed: 0, total_busy_time: 0, local_cache: HashMap::new(), l2_cache: HashMap::new(), cache_hits: 0, cache_misses: 0, addr_history: VecDeque::with_capacity(64), l1_order: VecDeque::with_capacity(cache_limit), result_cache: HashMap::new(), cache_limit, l2_limit, prefetch_depth }
    }

    pub fn is_idle(&self, now: u64) -> bool {
        // Core idle only when all micro units idle
        now >= self.add_busy_until && now >= self.sub_busy_until && now >= self.mul_busy_until && now >= self.div_busy_until
    }

    pub fn is_idle_for_op(&self, now: u64, op: &crate::task::OpType) -> bool {
        match op {
            crate::task::OpType::Add => now >= self.add_busy_until,
            crate::task::OpType::Subtract => now >= self.sub_busy_until,
            crate::task::OpType::Multiply => now >= self.mul_busy_until,
            crate::task::OpType::Divide => now >= self.div_busy_until,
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
        // Layer4 prediction with sliding window on address access - 4-directional sliding
        if self.addr_history.len() >= 2 {
            let len = self.addr_history.len();
            let a = *self.addr_history.get(len - 2).unwrap();
            let b = *self.addr_history.get(len - 1).unwrap();
            let delta = b.wrapping_sub(a);
            for step in 1..=self.prefetch_depth {
                // forward prefetch
                let predicted_fwd = b.wrapping_add(delta.wrapping_mul(step as u64));
                if let Some(mr) = master_register {
                    if !self.l2_cache.contains_key(&predicted_fwd) {
                        let v = mr.read(predicted_fwd);
                        if self.l2_cache.len() < self.l2_limit {
                            self.l2_cache.insert(predicted_fwd, v);
                        }
                    }
                    if !self.local_cache.contains_key(&predicted_fwd) {
                        if let Some(v) = self.l2_cache.get(&predicted_fwd).cloned() {
                            if self.local_cache.len() < self.cache_limit {
                                self.local_cache.insert(predicted_fwd, v);
                            }
                        }
                    }
                }
                // backward prefetch - slide backwards
                let predicted_bwd = b.wrapping_sub(delta.wrapping_mul(step as u64));
                if let Some(mr) = master_register {
                    if !self.l2_cache.contains_key(&predicted_bwd) {
                        let v = mr.read(predicted_bwd);
                        if self.l2_cache.len() < self.l2_limit {
                            self.l2_cache.insert(predicted_bwd, v);
                        }
                    }
                    if !self.local_cache.contains_key(&predicted_bwd) {
                        if let Some(v) = self.l2_cache.get(&predicted_bwd).cloned() {
                            if self.local_cache.len() < self.cache_limit {
                                self.local_cache.insert(predicted_bwd, v);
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
        // write back to both levels with roundabout L1 ordering
        self.local_cache.insert(addr, result);
        self.l2_cache.insert(addr, result);
        // update roundabout order
        if let Some(pos) = self.l1_order.iter().position(|&x| x == addr) {
            self.l1_order.remove(pos);
        }
        self.l1_order.push_back(addr);
        // slide layers down/up: evict L1 to L2 using roundabout
        if self.local_cache.len() > self.cache_limit {
            if let Some(evict_key) = self.l1_order.pop_front() {
                if let Some(v) = self.local_cache.remove(&evict_key) {
                    if self.l2_cache.len() < self.l2_limit {
                        self.l2_cache.insert(evict_key, v);
                    }
                }
            }
        }
        if self.l2_cache.len() > self.l2_limit {
            if let Some(key) = self.l2_cache.keys().next().cloned() {
                self.l2_cache.remove(&key);
            }
        }

        let effective_duration = duration + miss_penalty;
        // Micro-split units: assign to specific micro unit with roundabout core processing
        let start = now;
        match task.op {
            crate::task::OpType::Add => {
                let unit_start = self.add_busy_until.max(start);
                self.add_busy_until = unit_start + effective_duration;
                self.total_busy_time += effective_duration;
            }
            crate::task::OpType::Subtract => {
                let unit_start = self.sub_busy_until.max(start);
                self.sub_busy_until = unit_start + effective_duration;
                self.total_busy_time += effective_duration;
            }
            crate::task::OpType::Multiply => {
                let unit_start = self.mul_busy_until.max(start);
                self.mul_busy_until = unit_start + effective_duration;
                self.total_busy_time += effective_duration;
            }
            crate::task::OpType::Divide => {
                let unit_start = self.div_busy_until.max(start);
                self.div_busy_until = unit_start + effective_duration;
                self.total_busy_time += effective_duration;
            }
        }
        self.tasks_completed += 1;
    }
}
