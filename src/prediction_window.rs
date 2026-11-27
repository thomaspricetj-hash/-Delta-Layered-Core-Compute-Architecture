use std::collections::VecDeque;

pub struct PredictionWindow {
    window_size: usize,
    arrivals_per_tick: VecDeque<usize>,
    op_distribution: [usize; 4],
}

impl PredictionWindow {
    pub fn new(window_size: usize) -> Self {
        Self {
            window_size,
            arrivals_per_tick: VecDeque::with_capacity(window_size),
            op_distribution: [0; 4],
        }
    }

    pub fn record(&mut self, arrivals: usize, op_idx: usize) {
        if self.arrivals_per_tick.len() >= self.window_size {
            self.arrivals_per_tick.pop_front();
        }
        self.arrivals_per_tick.push_back(arrivals);
        if op_idx < 4 {
            self.op_distribution[op_idx] += 1;
        }
        // keep distribution bounded by window
        let total_ops: usize = self.op_distribution.iter().sum();
        if total_ops > self.window_size * 4 {
            // simple decay
            for v in self.op_distribution.iter_mut() {
                *v = (*v * 9) / 10;
            }
        }
    }

    pub fn average_arrivals(&self) -> f64 {
        if self.arrivals_per_tick.is_empty() {
            return 0.0;
        }
        let sum: usize = self.arrivals_per_tick.iter().sum();
        sum as f64 / self.arrivals_per_tick.len() as f64
    }

    pub fn predict_next_arrivals(&self) -> f64 {
        // simple linear extrapolation using last two points
        let len = self.arrivals_per_tick.len();
        if len < 2 {
            return self.average_arrivals();
        }
        let a = *self.arrivals_per_tick.get(len - 2).unwrap() as f64;
        let b = *self.arrivals_per_tick.get(len - 1).unwrap() as f64;
        let delta = b - a;
        b + delta * 0.5 // dampened
    }

    pub fn predict_op_distribution(&self) -> [f64; 4] {
        let total: usize = self.op_distribution.iter().sum();
        if total == 0 {
            return [0.25; 4];
        }
        self.op_distribution.map(|c| c as f64 / total as f64)
    }
}
