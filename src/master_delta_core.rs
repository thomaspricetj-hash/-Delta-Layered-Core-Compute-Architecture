use crate::prediction_window::PredictionWindow;

pub struct MasterDeltaCore {
    pub short_window: PredictionWindow,
    pub medium_window: PredictionWindow,
    pub long_window: PredictionWindow,
    pub last_arrival_rate: f64,
    pub recommendations: Vec<String>,
}

impl MasterDeltaCore {
    pub fn new(_window_size: usize) -> Self {
        Self {
            short_window: PredictionWindow::new(128),
            medium_window: PredictionWindow::new(1000),
            long_window: PredictionWindow::new(4000),
            last_arrival_rate: 0.0,
            recommendations: Vec::new(),
        }
    }

    pub fn update(&mut self, arrivals: usize, op_idx: usize, queue_depth: usize) {
        self.short_window.record(arrivals, op_idx);
        self.medium_window.record(arrivals, op_idx);
        self.long_window.record(arrivals, op_idx);
        let current_rate = self.medium_window.average_arrivals();
        let short_pred = self.short_window.predict_next_arrivals();
        let medium_pred = self.medium_window.predict_next_arrivals();
        let long_pred = self.long_window.predict_next_arrivals();
        let delta_short = short_pred - self.last_arrival_rate;
        self.last_arrival_rate = current_rate;

        self.recommendations.clear();
        if delta_short > 0.5 {
            self.recommendations.push(format!("Increase preallocation: short-term predicted +{:.1} tasks/tick", delta_short));
        } else if delta_short < -0.5 {
            self.recommendations.push("Reduce idle cores to save power".to_string());
        }
        // multi-scale guidance
        if medium_pred > long_pred * 1.1 {
            self.recommendations.push("Medium-term demand surge, pre-warm clusters".to_string());
        }
        if queue_depth > 20 {
            self.recommendations.push("Queue depth high, consider load rebalance".to_string());
        }
    }

    pub fn get_recommendations(&self) -> &[String] {
        &self.recommendations
    }

    pub fn predicted_arrivals(&self) -> f64 {
        self.medium_window.predict_next_arrivals()
    }
}
