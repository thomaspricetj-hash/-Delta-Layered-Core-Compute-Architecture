use crate::prediction_window::PredictionWindow;

pub struct MasterDeltaCore {
    pub prediction_window: PredictionWindow,
    pub last_arrival_rate: f64,
    pub recommendations: Vec<String>,
}

impl MasterDeltaCore {
    pub fn new(window_size: usize) -> Self {
        Self {
            prediction_window: PredictionWindow::new(window_size),
            last_arrival_rate: 0.0,
            recommendations: Vec::new(),
        }
    }

    pub fn update(&mut self, arrivals: usize, op_idx: usize, queue_depth: usize) {
        self.prediction_window.record(arrivals, op_idx);
        let current_rate = self.prediction_window.average_arrivals();
        let predicted = self.prediction_window.predict_next_arrivals();
        let delta = predicted - self.last_arrival_rate;
        self.last_arrival_rate = current_rate;

        self.recommendations.clear();
        if delta > 0.5 {
            self.recommendations.push(format!("Increase preallocation: predicted +{:.1} tasks/tick", delta));
        } else if delta < -0.5 {
            self.recommendations.push("Reduce idle cores to save power".to_string());
        }
        if queue_depth > 20 {
            self.recommendations.push("Queue depth high, consider load rebalance".to_string());
        }
    }

    pub fn get_recommendations(&self) -> &[String] {
        &self.recommendations
    }

    pub fn predicted_arrivals(&self) -> f64 {
        self.prediction_window.predict_next_arrivals()
    }
}
