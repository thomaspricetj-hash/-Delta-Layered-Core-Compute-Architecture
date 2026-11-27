use crate::core::Core;
use crate::queue::Queue;
use crate::task::Task;

pub struct Scheduler {
    pub cores: Vec<Core>,
    pub queue: Queue,
    pub time: u64,
}

impl Scheduler {
    pub fn new(num_cores: usize) -> Self {
        let cores = (0..num_cores).map(Core::new).collect();
        Self { cores, queue: Queue::new(), time: 0 }
    }

    pub fn submit(&mut self, task: Task) {
        self.queue.push(task);
    }

    pub fn tick(&mut self, duration: u64) {
        self.time += duration;
        // simple assignment
        while let Some(task) = self.queue.pop() {
            if let Some(core) = self.cores.iter_mut().find(|c| c.is_idle(self.time)) {
                let exec_duration = task.complexity();
                core.assign(&task, self.time, exec_duration, None);
            } else {
                self.queue.push(task);
                break;
            }
        }
    }

    pub fn metrics(&self) -> (f64, u64, usize) {
        let total_tasks = self.cores.iter().map(|c| c.tasks_completed).sum::<u64>();
        let utilization = if self.time > 0 {
            let busy: u64 = self.cores.iter().map(|c| c.total_busy_time).sum();
            busy as f64 / (self.cores.len() as f64 * self.time as f64) * 100.0
        } else { 0.0 };
        (utilization, total_tasks, self.queue.len())
    }

    pub fn arrival_rate_window(&self, window: &crate::prediction_window::PredictionWindow) -> f64 {
        window.average_arrivals()
    }
}
