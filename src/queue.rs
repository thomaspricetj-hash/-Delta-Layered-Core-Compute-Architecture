pub struct Queue {
    pub inner: std::collections::VecDeque<super::task::Task>,
}

impl Queue {
    pub fn new() -> Self { Self { inner: std::collections::VecDeque::new() } }
    pub fn push(&mut self, task: super::task::Task) { self.inner.push_back(task); }
    pub fn pop(&mut self) -> Option<super::task::Task> { self.inner.pop_front() }
    pub fn len(&self) -> usize { self.inner.len() }
    pub fn is_empty(&self) -> bool { self.inner.is_empty() }
}
