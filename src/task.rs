#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OpType {
    Add,
    Subtract,
    Multiply,
    Divide,
}

#[derive(Debug, Clone)]
pub struct Task {
    pub id: u64,
    pub op: OpType,
    pub a: i64,
    pub b: i64,
    pub arrival_time: u64,
    pub addr: u64,
}

impl Task {
    pub fn new(id: u64, op: OpType, a: i64, b: i64, arrival_time: u64) -> Self {
        Self { id, op, a, b, arrival_time, addr: id % 256 }
    }

    pub fn with_addr(id: u64, op: OpType, a: i64, b: i64, arrival_time: u64, addr: u64) -> Self {
        Self { id, op, a, b, arrival_time, addr }
    }

    pub fn execute(&self) -> i64 {
        match self.op {
            OpType::Add => self.a + self.b,
            OpType::Subtract => self.a - self.b,
            OpType::Multiply => self.a * self.b,
            OpType::Divide => if self.b != 0 { self.a / self.b } else { 0 },
        }
    }

    pub fn complexity(&self) -> u64 {
        match self.op {
            OpType::Add | OpType::Subtract => 1,
            OpType::Multiply => 2,
            OpType::Divide => 3,
        }
    }
}
