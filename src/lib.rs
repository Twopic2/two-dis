use std::time::Duration;

pub mod protocal;
pub mod server;
pub mod storage;
pub mod actors;

pub const SLOW_CYCLE: Duration = Duration::from_millis(10);
