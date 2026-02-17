use std::sync::atomic::{AtomicU64, AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tracing::{warn, error};

pub struct CircuitBreaker {
    threshold: u32,
    timeout: Duration,
    failures: AtomicU64,
    last_failure: RwLock<Option<Instant>>,
    open: AtomicBool,
}

impl CircuitBreaker {
    pub fn new(threshold: u32, timeout: Duration) -> Self {
        Self {
            threshold,
            timeout,
            failures: AtomicU64::new(0),
            last_failure: RwLock::new(None),
            open: AtomicBool::new(false),
        }
    }

    pub fn is_open(&self) -> bool {
        if self.open.load(Ordering::Relaxed) {
            if let Some(last) = *self.last_failure.try_read().unwrap() {
                if last.elapsed() > self.timeout {
                    self.open.store(false, Ordering::Relaxed);
                    self.failures.store(0, Ordering::Relaxed);
                    return false;
                }
            }
            true
        } else {
            false
        }
    }

    pub fn record_success(&self) {
        self.failures.store(0, Ordering::Relaxed);
        self.open.store(false, Ordering::Relaxed);
    }

    pub fn record_failure(&self) {
        let count = self.failures.fetch_add(1, Ordering::Relaxed) + 1;
        *self.last_failure.write_blocking() = Some(Instant::now());
        
        if count >= self.threshold as u64 {
            self.open.store(true, Ordering::Relaxed);
            error!("Circuit breaker OPENED after {} failures", count);
        }
    }
}
