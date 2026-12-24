//! Time source of the authority. Tests and simulations move it by hand.
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

/// Milliseconds since the Unix epoch. The system clock is read once and then advanced
/// monotonically, so changing the computer's clock never expires a ready check.
#[derive(Clone, Debug)]
pub enum Clock {
    System { epoch: Duration, started: Instant },
    Manual(Arc<AtomicU64>),
}
impl Clock {
    pub fn system() -> Self {
        Self::System {
            started: Instant::now(),
            epoch: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default(),
        }
    }
    pub fn manual(start_ms: u64) -> Self {
        Self::Manual(Arc::new(AtomicU64::new(start_ms)))
    }
    pub fn now_ms(&self) -> u64 {
        match self {
            Self::System { epoch, started } => (*epoch + started.elapsed()).as_millis() as u64,
            Self::Manual(now) => now.load(Ordering::Relaxed),
        }
    }
    /// Moves a manual clock; the system clock ignores this.
    pub fn advance(&self, milliseconds: u64) {
        if let Self::Manual(now) = self {
            now.fetch_add(milliseconds, Ordering::Relaxed);
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn manual_time_only_moves_when_told() {
        let clock = Clock::manual(5);
        let shared = clock.clone();
        clock.advance(10);
        assert_eq!(shared.now_ms(), 15);
        let system = Clock::system();
        let first = system.now_ms();
        system.advance(1_000_000);
        assert!(system.now_ms() - first < 100_000);
    }
}
