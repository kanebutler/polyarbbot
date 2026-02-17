use std::sync::atomic::{AtomicU64, Ordering};
use rust_decimal::Decimal;
use dashmap::DashMap;
use tracing::debug;

pub struct PositionTracker {
    max_exposure: Decimal,
    current_yes: AtomicU64,
    current_no: AtomicU64,
    positions: DashMap<String, (Decimal, Decimal)>,
}

impl PositionTracker {
    pub fn new(max: Decimal) -> Self {
        Self {
            max_exposure: max,
            current_yes: AtomicU64::new(0),
            current_no: AtomicU64::new(0),
            positions: DashMap::new(),
        }
    }

    pub async fn can_execute(&self, yes_cost: u64, no_cost: u64) -> bool {
        let yes = self.current_yes.load(Ordering::Relaxed);
        let no = self.current_no.load(Ordering::Relaxed);
        let total = Decimal::from(yes + no) / Decimal::from(1_000_000);
        let new_cost = Decimal::from(yes_cost + no_cost) / Decimal::from(1_000_000);
        total + new_cost < self.max_exposure
    }

    pub async fn update_exposure(&self, market: &str, yes: Decimal, no: Decimal) {
        let yes_micro = (yes * Decimal::from(1_000_000)).to_u64().unwrap_or(0);
        let no_micro = (no * Decimal::from(1_000_000)).to_u64().unwrap_or(0);
        
        self.current_yes.fetch_add(yes_micro, Ordering::Relaxed);
        self.current_no.fetch_add(no_micro, Ordering::Relaxed);
        
        self.positions.entry(market.to_string())
            .and_modify(|(y, n)| { *y += yes; *n += no })
            .or_insert((yes, no));
            
        debug!("Updated exposure for {}: YES={}, NO={}", market, yes, no);
    }
}
