use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tokio::time::interval;
use tracing::{info, warn, error};
use anyhow::Result;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

use crate::trading::ExecutionEngine;

#[derive(Debug, Clone)]
pub enum FillStatus {
    YesFilled(Decimal),
    NoFilled(Decimal),
    BothFilled(Decimal, Decimal),
}

pub struct PartialFillHandler {
    pending: Arc<RwLock<HashMap<String, PartialArbState>>>,
    engine: Arc<ExecutionEngine>,
    max_hold_duration: Duration,
}

#[derive(Debug)]
struct PartialArbState {
    market_id: String,
    yes_token: String,
    no_token: String,
    yes_filled: Decimal,
    no_filled: Decimal,
    yes_price: Decimal,
    no_price: Decimal,
    created_at: Instant,
}

impl PartialFillHandler {
    pub fn new(engine: Arc<ExecutionEngine>) -> Self {
        Self {
            pending: Arc::new(RwLock::new(HashMap::new())),
            engine,
            max_hold_duration: Duration::from_secs(120),
        }
    }

    pub async fn handle_partial_fill(
        &self,
        market_id: &str,
        yes_token: &str,
        no_token: &str,
        yes_filled: Decimal,
        no_filled: Decimal,
        yes_price: Decimal,
        no_price: Decimal,
    ) -> Result<()> {
        let state = PartialArbState {
            market_id: market_id.to_string(),
            yes_token: yes_token.to_string(),
            no_token: no_token.to_string(),
            yes_filled,
            no_filled,
            yes_price,
            no_price,
            created_at: Instant::now(),
        };

        // Determine action
        if yes_filled > Decimal::ZERO && no_filled == Decimal::ZERO {
            info!("Partial fill: YES filled ({}) without NO", yes_filled);
            self.pending.write().await.insert(market_id.to_string(), state);
        } else if no_filled > Decimal::ZERO && yes_filled == Decimal::ZERO {
            info!("Partial fill: NO filled ({}) without YES", no_filled);
            self.pending.write().await.insert(market_id.to_string(), state);
        } else if yes_filled > Decimal::ZERO && no_filled > Decimal::ZERO {
            info!("Both sides filled - will merge naturally");
        }

        Ok(())
    }

    pub async fn start_monitoring(self: Arc<Self>) {
        let mut int = interval(Duration::from_secs(10));
        
        loop {
            int.tick().await;
            
            let mut pending = self.pending.write().await;
            let mut to_remove = Vec::new();
            
            for (market_id, state) in pending.iter() {
                if state.created_at.elapsed() > self.max_hold_duration {
                    warn!("{} timed out, exiting position", market_id);
                    
                    // Exit filled side
                    let (token, amount) = if state.yes_filled > Decimal::ZERO {
                        (&state.yes_token, state.yes_filled)
                    } else {
                        (&state.no_token, state.no_filled)
                    };
                    
                    if let Err(e) = self.engine.sell_at_price(token, dec!(0.01), amount).await {
                        error!("Failed to exit {}: {}", market_id, e);
                    }
                    
                    to_remove.push(market_id.clone());
                }
            }
            
            for id in to_remove {
                pending.remove(&id);
            }
        }
    }
}
