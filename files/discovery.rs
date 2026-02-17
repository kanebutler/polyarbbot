use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::time::{sleep, Duration};
use chrono::Utc;
use anyhow::Result;
use tracing::{info, warn, error};
use polymarket_client_sdk::gamma::{Client as GammaClient, types::MarketFilter};

use crate::config::Config;

#[derive(Debug, Clone)]
pub struct MarketInfo {
    pub id: String,
    pub condition_id: String,
    pub yes_token: String,
    pub no_token: String,
    pub end_time: i64,
    pub crypto_symbol: String,
}

pub struct MarketWindow {
    pub markets: Vec<MarketInfo>,
    pub window_start: i64,
    pub window_end: i64,
}

impl MarketWindow {
    pub fn is_expired(&self) -> bool {
        Utc::now().timestamp() >= self.window_end
    }
}

pub struct MarketDiscovery {
    config: Arc<Config>,
}

impl MarketDiscovery {
    pub fn new(config: Arc<Config>) -> Self {
        Self { config }
    }

    pub async fn run(&self, tx: mpsc::Sender<MarketWindow>) -> Result<()> {
        let client = GammaClient::default();
        
        loop {
            let now = Utc::now();
            let window_start = (now.timestamp() / 300) * 300;
            let window_end = window_start + 300;
            
            match self.fetch_markets(&client, window_start).await {
                Ok(markets) => {
                    if !markets.is_empty() {
                        info!("Discovered {} markets for window {}", markets.len(), window_start);
                        let window = MarketWindow {
                            markets,
                            window_start,
                            window_end,
                        };
                        
                        if tx.send(window).await.is_err() {
                            error!("Market channel closed");
                            break;
                        }
                    } else {
                        warn!("No markets found for window {}", window_start);
                    }
                }
                Err(e) => {
                    error!("Failed to fetch markets: {}", e);
                }
            }
            
            // Sleep until next window
            let next_window = window_end - self.config.advance_secs as i64;
            let sleep_duration = (next_window - Utc::now().timestamp()).max(0) as u64;
            sleep(Duration::from_secs(sleep_duration)).await;
        }
        
        Ok(())
    }

    async fn fetch_markets(&self, client: &GammaClient, timestamp: i64) -> Result<Vec<MarketInfo>> {
        let filter = MarketFilter {
            active: true,
            archived: false,
            closed: false,
            ..Default::default()
        };
        
        let markets = client.get_markets(Some(filter)).await?;
        
        let mut result = Vec::new();
        for market in markets {
            // Filter for 5-minute crypto markets
            let is_crypto = self.config.crypto_symbols.iter()
                .any(|sym| market.question.to_lowercase().contains(sym));
                
            let is_5min = market.description.to_lowercase().contains("5 minute") ||
                         market.question.to_lowercase().contains("5m");
                         
            if is_crypto && is_5min {
                if let (Some(yes_token), Some(no_token)) = (market.yes_token, market.no_token) {
                    result.push(MarketInfo {
                        id: market.id,
                        condition_id: market.condition_id,
                        yes_token,
                        no_token,
                        end_time: market.end_date.timestamp(),
                        crypto_symbol: market.question.split_whitespace().next().unwrap_or("").to_lowercase(),
                    });
                }
            }
        }
        
        Ok(result)
    }
}
