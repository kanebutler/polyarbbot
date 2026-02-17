use std::sync::Arc;
use std::time::{Duration, Instant};
use anyhow::{Result, anyhow};
use alloy::signers::local::LocalSigner;
use polymarket_client_sdk::clob::{Client, Config as ClobConfig};
use polymarket_client_sdk::clob::types::{OrderType as SdkOrderType, Side, SignatureType};
use rust_decimal::Decimal;
use tokio::sync::{Mutex, RwLock};
use tracing::{info, error, debug};

use super::{ArbitrageOpportunity, ExecutionResult};
use super::nonce::NonceManager;
use crate::config::Config;
use crate::risk::PositionTracker;

pub struct ExecutionEngine {
    config: Arc<Config>,
    client: Arc<Mutex<Client<LocalSigner>>>,
    tracker: Arc<PositionTracker>,
    last_trade: Arc<RwLock<Instant>>,
}

impl ExecutionEngine {
    pub async fn new(
        config: Arc<Config>,
        tracker: Arc<PositionTracker>,
    ) -> Result<Self> {
        let signer = LocalSigner::from_str(&config.private_key)?
            .with_chain_id(Some(137u64));
            
        let clob_config = ClobConfig::builder().use_server_time(true).build();
        let client = Client::new("https://clob.polymarket.com", clob_config)?
            .authentication_builder(&signer);
            
        let client = if let Some(proxy) = &config.proxy_address {
            client.funder(proxy.parse()?)
                .signature_type(SignatureType::Proxy)
                .authenticate().await?
        } else {
            client.authenticate().await?
        };

        Ok(Self {
            config,
            client: Arc::new(Mutex::new(client)),
            tracker,
            last_trade: Arc::new(RwLock::new(Instant::now() - Duration::from_secs(10))),
        })
    }

    pub async fn execute(&self, opp: ArbitrageOpportunity) -> Result<ExecutionResult> {
        {
            let last = *self.last_trade.read().await;
            if last.elapsed().as_millis() < self.config.trade_cooldown_ms as i128 {
                return Err(anyhow!("Trade cooldown active"));
            }
        }

        debug!("Executing arbitrage for {}: YES={}bps, NO={}bps, size={}", 
               opp.market_id, opp.yes_price, opp.no_price, opp.size);

        let yes_price_dec = Decimal::from(opp.yes_price) / Decimal::from(10000);
        let no_price_dec = Decimal::from(opp.no_price) / Decimal::from(10000);
        let size_dec = Decimal::from(opp.size);

        let client = self.client.lock().await;
        
        // Build orders
        let yes_order = client.limit_order()
            .token_id(opp.yes_token_id.parse()?)
            .side(Side::Buy)
            .price(yes_price_dec)
            .size(size_dec)
            .order_type(SdkOrderType::GTC)
            .build().await?;
            
        let no_order = client.limit_order()
            .token_id(opp.no_token_id.parse()?)
            .side(Side::Buy)
            .price(no_price_dec)
            .size(size_dec)
            .order_type(SdkOrderType::GTC)
            .build().await?;

        // Submit batch
        let results = client.post_orders(vec![yes_order, no_order]).await?;
        
        if results.len() != 2 {
            return Err(anyhow!("Unexpected result count: {}", results.len()));
        }

        let yes_filled = results[0].taking_amount;
        let no_filled = results[1].taking_amount;
        
        // Update tracker
        self.tracker.update_exposure(
            &opp.market_id,
            yes_price_dec * yes_filled,
            no_price_dec * no_filled,
        ).await;

        *self.last_trade.write().await = Instant::now();

        let profit = if yes_filled > Decimal::ZERO && no_filled > Decimal::ZERO {
            let min_fill = yes_filled.min(no_filled);
            let cost = (yes_price_dec * yes_filled) + (no_price_dec * no_filled);
            let revenue = min_fill;
            (revenue - cost).to_f64().unwrap_or(0.0)
        } else {
            0.0
        };

        Ok(ExecutionResult {
            yes_filled,
            no_filled,
            profit,
        })
    }

    pub async fn wind_down(&self) -> Result<()> {
        let client = self.client.lock().await;
        client.cancel_all_orders().await?;
        info!("All orders cancelled");
        Ok(())
    }
    
    pub async fn sell_at_price(&self, token: &str, price: Decimal, size: Decimal) -> Result<()> {
        let client = self.client.lock().await;
        let order = client.limit_order()
            .token_id(token.parse()?)
            .side(Side::Sell)
            .price(price)
            .size(size)
            .order_type(SdkOrderType::GTC)
            .build().await?;
            
        client.post_order(order).await?;
        Ok(())
    }
    
    pub async fn market_buy(&self, token: &str, size: Decimal) -> Result<()> {
        // Market buy = limit order at price 1.0
        self.sell_at_price(token, Decimal::ONE, size).await
    }
}
