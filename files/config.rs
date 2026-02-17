use anyhow::{Result, Context};
use rust_decimal::Decimal;
use std::env;

#[derive(Debug, Clone)]
pub struct Config {
    pub private_key: String,
    pub proxy_address: Option<String>,
    pub builder_api_key: Option<String>,
    pub builder_secret: Option<String>,
    pub builder_passphrase: Option<String>,
    pub crypto_symbols: Vec<String>,
    pub max_order_size_usdc: Decimal,
    pub min_profit_bps: u32,
    pub min_size: u32,
    pub slippage_bps: u32,
    pub advance_secs: u64,
    pub max_exposure_usdc: Decimal,
    pub max_concurrent_arbs: usize,
    pub trade_cooldown_ms: u64,
    pub wind_down_before_end_secs: u64,
    pub merge_interval_secs: u64,
    pub metrics_port: u16,
    pub polygon_rpc: String,
}

impl Config {
    pub fn from_env() -> Result<Self> {
        dotenvy::dotenv().ok();
        
        Ok(Self {
            private_key: env::var("POLYMARKET_PRIVATE_KEY")
                .context("POLYMARKET_PRIVATE_KEY required")?,
            proxy_address: env::var("POLYMARKET_PROXY_ADDRESS").ok(),
            builder_api_key: env::var("POLY_BUILDER_API_KEY").ok(),
            builder_secret: env::var("POLY_BUILDER_SECRET").ok(),
            builder_passphrase: env::var("POLY_BUILDER_PASSPHRASE").ok(),
            crypto_symbols: env::var("CRYPTO_SYMBOLS")
                .unwrap_or_else(|_| "btc,eth,sol,xrp".into())
                .split(',')
                .map(|s| s.trim().to_lowercase())
                .collect(),
            max_order_size_usdc: env::var("MAX_ORDER_SIZE_USDC")
                .unwrap_or_else(|_| "50.0".into())
                .parse()?,
            min_profit_bps: env::var("MIN_PROFIT_BPS")
                .unwrap_or_else(|_| "50".into())
                .parse()?,
            min_size: env::var("MIN_SIZE")
                .unwrap_or_else(|_| "100".into())
                .parse()?,
            slippage_bps: env::var("SLIPPAGE_BPS")
                .unwrap_or_else(|_| "10".into())
                .parse()?,
            advance_secs: env::var("MARKET_REFRESH_ADVANCE_SECS")
                .unwrap_or_else(|_| "5".into())
                .parse()?,
            max_exposure_usdc: env::var("MAX_EXPOSURE_USDC")
                .unwrap_or_else(|_| "500.0".into())
                .parse()?,
            max_concurrent_arbs: env::var("MAX_CONCURRENT_ARBS")
                .unwrap_or_else(|_| "3".into())
                .parse()?,
            trade_cooldown_ms: env::var("TRADE_COOLDOWN_MS")
                .unwrap_or_else(|_| "1000".into())
                .parse()?,
            wind_down_before_end_secs: env::var("WIND_DOWN_BEFORE_END_SECS")
                .unwrap_or_else(|_| "60".into())
                .parse()?,
            merge_interval_secs: env::var("MERGE_INTERVAL_SECS")
                .unwrap_or_else(|_| "60".into())
                .parse()?,
            metrics_port: env::var("METRICS_PORT")
                .unwrap_or_else(|_| "9090".into())
                .parse()?,
            polygon_rpc: env::var("POLYGON_RPC")
                .unwrap_or_else(|_| "https://polygon-rpc.com".into()),
        })
    }
}
