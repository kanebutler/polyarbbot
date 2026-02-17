use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, Semaphore};
use tokio::time::{sleep, interval};
use tracing::{info, warn, error};
use anyhow::Result;
use metrics::{counter, gauge, histogram};

use polymarket_arbitrage_bot::{
    config::Config,
    market::{MarketDiscovery, MarketWindow, OrderBookMonitor, BookUpdate},
    trading::{ExecutionEngine, ArbitrageOpportunity},
    risk::{PositionTracker, CircuitBreaker, PartialFillHandler},
};

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize tracing
    tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "info".into()))
        .with_target(false)
        .compact()
        .init();

    info!("🚀 Polymarket Arbitrage Bot v2.0 Starting...");
    
    let config = Arc::new(Config::from_env()?);
    
    // Initialize metrics server
    let metrics_port = config.metrics_port;
    tokio::spawn(async move {
        if let Err(e) = init_metrics(metrics_port).await {
            error!("Metrics server error: {}", e);
        }
    });

    // Initialize core components
    let circuit_breaker = Arc::new(CircuitBreaker::new(5, Duration::from_secs(60)));
    let position_tracker = Arc::new(PositionTracker::new(config.max_exposure_usdc));
    
    let execution_engine = Arc::new(
        ExecutionEngine::new(config.clone(), position_tracker.clone()).await?
    );
    
    let partial_fill_handler = Arc::new(PartialFillHandler::new(execution_engine.clone()));
    let pf_handler_clone = partial_fill_handler.clone();
    tokio::spawn(async move {
        pf_handler_clone.start_monitoring().await;
    });
    
    let market_discovery = Arc::new(MarketDiscovery::new(config.clone()));

    // Channel for market windows
    let (market_tx, mut market_rx) = mpsc::channel::<MarketWindow>(4);
    
    // Spawn market discovery
    let discovery_handle = tokio::spawn({
        let discovery = market_discovery.clone();
        async move {
            if let Err(e) = discovery.run(market_tx).await {
                error!("Market discovery error: {}", e);
            }
        }
    });

    // Main arbitrage loop
    let semaphore = Arc::new(Semaphore::new(config.max_concurrent_arbs));
    
    loop {
        tokio::select! {
            Some(window) = market_rx.recv() => {
                gauge!("active_markets", window.markets.len() as f64);
                
                let permit = match semaphore.clone().acquire_owned().await {
                    Ok(p) => p,
                    Err(e) => {
                        error!("Semaphore error: {}", e);
                        continue;
                    }
                };
                
                let engine = execution_engine.clone();
                let tracker = position_tracker.clone();
                let pfh = partial_fill_handler.clone();
                let cfg = config.clone();
                let breaker = circuit_breaker.clone();
                
                tokio::spawn(async move {
                    let _permit = permit;
                    if let Err(e) = run_arbitrage_cycle(
                        window, engine, tracker, pfh, cfg, breaker
                    ).await {
                        error!("Arbitrage cycle error: {}", e);
                        counter!("arb_cycle_errors", 1);
                    }
                });
            }
            
            _ = tokio::signal::ctrl_c() => {
                info!("Shutdown signal received");
                break;
            }
        }
    }

    discovery_handle.abort();
    info!("Shutdown complete");
    Ok(())
}

async fn run_arbitrage_cycle(
    window: MarketWindow,
    engine: Arc<ExecutionEngine>,
    tracker: Arc<PositionTracker>,
    partial_handler: Arc<PartialFillHandler>,
    config: Arc<Config>,
    circuit_breaker: Arc<CircuitBreaker>,
) -> Result<()> {
    info!("Starting cycle for window ending at {}", window.window_end);
    
    let monitor = OrderBookMonitor::new(&window.markets).await?;
    let mut stream = monitor.subscribe().await?;
    
    let wind_down_time = (window.window_end - config.wind_down_before_end_secs as i64) * 1000;
    
    loop {
        tokio::select! {
            Some(update) = stream.next() => {
                let start = Instant::now();
                
                if let Some(opp) = detect_opportunity(&update, &config) {
                    histogram!("detection_latency_us", start.elapsed().as_micros() as f64);
                    
                    if !circuit_breaker.is_open() && tracker.can_execute(opp.yes_cost, opp.no_cost).await {
                        counter!("opportunities_found", 1);
                        
                        let exec_start = Instant::now();
                        match engine.execute(opp.clone()).await {
                            Ok(result) => {
                                histogram!("execution_latency_ms", exec_start.elapsed().as_millis() as f64);
                                
                                // Check for partial fills
                                if result.yes_filled != opp.size || result.no_filled != opp.size {
                                    warn!("Partial fill detected: YES={}, NO={}, expected={}", 
                                          result.yes_filled, result.no_filled, opp.size);
                                    
                                    if let Err(e) = partial_handler.handle_partial_fill(
                                        &opp.market_id,
                                        &format!("{}_yes", opp.market_id),
                                        &format!("{}_no", opp.market_id),
                                        result.yes_filled,
                                        result.no_filled,
                                        opp.yes_price,
                                        opp.no_price,
                                    ).await {
                                        error!("Partial fill handling failed: {}", e);
                                    }
                                } else {
                                    counter!("successful_arbs", 1);
                                    gauge!("last_profit", result.profit);
                                }
                                
                                circuit_breaker.record_success();
                            }
                            Err(e) => {
                                error!("Execution failed: {}", e);
                                circuit_breaker.record_failure();
                                counter!("execution_failures", 1);
                            }
                        }
                    } else {
                        if circuit_breaker.is_open() {
                            counter!("circuit_blocked", 1);
                        } else {
                            counter!("risk_blocked", 1);
                        }
                    }
                }
            }
            
            _ = sleep(Duration::from_secs(1)) => {
                let now = chrono::Utc::now().timestamp_millis();
                if now >= wind_down_time {
                    info!("Wind-down triggered");
                    if let Err(e) = engine.wind_down().await {
                        error!("Wind-down error: {}", e);
                    }
                    break;
                }
                
                if window.is_expired() {
                    break;
                }
            }
        }
    }
    
    Ok(())
}

#[inline(always)]
fn detect_opportunity(update: &BookUpdate, config: &Config) -> Option<ArbitrageOpportunity> {
    let yes_price = update.yes_best_ask?;
    let no_price = update.no_best_ask?;
    let total = yes_price + no_price;
    
    if total >= 10000 || (10000 - total) < config.min_profit_bps {
        return None;
    }
    
    let size = update.yes_size.min(update.no_size);
    if size < config.min_size {
        return None;
    }
    
    Some(ArbitrageOpportunity {
        market_id: update.market_id.clone(),
        yes_price,
        no_price,
        size,
        profit_bps: 10000 - total,
        yes_cost: (yes_price as u64 * size as u64) / 10000,
        no_cost: (no_price as u64 * size as u64) / 10000,
        yes_token_id: format!("{}_yes", update.market_id),
        no_token_id: format!("{}_no", update.market_id),
    })
}

async fn init_metrics(port: u16) -> Result<()> {
    let addr = std::net::SocketAddr::from(([0, 0, 0, 0], port));
    metrics_exporter_prometheus::PrometheusBuilder::new()
        .with_http_listener(addr)
        .install_recorder()?;
    info!("Metrics server listening on {}", addr);
    Ok(())
}
