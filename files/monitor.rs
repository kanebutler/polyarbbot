use futures::{Stream, StreamExt};
use std::pin::Pin;
use anyhow::Result;
use tokio::net::TcpStream;
use tokio_tungstenite::{connect_async, tungstenite::Message, MaybeTlsStream, WebSocketStream};
use std::time::Duration;
use tokio::time::timeout;
use tracing::{info, error, debug};
use std::collections::HashMap;

use super::MarketInfo;
use super::websocket::{MessageParser, WsMessage, Side};

pub struct BookUpdate {
    pub market_id: String,
    pub yes_best_ask: Option<u32>,
    pub no_best_ask: Option<u32>,
    pub yes_size: u32,
    pub no_size: u32,
}

pub struct OrderBookMonitor {
    markets: Vec<MarketInfo>,
    url: String,
}

impl OrderBookMonitor {
    pub async fn new(markets: &[MarketInfo]) -> Result<Self> {
        Ok(Self {
            markets: markets.to_vec(),
            url: "wss://clob.polymarket.com/ws".to_string(),
        })
    }

    pub async fn subscribe(&self) -> Result<Pin<Box<dyn Stream<Item = BookUpdate> + Send>>> {
        let (ws_stream, _) = connect_async(&self.url).await?;
        let (mut write, read) = ws_stream.split();
        
        // Subscribe to markets
        let token_ids: Vec<_> = self.markets.iter()
            .flat_map(|m| vec![m.yes_token.clone(), m.no_token.clone()])
            .collect();
            
        let subscribe_msg = serde_json::json!({
            "type": "subscribe",
            "markets": token_ids,
            "channels": ["orderbook"],
        });
        
        write.send(Message::Text(subscribe_msg.to_string())).await?;
        
        // Create mapping from token ID to market
        let mut token_to_market: HashMap<String, (String, bool)> = HashMap::new(); // token -> (market_id, is_yes)
        for market in &self.markets {
            token_to_market.insert(market.yes_token.clone(), (market.id.clone(), true));
            token_to_market.insert(market.no_token.clone(), (market.id.clone(), false));
        }
        
        let token_map = token_to_market.clone();
        
        let stream = read.filter_map(move |msg| {
            let map = token_map.clone();
            async move {
                match msg {
                    Ok(Message::Text(text)) => {
                        match MessageParser::parse(&text) {
                            Ok(WsMessage::OrderBookUpdate(update)) => {
                                if let Some((market_id, is_yes)) = map.get(&update.asset_id) {
                                    // Aggregate order book
                                    let mut asks: Vec<(u32, u32)> = update.changes.iter()
                                        .filter(|c| matches!(update.side, Side::Sell))
                                        .map(|c| {
                                            let price = (c.price * Decimal::from(10000)).to_u32().unwrap_or(0);
                                            let size = (c.size * Decimal::from(1)).to_u32().unwrap_or(0);
                                            (price, size)
                                        })
                                        .collect();
                                        
                                    asks.sort_by(|a, b| a.0.cmp(&b.0));
                                    
                                    let best_ask = asks.first().map(|(p, s)| (*p, *s));
                                    
                                    // Build partial update
                                    // Note: In production, maintain full order book state
                                    return Some(BookUpdate {
                                        market_id: market_id.clone(),
                                        yes_best_ask: if *is_yes { best_ask.map(|(p, _)| p) } else { None },
                                        no_best_ask: if !*is_yes { best_ask.map(|(p, _)| p) } else { None },
                                        yes_size: if *is_yes { best_ask.map(|(_, s)| s).unwrap_or(0) } else { 0 },
                                        no_size: if !*is_yes { best_ask.map(|(_, s)| s).unwrap_or(0) } else { 0 },
                                    });
                                }
                                None
                            }
                            Ok(WsMessage::Heartbeat) => {
                                debug!("Heartbeat received");
                                None
                            }
                            Err(e) => {
                                error!("Parse error: {}", e);
                                None
                            }
                            _ => None,
                        }
                    }
                    Err(e) => {
                        error!("WebSocket error: {}", e);
                        None
                    }
                    _ => None,
                }
            }
        });
        
        Ok(Box::pin(stream))
    }
}
