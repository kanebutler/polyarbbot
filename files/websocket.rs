use serde::{Deserialize, Serialize};
use serde_json::Value;
use anyhow::{Result, anyhow};
use rust_decimal::Decimal;
use std::collections::HashMap;

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "event_type", rename_all = "snake_case")]
pub enum WsMessage {
    OrderBookUpdate(OrderBookUpdate),
    Trade(TradeUpdate),
    Heartbeat,
    Error { message: String },
}

#[derive(Debug, Clone, Deserialize)]
pub struct OrderBookUpdate {
    pub market: String,
    pub asset_id: String,
    #[serde(rename = "type")]
    pub side: Side,
    pub changes: Vec<PriceLevel>,
    pub timestamp: u64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Side {
    Buy,
    Sell,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PriceLevel {
    pub price: Decimal,
    pub size: Decimal,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TradeUpdate {
    pub market: String,
    pub asset_id: String,
    pub side: Side,
    pub size: Decimal,
    pub price: Decimal,
    pub timestamp: u64,
}

pub struct MessageParser;

impl MessageParser {
    pub fn parse(message: &str) -> Result<WsMessage> {
        let value: Value = serde_json::from_str(message)?;
        
        let event_type = value.get("event_type")
            .and_then(|v| v.as_str())
            .ok_or_else(|| anyhow!("Missing event_type"))?;
            
        match event_type {
            "order_book_update" => {
                let update: OrderBookUpdate = serde_json::from_value(value)?;
                Ok(WsMessage::OrderBookUpdate(update))
            }
            "trade" => {
                let trade: TradeUpdate = serde_json::from_value(value)?;
                Ok(WsMessage::Trade(trade))
            }
            "heartbeat" => Ok(WsMessage::Heartbeat),
            "error" => {
                let msg = value.get("message")
                    .and_then(|v| v.as_str())
                    .unwrap_or("Unknown error");
                Ok(WsMessage::Error { message: msg.to_string() })
            }
            _ => Err(anyhow!("Unknown event_type: {}", event_type)),
        }
    }
}
