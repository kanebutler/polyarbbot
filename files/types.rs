use rust_decimal::Decimal;

#[derive(Debug, Clone)]
pub struct ArbitrageOpportunity {
    pub market_id: String,
    pub yes_price: u32,      // Basis points (e.g., 4850 = $0.485)
    pub no_price: u32,
    pub size: u32,
    pub profit_bps: u32,
    pub yes_cost: u64,       // Micro-USDC
    pub no_cost: u64,
    pub yes_token_id: String,
    pub no_token_id: String,
}

#[derive(Debug)]
pub struct ExecutionResult {
    pub yes_filled: Decimal,
    pub no_filled: Decimal,
    pub profit: f64,
}
