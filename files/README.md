# Polymarket Arbitrage Bot

## Features

- **Sub-millisecond latency**: Lock-free architecture with atomic operations
- **Automatic partial fill recovery**: Intelligent hedging or exit strategies
- **WebSocket order book streaming**: Real-time L2 data with automatic reconnection
- **Concurrent nonce management**: Thread-safe transaction ordering
- **Circuit breaker**: Automatic trading halt on consecutive failures
- **Prometheus metrics**: Real-time monitoring and alerting

## Strategy

1. Buys both sides simultaneously
2. Merges positions to redeem $1.00 per complete set
3. Profit = $1.00 - (YES_price + NO_price) - fees

## Installation

```bash
# Clone repository
git clone https://github.com/yourusername/polymarket-arbitrage-bot.git
cd polymarket-arbitrage-bot

# Copy and configure environment
cp .env.example .env
# Edit .env with your credentials

# Build release binary
cargo build --release

# Run
./target/release/polymarket-arbitrage-bot
```

## Configuration

| Variable | Description | Default |
|---|---|---|
| POLYMARKET_PRIVATE_KEY | Your wallet private key | Required |
| MAX_ORDER_SIZE_USDC | Max per-trade size | 50.0 |
| MIN_PROFIT_BPS | Minimum profit in basis points | 50 (0.5%) |
| MAX_EXPOSURE_USDC | Maximum total exposure | 500.0 |

## Architecture

1. **Market Discovery**: Fetches active 5-minute markets via Gamma API
2. **Order Book Monitor**: WebSocket streams for L2 updates
3. **Arbitrage Engine**: Lock-free opportunity detection
4. **Execution Engine**: Batch order submission with nonce management
5. **Risk Manager**: Partial fill recovery and exposure tracking
6. **Merge Engine**: Periodic position redemption

## Safety Features

- Circuit breaker stops trading after 5 consecutive failures
- Partial fill handler automatically hedges or exits positions
- Maximum exposure limits prevent over-leverage
- Automatic wind-down before market expiration

## Disclaimer

This bot interacts with real money and markets. Use at your own risk. Test thoroughly with small amounts before scaling.
