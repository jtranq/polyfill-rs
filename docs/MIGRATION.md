# Moving from Polymarket’s Rust SDK

This guide uses `polymarket_client_sdk_v2` 0.10.0 as the reference. Start with public reads. Compare the market, outcome IDs, price and size against your existing client before changing who submits orders. Keep a single writer for each strategy.

## Read a market and sign locally

Add `polyfill-rs` and Tokio as shown in the [quick start](../README.md#quick-start). Use `rust_decimal = "1"` for prices and sizes. The following example needs a real market condition ID. It uses a disposable test key and makes public reads only.

```rust
use polyfill_rs::{ClientConfig, ClobClient, Side};
use rust_decimal::Decimal;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let condition = std::env::var("CONDITION_ID")?;
    let client = ClobClient::from_config(ClientConfig {
        private_key: Some("22".repeat(32)), // Public test key. Never fund it.
        ..ClientConfig::default()
    })?;
    let market = client.get_market(&condition).await?;
    let trader = client.for_exchange(market.exchange()?);
    let outcome = market.tokens.first().ok_or("No outcomes")?;
    let path = trader.prepare_order_path(&outcome.token_id, None, None, None).await?;
    let signed = path.create_limit_order(
        Side::BUY, Decimal::new(50, 2), Decimal::from(10), None,
    )?;
    println!("{} -> {}", signed.maker_amount, signed.taker_amount);
    Ok(())
}
```

A condition ID selects a market. An order needs the decimal asset ID of a single outcome. Gamma `v1` uses Exchange V2 token IDs and Gamma `v2` uses Exchange V3 position IDs. Both go in `token_id`. Select the exchange before preparing a path. Do not reuse paths across exchanges or signing accounts.

## Match the operations

| SDK 0.10.0 | polyfill-rs |
| --- | --- |
| `market(condition_id)` | `get_market(condition_id)` |
| `order_book(&request)` | `get_order_book(token_id)` |
| `limit_order().build()` then `sign()` | `create_order(&args, options)` or `path.create_limit_order(...)` |
| `market_order().build()` then `sign()` | `create_market_order(...)` or `create_market_order_from_book(...)` |
| `post_order(order)` | `post_order(order, options)` |
| `post_orders(orders)` | `post_orders(Vec<(SignedOrderRequest, PostOrderOptions)>)` |
| `orders(...)` and `trades(...)` | `get_orders(...)` and `get_trades(...)` fetch all pages |
| `cancel_order(id)` and `cancel_all_orders()` | `cancel(id)` and `cancel_all()` |

For a remote signer, leave `config.private_key` unset and use `ClobClient::from_signer(config, signer)?` with an Alloy `Signer`. The signer receives an EIP-712 digest for authentication and orders. Keep the usual API credentials for authenticated REST requests. On prepared paths use `create_limit_order_async` or `create_market_order_async`. The synchronous methods require a local key.

For authenticated trading, supply your own key and existing L2 credentials through `ClientConfig`. Match the original chain, funder and signature type. Limit size is shares. Market buys take a collateral budget and market sells take shares. Preserve the order type and execution flags when posting. A signed market order needs its original `FOK` or `FAK` policy. Use `create_and_post_market_order` to carry it through automatically.

## Check an upgrade from 0.7.0

The following notes cover the changes in [#112](https://github.com/jtranq/polyfill-rs/pull/112), [#113](https://github.com/jtranq/polyfill-rs/pull/113) and [#115](https://github.com/jtranq/polyfill-rs/pull/115). Check that your selected revision includes the features you use.

**Discovery and history.** Use `search_events(query, page, limit)` or `gamma_markets(limit, offset)`. Read the selected market’s `exchange()` and pair `outcomes` with `trading_ids()?` in order. Inspect trading flags before using a search result. For open positions call `get_positions(wallet, limit, cursor)` with the holding wallet. Pass `pagination.next_cursor` to fetch more pages.

Price history moved to the [Data API](https://docs.polymarket.com/api-reference/markets/get-a-tokens-price-history). Existing methods keep the `t` and `p` keys and take fidelity in minutes. `PricesHistoryInterval::OneMonth` replaces the misleading `OneMinute` spelling for `1m`. Use `price_history_page` for explicit bucket widths in seconds and individual point resolutions. If you proxy requests use `with_public_api_urls` to set the Gamma and Data API origins separately from the CLOB.

**Account recovery.** Call `client.reconnecting_account(after, config)` with a Unix timestamp in seconds before the earliest trade you need. Poll continuously with `futures::StreamExt::next`. It subscribes to the whole account. On `AccountEvent::Reconciled` replace your previous view. Replace orders and trades by ID on `Order` and `Trade`. Remove orders on `Closed`. Pause on `Retrying`, an error or the end of the stream. Wait for fresh account and market state before resuming.

One execution can fill several maker orders. Use `trade.matched_size(order_id)` for a known order. A settlement status update replaces the previous record for that trade. Check for failed settlements. The stream retains trades and closed order IDs for the session. Save your state and rotate the session with an overlapping checkpoint on long runs. See [user feed recovery](https://docs.polymarket.com/trading/realtime-order-updates).

**Rejected orders.** Handle `PolyfillError::TradingRestricted` in exhaustive matches. When constructing `TradeMessage` or `PostOrderResponse` literals, include the new fill and restriction fields. Check each batch result independently. A restart (`425`) can supply a retry delay. Use bounded backoff if absent and check the order is still wanted. A post-only restriction requires an eligible maker order. Trading-disabled responses leave cancellation availability uncertain. Never blindly replay after a timeout. Reconcile first. See [matching engine restarts](https://docs.polymarket.com/trading/matching-engine).
