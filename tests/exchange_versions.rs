// Run with cargo test --test exchange_versions -- --ignored --nocapture
use polyfill_rs::{ClientConfig, ClobClient, Exchange, OrderArgs, Side};
use rust_decimal_macros::dec;

#[tokio::test]
#[ignore = "reads public Gamma and CLOB data and signs locally with a test key"]
async fn gamma_and_clob_agree_on_the_trading_ids() -> Result<(), Box<dyn std::error::Error>> {
    let client = ClobClient::from_config(ClientConfig {
        private_key: Some("22".repeat(32)),
        ..ClientConfig::default()
    })?;
    let markets = client.gamma_markets(100, 0).await?;
    for exchange in [Exchange::V2, Exchange::V3] {
        let gamma = markets
            .iter()
            .find(|m| {
                m.accepting_orders && m.enable_order_book && m.exchange().ok() == Some(exchange)
            })
            .ok_or_else(|| format!("No active {exchange:?} market in sample"))?;
        let ids = gamma.trading_ids()?;
        let condition = gamma
            .condition_id
            .as_deref()
            .ok_or("missing condition ID")?;
        let market = client.get_market(condition).await?;
        let compact = client.get_clob_market_info(condition).await?;
        assert_eq!(market.exchange()?, exchange);
        assert_eq!(compact.exchange()?, exchange);
        assert_eq!(market.tokens.len(), ids.len());
        assert_eq!(compact.t.len(), ids.len());
        let trader = client.for_exchange(market.exchange()?);
        for (i, id) in ids.iter().enumerate() {
            assert_eq!(&market.tokens[i].token_id, id);
            assert_eq!(&compact.t[i].t, id);
            let book = trader.get_order_book(id).await?;
            assert_eq!(book.market, condition);
            assert_eq!(&book.asset_id, id);
            let args = OrderArgs::new(id, dec!(0.5), dec!(10), Side::BUY);
            let signed = trader.create_order(&args, None).await?;
            assert_eq!(&signed.token_id, id);
        }
        println!("{condition} matched both {exchange:?} outcomes");
    }
    Ok(())
}

#[tokio::test]
#[ignore = "public Gamma and Data API requests"]
async fn live_public_endpoints() -> Result<(), Box<dyn std::error::Error>> {
    let c = ClobClient::new(polyfill_rs::DEFAULT_BASE_URL);
    let rows = c.gamma_markets(100, 0).await?;
    assert!(!rows.is_empty());
    let results = c.search_events("bitcoin", 1, 2).await?;
    assert!(!results.events.is_empty());
    // An empty wallet tests pagination but misses changes to the actual position fields.
    // Sample public trades instead of hard-coding a user's wallet in the repository.
    let trades: serde_json::Value = c
        .http_client
        .get("https://data-api.polymarket.com/v2/trades?limit=5")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    for row in trades["data"].as_array().ok_or("Missing public trades")? {
        let Some(wallet) = row["proxy_wallet"].as_str() else {
            continue;
        };
        let page = c.get_positions(wallet, 5, None).await?;
        if !page.data.is_empty() {
            for position in page.data {
                let _exchange = position.exchange()?;
                assert!(!position.token_id.is_empty());
            }
            return Ok(());
        }
    }
    Err("No open positions in recent public trade sample".into())
}
