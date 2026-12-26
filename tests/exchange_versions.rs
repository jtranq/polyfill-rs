// Run with cargo test --test exchange_versions -- --ignored --nocapture
use polyfill_rs::client::public::GammaMarket;
use polyfill_rs::{ClientConfig, ClobClient, Exchange, OrderArgs, PolyfillError, Side};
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
        check_exchange(&client, &markets, exchange).await?;
    }
    Ok(())
}

async fn check_exchange(
    client: &ClobClient,
    markets: &[GammaMarket],
    exchange: Exchange,
) -> Result<(), Box<dyn std::error::Error>> {
    let candidates = markets.iter().filter(|m| {
        m.accepting_orders == Some(true)
            && m.enable_order_book == Some(true)
            && m.exchange().ok() == Some(exchange)
    });
    'market: for gamma in candidates.take(5) {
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
        }
        for id in ids {
            // A market can lose its books before Gamma stops advertising it.
            let book = match trader.get_order_book(id).await {
                Err(PolyfillError::Api {
                    status: 404,
                    message,
                    ..
                }) if message.contains("No orderbook exists") => {
                    eprintln!("No book for {condition} on {exchange:?}. Trying another market.");
                    continue 'market;
                },
                result => result?,
            };
            assert_eq!(book.market, condition);
            assert_eq!(&book.asset_id, id);
            let args = OrderArgs::new(id, dec!(0.5), dec!(10), Side::BUY);
            let signed = trader.create_order(&args, None).await?;
            assert_eq!(&signed.token_id, id);
        }
        println!("{condition} matched both {exchange:?} outcomes");
        return Ok(());
    }
    Err(format!("No {exchange:?} market with both books in sample").into())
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

#[tokio::test]
#[ignore = "reads public Gamma listings"]
async fn live_gamma_discovery() -> Result<(), Box<dyn std::error::Error>> {
    use polyfill_rs::client::gamma::{EventFilters, MarketFilters};
    let client = ClobClient::new(polyfill_rs::DEFAULT_BASE_URL);
    let gamma = client.gamma();
    let filter = MarketFilters {
        limit: Some(5),
        closed: Some(false),
        order: Some("volume24hr"),
        ascending: Some(false),
        ..Default::default()
    };
    let first = gamma.markets(&filter, None).await?;
    let cursor = first
        .next_cursor
        .as_deref()
        .ok_or("No market continuation")?;
    let next = gamma.markets(&filter, Some(cursor)).await?;
    assert!(!next.markets.is_empty());
    let market = first.markets.first().ok_or("No markets")?;
    assert_eq!(gamma.market(market.id.parse()?).await?.id, market.id);
    assert_eq!(
        gamma
            .market_by_slug(market.slug.as_deref().ok_or("No slug")?)
            .await?
            .id,
        market.id
    );
    let events = gamma
        .events(
            &EventFilters {
                closed: Some(false),
                limit: Some(3),
                ..Default::default()
            },
            None,
        )
        .await?;
    let event = events.events.first().ok_or("No events")?;
    assert_eq!(gamma.event(event.id.parse()?).await?.id, event.id);
    assert_eq!(
        gamma
            .event_by_slug(event.slug.as_deref().ok_or("No slug")?)
            .await?
            .id,
        event.id
    );
    assert!(!gamma.tags(3, 0).await?.is_empty());
    assert!(!gamma.series(3, 0).await?.is_empty());
    assert!(!gamma.sports().await?.is_empty());
    assert!(!gamma.teams(None, 3, 0).await?.is_empty());
    Ok(())
}

#[cfg(feature = "direct-orders")]
#[tokio::test]
#[ignore = "reads the public CLOB clock over a dedicated TLS connection"]
async fn dedicated_connection_reads_server_time_twice() -> Result<(), Box<dyn std::error::Error>> {
    let client = ClobClient::new(polyfill_rs::DEFAULT_BASE_URL);
    let mut socket = client
        .open_order_connection(std::time::Duration::from_secs(10))
        .await?;
    for _ in 0..2 {
        assert!(socket.ping().await? > 1_600_000_000);
    }
    Ok(())
}
