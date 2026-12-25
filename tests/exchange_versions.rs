// Run with cargo test --test exchange_versions -- --ignored --nocapture
use polyfill_rs::{ClientConfig, ClobClient, Exchange, OrderArgs, Side};
use rust_decimal_macros::dec;
use serde_json::Value;

#[tokio::test]
#[ignore = "reads public Gamma and CLOB data and signs locally with a test key"]
async fn gamma_and_clob_agree_on_the_trading_ids() -> Result<(), Box<dyn std::error::Error>> {
    let client = ClobClient::from_config(ClientConfig {
        private_key: Some("22".repeat(32)),
        ..ClientConfig::default()
    })?;
    let markets: Vec<Value> = client
        .http_client
        .get("https://gamma-api.polymarket.com/markets")
        .query(&[
            ("active", "true"),
            ("closed", "false"),
            ("order", "volume24hr"),
            ("ascending", "false"),
            ("limit", "100"),
        ])
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;

    for (version, exchange) in [("v1", Exchange::V2), ("v2", Exchange::V3)] {
        let gamma = markets
            .iter()
            .find(|m| {
                m["version"] == version
                    && m["acceptingOrders"] == true
                    && m["enableOrderBook"] == true
            })
            .ok_or_else(|| format!("No active {version} market in sample"))?;
        let ids: [String; 2] = match exchange {
            Exchange::V2 => {
                serde_json::from_str(gamma["clobTokenIds"].as_str().ok_or("missing token IDs")?)?
            },
            Exchange::V3 => serde_json::from_value(gamma["positionIds"].clone())?,
        };
        let condition = gamma["conditionId"]
            .as_str()
            .ok_or("missing condition ID")?;
        let market = client.get_market(condition).await?;
        let compact = client.get_clob_market_info(condition).await?;
        assert_eq!(market.exchange()?, exchange);
        assert_eq!(compact.exchange()?, exchange);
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
