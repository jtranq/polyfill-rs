use super::*;
use mockito::{Matcher, Server};
use rust_decimal_macros::dec;
use serde_json::json;

fn account(url: &str) -> ClobClient {
    ClobClient::from_config(ClientConfig {
        base_url: url.into(),
        private_key: Some("11".repeat(32)),
        signature_type: Some(2),
        api_credentials: Some(ApiCreds {
            api_key: "account-key".into(),
            secret: "dGVzdA==".into(),
            passphrase: "test".into(),
        }),
        ..Default::default()
    })
    .unwrap()
}

fn one(row: Value) -> String {
    json!({"data":[row],"limit":100,"count":1,"next_cursor":"LTE="}).to_string()
}

#[tokio::test]
async fn public_rewards_handle_both_config_shapes_and_encoded_cursors() {
    let mut server = Server::new_async().await;
    let c = account(&server.url());
    let id = format!("0x{}", "ab".repeat(32));
    let mut row = json!({
        "condition_id":id, "rewards_max_spread":2.5, "rewards_min_size":200, "native_daily_rate":0.5,
        "rewards_config":[{"id":0,"asset_address":"asset","start_date":"2026-12-01",
            "end_date":"2500-12-31","rate_per_day":0.5,"total_rewards":"0"}]
    });
    let current = server
        .mock("GET", "/rewards/markets/current?next_cursor=A%2BB%2F%3D")
        .match_header("poly_api_key", Matcher::Missing)
        .with_body(one(row.clone()))
        .create_async()
        .await;
    row["rewards_config"][0]["id"] = json!("123");
    row["tokens"] = json!([{"token_id":"23","price":0.625,"outcome":"Yes"}]);
    let market = server
        .mock("GET", format!("/rewards/markets/{id}").as_str())
        .match_header("poly_signature", Matcher::Missing)
        .with_body(one(row))
        .create_async()
        .await;
    let page = c.current_rewards(Some("A+B/=")).await.unwrap();
    assert_eq!(page.next_cursor, "LTE=");
    assert_eq!(page.data[0].rewards_config[0].rate_per_day, dec!(0.5));
    let single = c.raw_rewards_for_market(&id, None).await.unwrap();
    assert_eq!(single.data[0].tokens[0].price, dec!(0.625));
    assert_eq!(single.data[0].rewards_config[0].id, Some(123));
    assert!(c.raw_rewards_for_market("../user", None).await.is_err());
    current.assert_async().await;
    market.assert_async().await;
}

#[tokio::test]
async fn earnings_use_account_signature_type_and_preserve_the_asset_breakdown() {
    let mut server = Server::new_async().await;
    let c = account(&server.url());
    let day = NaiveDate::from_ymd_opt(2026, 12, 1).unwrap();
    let mut row = json!({"date":"2026-12-01T00:00:00Z","condition_id":"condition","asset_address":"asset",
        "maker_address":"maker","earnings":"1.000001","asset_rate":1});
    let daily = server
        .mock(
            "GET",
            "/rewards/user?signature_type=2&date=2026-12-01&next_cursor=Mg%3D%3D",
        )
        .match_header("poly_api_key", "account-key")
        .match_header("poly_signature", Matcher::Any)
        .with_body(one(row.clone()))
        .create_async()
        .await;
    row.as_object_mut().unwrap().remove("condition_id");
    row["native_earnings"] = json!("0.8");
    row["sponsored_earnings"] = json!("0.200001");
    let total = server
        .mock(
            "GET",
            "/rewards/user/total?signature_type=2&date=2026-12-01",
        )
        .match_header("poly_api_key", "account-key")
        .with_body(json!([row]).to_string())
        .create_async()
        .await;
    let markets = server
        .mock(
            "GET",
            "/rewards/user/markets?signature_type=2&date=2026-12-01&no_competition=true&q=a%26b",
        )
        .match_header("poly_api_key", "account-key")
        .with_body(one(
            json!({"condition_id":"condition","rewards_max_spread":5,
            "rewards_min_size":10,"earning_percentage":25.5,"maker_address":"maker",
            "earnings":[{"asset_address":"asset","earnings":0.025}]}),
        ))
        .create_async()
        .await;
    let share = server
        .mock("GET", "/rewards/user/percentages?signature_type=2")
        .match_header("poly_api_key", "account-key")
        .with_body(r#"{"condition":25.5}"#)
        .create_async()
        .await;
    let rows = c
        .earnings_for_user_for_day(day, Some("Mg=="))
        .await
        .unwrap();
    assert_eq!(rows.data[0].asset.earnings, dec!(1.000001));
    let totals = c.total_earnings_for_user_for_day(day).await.unwrap();
    assert_eq!(totals[0].asset.sponsored_earnings, Some(dec!(0.200001)));
    let filters = RewardFilters {
        no_competition: Some(true),
        q: Some("a&b"),
        ..Default::default()
    };
    let rows = c
        .user_earnings_and_markets_config(day, &filters, None)
        .await
        .unwrap();
    assert_eq!(rows.data[0].earnings[0].earnings, dec!(0.025));
    let percentages = c.reward_percentages().await.unwrap();
    assert_eq!(
        percentages[&rows.data[0].market.condition_id],
        rows.data[0].earning_percentage
    );
    assert!(ClobClient::new(&server.url())
        .reward_percentages()
        .await
        .is_err());
    for m in [daily, total, markets, share] {
        m.assert_async().await;
    }
}

#[tokio::test]
async fn builder_key_operations_preserve_account_credentials_and_report_errors() {
    let mut server = Server::new_async().await;
    let c = account(&server.url());
    let create = server
        .mock("POST", BUILDER_KEY)
        .match_header("poly_api_key", "account-key")
        .with_body(r#"{"apiKey":"builder","secret":"c2VjcmV0","passphrase":"test"}"#)
        .create_async()
        .await;
    let list = server
        .mock("GET", BUILDER_KEY)
        .match_header("poly_api_key", "account-key")
        .with_body(r#"[{"key":"builder","createdAt":"2026-12-01T00:00:00Z","revokedAt":null}]"#)
        .create_async()
        .await;
    let revoke = server
        .mock("DELETE", BUILDER_KEY)
        .match_header("poly_api_key", "account-key")
        .with_status(204)
        .create_async()
        .await;
    let key = c.create_builder_api_key().await.unwrap();
    assert_eq!(c.builder_api_keys().await.unwrap()[0].key, key.api_key);
    c.revoke_builder_api_key().await.unwrap();
    for m in [create, list, revoke] {
        m.assert_async().await;
    }
    server.reset();
    let _failed = server
        .mock("DELETE", BUILDER_KEY)
        .with_status(403)
        .create_async()
        .await;
    assert!(c.revoke_builder_api_key().await.is_err());
}

#[tokio::test]
async fn builder_trades_require_a_code_and_use_public_filters() {
    let mut server = Server::new_async().await;
    let c = account(&server.url());
    let code = B256::repeat_byte(0xab);
    let url = format!(
        "/builder/trades?builder_code={code:#x}&asset_id=42&after=123&next_cursor=Mg%3D%3D"
    );
    let trades = server.mock("GET",url.as_str()).match_header("poly_api_key",Matcher::Missing)
        .with_body(one(json!({"id":"trade","tradeType":"MAKER","takerOrderHash":"hash","builder":"",
        "market":"market","assetId":"42","side":"BUY","size":"5","sizeUsdc":"2.45","price":"0.49",
        "status":"TRADE_STATUS_CONFIRMED","outcome":"Yes","outcomeIndex":0,"owner":"owner","maker":"maker",
        "transactionHash":"hash","matchTime":"1791660303","bucketIndex":0,"fee":"0","feeUsdc":"0",
        "builderFee":"0.001","builderCode":format!("{code:#x}"),"createdAt":"2026-10-10T19:25:03.224327Z"})))
        .create_async().await;
    let filters = BuilderTradeFilters {
        asset_id: Some("42"),
        after: Some(123),
        ..Default::default()
    };
    assert!(c.builder_trades(B256::ZERO, &filters, None).await.is_err());
    let page = c
        .builder_trades(code, &filters, Some("Mg=="))
        .await
        .unwrap();
    assert_eq!(page.data[0].builder_fee, Some(dec!(0.001)));
    assert_eq!(page.data[0].match_time, 1791660303);
    trades.assert_async().await;
}
