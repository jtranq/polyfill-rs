use super::*;
use crate::auth::{sign_order_message_with_domain, SignedOrderMessage};
use crate::types::MarketOrderArgs;
use crate::{Exchange, OrderArgs, OrderBookManager};
use alloy_primitives::U256;
use rust_decimal_macros::dec;
use std::time::Duration;

/// Check which domain the client actually signed, including the random salt.
fn assert_signature(client: &ClobClient, order: &SignedOrderRequest, exchange: Exchange) {
    let message = SignedOrderMessage {
        salt: U256::from(order.salt),
        maker: order.maker.parse().unwrap(),
        signer: order.signer.parse().unwrap(),
        token_id: order.token_id.parse().unwrap(),
        maker_amount: order.maker_amount.parse().unwrap(),
        taker_amount: order.taker_amount.parse().unwrap(),
        side: match order.side.as_str() {
            "BUY" => Side::BUY as u8,
            "SELL" => Side::SELL as u8,
            _ => panic!("unexpected side"),
        },
        signature_type: order.signature_type,
        timestamp: order.timestamp.parse().unwrap(),
        metadata: order.metadata.parse().unwrap(),
        builder: order.builder.parse().unwrap(),
    };
    let domain = exchange.domain(137, Some(true)).unwrap();
    let crate::auth::ClientSigner::Local(signer) = client.signer.as_ref().unwrap() else {
        unreachable!()
    };
    assert_eq!(
        order.signature,
        sign_order_message_with_domain(signer, message, &domain).unwrap()
    );
}

#[tokio::test]
async fn market_version_selects_the_exchange_without_per_order_lookups() {
    let mut server = Server::new_async().await;
    let client = create_test_client_with_l2_auth(&server.url())
        .with_order_metadata_ttl(Duration::from_secs(60));
    let info = server
        .mock("GET", "/clob-markets/condition-1")
        .with_body(r#"{"v":"v2","t":[{"t":"123","o":"YES"}]}"#)
        .expect(1)
        .create_async()
        .await;
    let tick = server
        .mock("GET", "/tick-size?token_id=123")
        .with_body(r#"{"minimum_tick_size":0.01}"#)
        .expect(1)
        .create_async()
        .await;
    let risk = server
        .mock("GET", "/neg-risk?token_id=123")
        .with_body(r#"{"neg_risk":true}"#)
        .expect(0)
        .create_async()
        .await;
    let post = server
        .mock("POST", "/order")
        .match_body(Matcher::PartialJson(json!({
            "order": {"tokenId": "123", "makerAmount": "5000000", "takerAmount": "10000000"},
            "orderType": "GTC"
        })))
        .with_body(
            r#"{"success":true,"orderID":"1","status":"live","makingAmount":"","takingAmount":""}"#,
        )
        .expect(1)
        .create_async()
        .await;
    let market = client.get_clob_market_info("condition-1").await.unwrap();
    let trader = client.for_exchange(market.exchange().unwrap());
    let id = &market.t[0].t;
    let path = trader
        .prepare_order_path(id, None, None, None)
        .await
        .unwrap();
    let args = OrderArgs::new(id, dec!(0.5), dec!(10), Side::BUY);
    let limit = trader.create_order(&args, None).await.unwrap();
    let prepared = path
        .create_limit_order(args.side, args.price, args.size, None)
        .unwrap();
    assert_signature(&trader, &limit, Exchange::V3);
    assert_signature(&trader, &prepared, Exchange::V3);
    assert!(matches!(
        client
            .create_and_post_prepared_order(&path, args.side, args.price, args.size, None, None)
            .await,
        Err(PolyfillError::Validation { .. })
    ));

    trader
        .create_and_post_prepared_order(&path, args.side, args.price, args.size, None, None)
        .await
        .unwrap();

    // The same numeric ID and tick can still be signed by the original V2 client.
    let opts = CreateOrderOptions {
        tick_size: None,
        neg_risk: Some(true),
    };
    let token = client.create_order(&args, Some(&opts)).await.unwrap();
    assert_signature(&client, &token, Exchange::V2);
    client.invalidate_order_metadata(id);
    assert!(path
        .create_limit_order(args.side, args.price, args.size, None)
        .is_err());
    for mock in [info, tick, risk, post] {
        mock.assert_async().await;
    }
}

#[tokio::test]
async fn position_market_orders_use_v3_even_on_negative_risk_books() {
    let mut server = Server::new_async().await;
    let client = create_test_client_with_l2_auth(&server.url());
    let trader = client.for_exchange(Exchange::V3);
    let book = server
        .mock("GET", "/book?token_id=123")
        .with_body(market_order_book().to_string())
        .expect(2)
        .create_async()
        .await;
    let books = OrderBookManager::new(1);
    books
        .apply_book_update(&super::local_book::snapshot())
        .unwrap();
    let path = trader.prepare_market_order_path("123").await.unwrap();
    let args = MarketOrderArgs::new("123", dec!(10), Side::SELL, OrderType::FAK);
    let rest = trader.create_market_order(&args, None).await.unwrap();
    let age = Duration::from_secs(5);
    let local = trader
        .create_market_order_from_book(&path, &books, &args, age)
        .await
        .unwrap();
    assert_signature(&trader, &rest, Exchange::V3);
    assert_signature(&trader, &local, Exchange::V3);
    assert!(client
        .create_market_order_from_book(&path, &books, &args, age)
        .await
        .is_err());
    book.assert_async().await;
}

#[test]
fn legacy_markets_use_tokens_and_unknown_versions_fail_closed() {
    assert_eq!(Exchange::from_market_version(None).unwrap(), Exchange::V2);
    assert_eq!(
        Exchange::from_market_version(Some("v1")).unwrap(),
        Exchange::V2
    );
    assert!(Exchange::from_market_version(Some("v3")).is_err());
}

#[test]
fn exchange_address_tracks_the_selected_contract_even_without_a_signer() {
    let v3 = "0xe3333700cA9d93003F00f0F71f8515005F6c00Aa";
    for (chain, standard, position) in [
        (
            137,
            Some("0xE111180000d2663C0091e4f400237545B87B996B"),
            Some(v3),
        ),
        (80002, None, Some(v3)),
        (1, None, None),
    ] {
        for private_key in [None, Some("22".repeat(32))] {
            let client = ClobClient::from_config(ClientConfig {
                chain,
                private_key,
                ..ClientConfig::default()
            })
            .unwrap();
            let trader = client.for_exchange(Exchange::V3);
            assert_eq!(
                trader.get_exchange_address().as_deref(),
                position,
                "chain {chain}"
            );
            assert_eq!(client.get_exchange_address().as_deref(), standard);
            assert_eq!(
                trader
                    .for_exchange(Exchange::V2)
                    .get_exchange_address()
                    .as_deref(),
                standard
            );
        }
    }
}

#[tokio::test]
async fn position_allowance_refresh_and_read_use_the_same_query() {
    use crate::{AssetType, BalanceAllowanceParams};

    let mut server = Server::new_async().await;
    let trader = create_test_client_with_l2_auth(&server.url()).for_exchange(Exchange::V3);
    let id = "616566372978807995173098787746679110717526467699816444108597419204266688512";
    let params = || BalanceAllowanceParams {
        asset_type: Some(AssetType::CONDITIONAL_V2),
        token_id: Some(id.to_owned()),
        signature_type: None,
    };
    let query = format!("asset_type=CONDITIONAL-V2&token_id={id}&signature_type=0");
    let update = server
        .mock("GET", "/balance-allowance/update")
        .match_query(query.as_str())
        .with_body("")
        .create_async()
        .await;
    let read = server
        .mock("GET", "/balance-allowance")
        .match_query(query.as_str())
        .with_body(
            r#"{"balance":"10","allowances":{"0xe3333700cA9d93003F00f0F71f8515005F6c00Aa":"10"}}"#,
        )
        .create_async()
        .await;

    let refreshed = trader
        .update_balance_allowance(Some(params()))
        .await
        .unwrap();
    assert!(refreshed.is_null());
    let balance = trader.get_balance_allowance(Some(params())).await.unwrap();
    assert_eq!(
        balance["allowances"][trader.get_exchange_address().unwrap()],
        "10"
    );
    update.assert_async().await;
    read.assert_async().await;
}

#[tokio::test]
async fn token_allowance_refresh_preserves_json_responses() {
    let mut server = Server::new_async().await;
    let client = create_test_client_with_l2_auth(&server.url());
    let update = server
        .mock("GET", "/balance-allowance/update")
        .match_query("asset_type=CONDITIONAL&token_id=123&signature_type=2")
        .with_body(r#"{"success":true}"#)
        .create_async()
        .await;
    let params = crate::BalanceAllowanceParams {
        asset_type: Some(crate::AssetType::CONDITIONAL),
        token_id: Some("123".into()),
        signature_type: Some(2),
    };
    let result = client.update_balance_allowance(Some(params)).await.unwrap();
    assert_eq!(result, json!({"success":true}));
    update.assert_async().await;
}
