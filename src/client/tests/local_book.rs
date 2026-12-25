use super::*;
use crate::types::{BookUpdate, MarketOrderArgs};
use crate::OrderBookManager;
use rust_decimal_macros::dec;
use std::time::Duration;

const AGE: Duration = Duration::from_secs(5);

pub(super) fn snapshot() -> BookUpdate {
    let mut value = market_order_book();
    value["timestamp"] = json!(chrono::Utc::now().timestamp_millis());
    value["epoch"] = json!("one");
    value["seq"] = json!(3);
    serde_json::from_value(value).unwrap()
}

#[tokio::test]
async fn one_preparation_covers_full_depth_buys_sells_and_partial_fills() {
    let mut server = Server::new_async().await;
    let client = create_test_client_with_l2_auth(&server.url());
    let mut market = market_order_book();
    market["asks"] = json!([{"price":"0.55","size":"100"},{"price":"0.50","size":"1"}]);
    market["bids"] = json!([{"price":"0.46","size":"100"},{"price":"0.48","size":"1"}]);
    let books = OrderBookManager::new(1);
    let mut update = snapshot();
    update.asks = serde_json::from_value(market["asks"].clone()).unwrap();
    update.bids = serde_json::from_value(market["bids"].clone()).unwrap();
    books.apply_book_update(&update).unwrap();
    // One for preparation and one for each of three reference orders.
    let book = server
        .mock("GET", "/book?token_id=123")
        .expect(4)
        .with_body(market.to_string())
        .create_async()
        .await;
    let path = client.prepare_market_order_path("123").await.unwrap();
    for (side, amount, kind) in [
        (Side::BUY, dec!(20), OrderType::FOK),
        (Side::SELL, dec!(20), OrderType::FOK),
        (Side::SELL, dec!(110), OrderType::FAK),
    ] {
        let args = MarketOrderArgs::new("123", amount, side, kind);
        let rest = client.create_market_order(&args, None).await.unwrap();
        for _ in 0..3 {
            let local = client
                .create_market_order_from_book(&path, &books, &args, AGE)
                .await
                .unwrap();
            assert_eq!(local.maker_amount, rest.maker_amount);
            assert_eq!(local.taker_amount, rest.taker_amount);
            assert_eq!(local.side, rest.side);
        }
    }
    book.assert_async().await;
}

#[tokio::test]
async fn local_submissions_preserve_budget_and_use_only_post_after_warmup() {
    let mut server = Server::new_async().await;
    let client = create_test_client_with_l2_auth(&server.url()).with_fee_cache_ttl(AGE);
    let books = OrderBookManager::new(1);
    books.apply_book_update(&snapshot()).unwrap();
    let book = server
        .mock("GET", "/book?token_id=123")
        .with_body(market_order_book().to_string())
        .expect(1)
        .create_async()
        .await;
    let fees = server
        .mock("GET", "/clob-markets/condition-1")
        .with_body(r#"{"fd":{"r":"0.01","e":2}}"#)
        .expect(1)
        .create_async()
        .await;
    let code = format!("0x{}", "a".repeat(64));
    let builder = server
        .mock("GET", format!("/fees/builder-fees/{code}").as_str())
        .with_body(r#"{"builder_maker_fee_rate_bps":5,"builder_taker_fee_rate_bps":12}"#)
        .expect(1)
        .create_async()
        .await;
    let post = server.mock("POST","/order").match_body(Matcher::PartialJson(json!({
        "order":{"tokenId":"123","makerAmount":"24930000","takerAmount":"49860000"},
        "orderType":"FOK"
    }))).with_body(r#"{"success":true,"orderID":"1","status":"live","makingAmount":"1","takingAmount":"1"}"#)
        .expect(3).create_async().await;
    let path = client.prepare_market_order_path("123").await.unwrap();
    let mut args = MarketOrderArgs::new("123", dec!(25), Side::BUY, OrderType::FOK);
    args.user_usdc_balance = Some(dec!(25));
    args.builder_code = Some(code);
    for _ in 0..3 {
        client
            .create_and_post_market_order_from_book(&path, &books, &args, AGE)
            .await
            .unwrap();
    }
    args.user_usdc_balance = Some(dec!(0.5));
    assert!(client
        .create_and_post_market_order_from_book(&path, &books, &args, AGE)
        .await
        .is_err());
    for mock in [book, fees, builder, post] {
        mock.assert_async().await;
    }
}

#[tokio::test]
async fn invalid_rules_and_unsafe_books_fail_locally() {
    let mut server = Server::new_async().await;
    let client = create_test_client_with_l2_auth(&server.url());
    let book = server
        .mock("GET", "/book?token_id=123")
        .expect(1)
        .with_body(market_order_book().to_string())
        .create_async()
        .await;
    let post = server.mock("POST", "/order").expect(0).create_async().await;
    let path = client.prepare_market_order_path("123").await.unwrap();
    let args = MarketOrderArgs::new("123", dec!(20), Side::BUY, OrderType::FOK);
    let books = OrderBookManager::new(64);
    let mut update = snapshot();
    update.epoch = None;
    update.seq = None;
    books.apply_book_update(&update).unwrap();
    for case in [
        "unsequenced",
        "stale",
        "future",
        "crossed",
        "token",
        "type",
        "limit",
        "tick",
        "liquidity",
        "gap",
        "invalidated",
    ] {
        let mut order = args.clone();
        let mut update = snapshot();
        match case {
            "unsequenced" => {},
            "stale" => update.timestamp -= 60000,
            "future" => update.timestamp += 60000,
            "crossed" => update.bids[0].price = dec!(0.51),
            "token" => order.token_id = "456".into(),
            "type" => order.order_type = OrderType::GTC,
            "limit" => order.price_limit = Some(dec!(0.49)),
            "tick" => order.price_limit = Some(dec!(0.505)),
            "liquidity" => order.amount = dec!(51),
            "gap" => {
                let mut processor = crate::ws_hot_path::WsBookUpdateProcessor::new(1024);
                let mut change = br#"{"event_type":"price_change","timestamp":"1","price_changes":[{"asset_id":"123","price":"0.5","size":"1","side":"BUY","epoch":"one","seq":5}]}"#.to_vec();
                assert_eq!(
                    processor
                        .process_bytes(&mut change, &books)
                        .unwrap()
                        .resync_assets,
                    ["123"]
                );
            },
            "invalidated" => client.invalidate_order_metadata("123"),
            _ => unreachable!(),
        }
        if !matches!(case, "unsequenced" | "gap") {
            books.apply_book_update(&update).unwrap();
        }
        let err = client
            .create_and_post_market_order_from_book(&path, &books, &order, AGE)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                PolyfillError::Validation { .. } | PolyfillError::Order { .. }
            ),
            "{case}: {err}"
        );
    }
    book.assert_async().await;
    post.assert_async().await;
}

#[tokio::test]
async fn book_and_metadata_are_checked_again_after_waiting_for_fees() {
    let mut server = Server::new_async().await;
    let client = create_test_client_with_l2_auth(&server.url());
    let _book = server
        .mock("GET", "/book?token_id=123")
        .with_body(market_order_book().to_string())
        .create_async()
        .await;
    let fees = server
        .mock("GET", "/clob-markets/condition-1")
        .with_body("{}")
        .expect(2)
        .create_async()
        .await;
    let path = client.prepare_market_order_path("123").await.unwrap();
    let mut args = MarketOrderArgs::new("123", dec!(20), Side::BUY, OrderType::FOK);
    args.user_usdc_balance = Some(dec!(20));
    let books = OrderBookManager::new(8);
    books.apply_book_update(&snapshot()).unwrap();
    for change_book in [true, false] {
        let mut order = Box::pin(client.create_market_order_from_book(&path, &books, &args, AGE));
        assert!(futures::poll!(&mut order).is_pending());
        if change_book {
            let mut update = snapshot();
            update.asks[0].price = dec!(0.6);
            update.seq = Some(4);
            books.apply_book_update(&update).unwrap();
        } else {
            client.invalidate_order_metadata("123");
        }
        assert!(matches!(order.await, Err(PolyfillError::Validation { .. })));
    }
    fees.assert_async().await;
}

#[tokio::test]
async fn bulk_books_invalidate_prepared_paths_when_the_minimum_size_changes() {
    let mut server = Server::new_async().await;
    let client = create_test_client_with_l2_auth(&server.url());
    let book = server
        .mock("GET", "/book?token_id=123")
        .with_body(market_order_book().to_string())
        .expect(1)
        .create_async()
        .await;
    let path = client.prepare_market_order_path("123").await.unwrap();
    let books = OrderBookManager::new(1);
    books.apply_book_update(&snapshot()).unwrap();
    let args = MarketOrderArgs::new("123", dec!(20), Side::SELL, OrderType::FOK);
    client
        .create_market_order_from_book(&path, &books, &args, AGE)
        .await
        .unwrap();

    let mut changed = market_order_book();
    changed["min_order_size"] = json!("1000");
    let bulk = server
        .mock("POST", "/books")
        .match_body(Matcher::Json(json!([{"token_id":"123"}])))
        .with_body(json!([changed]).to_string())
        .create_async()
        .await;
    client.get_order_books(&["123".into()]).await.unwrap();

    let result = client
        .create_market_order_from_book(&path, &books, &args, AGE)
        .await;
    assert!(
        matches!(result, Err(PolyfillError::Validation { .. })),
        "The old path must stop signing after /books changes the minimum"
    );
    book.assert_async().await;
    bulk.assert_async().await;
}

#[tokio::test]
async fn refreshing_market_rules_replaces_the_previous_path_in_one_read() {
    let mut server = Server::new_async().await;
    let client = create_test_client_with_l2_auth(&server.url());
    let original = server
        .mock("GET", "/book?token_id=123")
        .with_body(market_order_book().to_string())
        .create_async()
        .await;
    let old = client.prepare_market_order_path("123").await.unwrap();
    original.assert_async().await;
    original.remove_async().await;

    let mut changed = market_order_book();
    changed["min_order_size"] = json!("10");
    let updated = server
        .mock("GET", "/book?token_id=123")
        .with_body(changed.to_string())
        .expect(1)
        .create_async()
        .await;
    let new = client.prepare_market_order_path("123").await.unwrap();
    let books = OrderBookManager::new(1);
    books.apply_book_update(&snapshot()).unwrap();
    let args = MarketOrderArgs::new("123", dec!(20), Side::SELL, OrderType::FOK);
    assert!(matches!(
        client
            .create_market_order_from_book(&old, &books, &args, AGE)
            .await,
        Err(PolyfillError::Validation { .. })
    ));
    client
        .create_market_order_from_book(&new, &books, &args, AGE)
        .await
        .unwrap();
    updated.assert_async().await;
}

#[tokio::test]
async fn share_buys_walk_shares_on_both_books_and_preserve_the_fill_policy() {
    let mut server = Server::new_async().await;
    let client = create_test_client_with_l2_auth(&server.url());
    let mut market = market_order_book();
    market["asks"] = json!([{"price":"0.60","size":"3"},{"price":"0.50","size":"5"}]);
    let books = OrderBookManager::new(1);
    let mut update = snapshot();
    update.asks = serde_json::from_value(market["asks"].clone()).unwrap();
    books.apply_book_update(&update).unwrap();
    let book = server
        .mock("GET", "/book?token_id=123")
        .with_body(market.to_string())
        .expect(2)
        .create_async()
        .await;
    let path = client.prepare_market_order_path("123").await.unwrap();
    let mut args = MarketOrderArgs::new("123", dec!(5), Side::BUY, OrderType::FOK);
    let rest = client
        .create_market_order(args.in_shares(), None)
        .await
        .unwrap();
    assert_eq!(
        (rest.maker_amount.as_str(), rest.taker_amount.as_str()),
        ("2500000", "5000000")
    );
    args.amount = dec!(6);
    let live = client
        .create_market_order_from_book(&path, &books, args.in_shares(), AGE)
        .await
        .unwrap();
    assert_eq!(
        (live.maker_amount.as_str(), live.taker_amount.as_str()),
        ("3600000", "6000000")
    );
    args.amount = dec!(10);
    assert!(client
        .create_market_order_from_book(&path, &books, args.in_shares(), AGE)
        .await
        .is_err());
    args.order_type = OrderType::FAK;
    let post = server
        .mock("POST", "/order")
        .match_body(Matcher::PartialJson(json!({
            "order":{"makerAmount":"6000000","takerAmount":"10000000"},"orderType":"FAK"
        })))
        .with_body(r#"{"success":true,"orderID":"1","status":"live","makingAmount":"1","takingAmount":"1"}"#)
        .create_async()
        .await;
    client
        .create_and_post_market_order_from_book(&path, &books, args.in_shares(), AGE)
        .await
        .unwrap();
    book.assert_async().await;
    post.assert_async().await;
}

#[tokio::test]
async fn explicit_price_uses_only_prepared_rules_and_obeys_bounds() {
    let mut server = Server::new_async().await;
    let client = create_test_client_with_l2_auth(&server.url()).for_exchange(crate::Exchange::V3);
    let book = server
        .mock("GET", "/book?token_id=123")
        .expect(1)
        .with_body(market_order_book().to_string())
        .create_async()
        .await;
    let path = client.prepare_market_order_path("123").await.unwrap();
    let mut args = MarketOrderArgs::new("123", dec!(10), Side::BUY, OrderType::FOK);
    args.price_limit = Some(dec!(0.55));
    let price = dec!(0.50);
    let order = client
        .create_market_order_at_price(&path, &args, price)
        .await
        .unwrap();
    assert_eq!(order.taker_amount, "20000000");
    let post = server
        .mock("POST", "/order")
        .match_body(Matcher::PartialJson(json!({
            "order":{"makerAmount":"5000000","takerAmount":"10000000"},"orderType":"FOK"
        })))
        .with_body(r#"{"success":true,"orderID":"1","status":"live","makingAmount":"1","takingAmount":"1"}"#)
        .create_async()
        .await;
    client
        .create_and_post_market_order_at_price(&path, args.in_shares(), price)
        .await
        .unwrap();
    for p in [dec!(0.501), dec!(0.56)] {
        assert!(client
            .create_market_order_at_price(&path, args.in_shares(), p)
            .await
            .is_err());
    }
    for n in [dec!(0.9), dec!(1.001), dec!(-1)] {
        args.amount = n;
        assert!(client
            .create_market_order_at_price(&path, args.in_shares(), price)
            .await
            .is_err());
    }
    args.amount = dec!(5);
    args.user_usdc_balance = Some(dec!(1));
    assert!(client
        .create_market_order_at_price(&path, args.in_shares(), price)
        .await
        .is_err());
    args.user_usdc_balance = None;
    client.invalidate_order_metadata("123");
    assert!(client
        .create_market_order_at_price(&path, args.in_shares(), price)
        .await
        .is_err());
    book.assert_async().await;
    post.assert_async().await;
}
