use super::*;
use crate::TradeParams;
use futures::TryStreamExt;

fn trade() -> serde_json::Value {
    json!({
        "id":"abc","market":"m","asset_id":"42","status":"MINED","side":"BUY",
        "size":"5.001","price":"0.123456789012345678","match_time":"1711111111",
        "match_time_micro":"1711111111000007","last_update":1711111112,"fee_rate_bps":"",
        "err_msg":null, "trader_side":"TAKER","transaction_hash":"",
        "maker_orders":[{"order_id":"xyz","matched_amount":"2.3","asset_id":"42",
            "price":"0.4","side":"SELL","fee_rate_bps":"0"}]
    })
}

#[tokio::test]
async fn resume_typed_history_with_filters_and_exact_maker_amounts() {
    let mut s = Server::new_async().await;
    let page = s
        .mock("GET", "/data/trades")
        .match_header("poly_signature", Matcher::Any)
        .match_query(Matcher::AllOf(vec![
            Matcher::UrlEncoded("next_cursor".into(), "A+/=".into()),
            Matcher::UrlEncoded("maker_address".into(), "maker".into()),
            Matcher::UrlEncoded("after".into(), "42".into()),
        ]))
        .with_body(json!({"data":[trade()],"limit":100,"count":1,"next_cursor":"more"}).to_string())
        .create_async()
        .await;
    let c = create_test_client_with_l2_auth(&s.url());
    let params = TradeParams {
        id: None,
        maker_address: Some("maker".into()),
        market: None,
        asset_id: None,
        after: Some(42),
        before: None,
    };
    let response = c
        .get_trades_page(Some(&params), Some("A+/="))
        .await
        .unwrap();
    page.assert_async().await;
    assert_eq!((response.count, response.limit), (Some(1), Some(100)));
    assert_eq!(response.next_cursor, "more");
    let t = &response.data[0];
    assert_eq!(t.price.to_string(), "0.123456789012345678");
    assert_eq!(t.match_time_micro.as_deref(), Some("1711111111000007"));
    assert_eq!(t.match_time, Some(1711111111));
    assert_eq!(t.last_update, Some(1711111112));
    assert_eq!(t.fee_rate_bps, None);
    assert_eq!(t.maker_orders[0].matched_amount, Decimal::new(23, 1));
    assert_eq!(t.maker_orders[0].fee_rate_bps, Some(Decimal::ZERO));
}

#[tokio::test]
async fn lazy_trades_skip_empty_pages_and_stop_on_drop_or_error() {
    let mut s = Server::new_async().await;
    let c = create_test_client_with_l2_auth(&s.url());
    let mut fill = trade();
    fill["maker_orders"] = json!(null);
    let mut pages = Vec::new();
    for (cursor, data, next) in [("MA==", json!([]), "a"), ("a", json!([fill]), "b")] {
        pages.push(
            s.mock("GET", "/data/trades")
                .match_query(Matcher::UrlEncoded("next_cursor".into(), cursor.into()))
                .with_body(json!({"data":data,"next_cursor":next}).to_string())
                .expect(2)
                .create_async()
                .await,
        );
    }
    let last = s
        .mock("GET", "/data/trades")
        .match_query(Matcher::UrlEncoded("next_cursor".into(), "b".into()))
        .with_status(503)
        .expect(1)
        .create_async()
        .await;
    {
        let mut trades = Box::pin(c.stream_trades(None, None));
        assert!(trades
            .try_next()
            .await
            .unwrap()
            .unwrap()
            .maker_orders
            .is_empty());
    }
    assert!(c.get_trades_typed(None, None).await.is_err());
    for page in pages {
        page.assert_async().await;
    }
    last.assert_async().await;
    assert!(c
        .get_orders_page(None, Some("LTE="))
        .await
        .unwrap()
        .data
        .is_empty());
    assert!(c
        .get_trades_typed(None, Some("LTE="))
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn reject_cycles_and_incomplete_trade_records() {
    let mut s = Server::new_async().await;
    let c = create_test_client_with_l2_auth(&s.url());
    let mut pages = Vec::new();
    for (cursor, next) in [("a", "b"), ("b", "a")] {
        pages.push(
            s.mock("GET", "/data/orders")
                .match_query(Matcher::UrlEncoded("next_cursor".into(), cursor.into()))
                .with_body(json!({"data":[],"next_cursor":next}).to_string())
                .create_async()
                .await,
        );
    }
    assert!(matches!(
        c.get_orders(None, Some("a")).await,
        Err(PolyfillError::Parse { .. })
    ));
    for page in pages {
        page.assert_async().await;
    }
    let _bad = s
        .mock("GET", "/data/trades")
        .match_query(Matcher::Any)
        .with_body(r#"{"data":[{"id":"x","extra":"preserved"}],"next_cursor":"LTE="}"#)
        .create_async()
        .await;
    assert!(c.get_trades_page(None, None).await.is_err());
    assert_eq!(
        c.get_trades(None, None).await.unwrap()[0]["extra"],
        "preserved"
    );
}
