use mockito::{Matcher, Server};
use polyfill_rs::{ClobClient, Exchange, PricesHistoryInterval};
use serde_json::json;

#[tokio::test]
async fn discovery_resolves_both_outcome_formats_and_rejects_missing_positions() {
    let mut server = Server::new_async().await;
    let mut m = json!({"question":"Winner?","slug":"win","id":"1","active":true,"closed":false,"outcomes":"[\"A\",\"B\"]","clobTokenIds":"[\"1\",\"2\"]"});
    let first = m.clone();
    m["version"] = json!("v2");
    let missing = m.clone();
    m["positionIds"] = json!(["3", "4"]);
    let mut unknown = m.clone();
    unknown["version"] = json!("v5");
    let mock = server
        .mock("GET", "/markets")
        .match_query(Matcher::AllOf(vec![
            Matcher::UrlEncoded("offset".into(), "4".into()),
            Matcher::UrlEncoded("limit".into(), "4".into()),
        ]))
        .with_body(json!([first, m, missing, unknown]).to_string())
        .create_async()
        .await;
    let c =
        ClobClient::new("http://localhost").with_public_api_urls(&server.url(), "http://localhost");
    let rows = c.gamma_markets(4, 4).await.unwrap();
    assert_eq!(rows[0].exchange().unwrap(), Exchange::V2);
    assert_eq!(rows[0].trading_ids().unwrap(), ["1", "2"]);
    assert_eq!(rows[1].exchange().unwrap(), Exchange::V3);
    assert_eq!(rows[1].trading_ids().unwrap(), ["3", "4"]);
    assert!(rows[2].trading_ids().is_err());
    assert!(rows[3].trading_ids().is_err());
    mock.assert_async().await;
}

#[tokio::test]
async fn positions_keep_decimal_precision_and_cursor() {
    let mut s = Server::new_async().await;
    let mock=s.mock("GET","/v2/positions").match_query(Matcher::UrlEncoded("cursor".into(),"a+/=".into())).with_body(json!({
 "data":[{"token_id":"3","condition_id":"c","title":"Winner?","outcome":"B","current_size":"12.345678","avg_price":"0.45","current_price":"0.51","current_value":"6.2","realized_pnl":"-1.2","unrealized_pnl":"0.1","status":"OPEN","redeemable":false,"mergeable":true,"metadata":{"module":"v1_ctf","module_id":0}}],
 "pagination":{"has_more":true,"next_cursor":"next"}
 }).to_string()).create_async().await;
    let c = ClobClient::new("http://localhost").with_public_api_urls("http://localhost", &s.url());
    let page = c
        .get_positions(&format!("0x{}", "11".repeat(20)), 5, Some("a+/="))
        .await
        .unwrap();
    let mut position = page.data.into_iter().next().unwrap();
    assert_eq!(position.exchange().unwrap(), Exchange::V2);
    position.metadata.module = "neg_risk".into();
    assert!(position.exchange().is_err());
    position.metadata.module_id = 2;
    assert_eq!(position.exchange().unwrap(), Exchange::V3);
    position.metadata.module = "unknown".into();
    assert!(position.exchange().is_err());
    assert_eq!(position.current_size.to_string(), "12.345678");
    assert_eq!(page.pagination.next_cursor.as_deref(), Some("next"));
    mock.assert_async().await;
}

#[tokio::test]
async fn range_follows_cursors_and_fails_on_a_loop() {
    for more in [false, true] {
        let mut s = Server::new_async().await;
        let mut mocks = vec![];
        for (cursor, t, has_more) in [("", 10, true), ("&cursor=next", 20, more)] {
            mocks.push(
                s.mock(
                    "GET",
                    format!("/v2/prices-history?token_id=123{cursor}&start=10&end=30").as_str(),
                )
                .with_body(
                    json!({
                    "data":[{"timestamp":t,"price":0.375,"resolution_seconds":60}],
                    "pagination":{"has_more":has_more,"next_cursor":"next"}
                    })
                    .to_string(),
                )
                .expect(1)
                .create_async()
                .await,
            );
        }
        let c =
            ClobClient::new("http://localhost").with_public_api_urls("http://localhost", &s.url());
        let result = c.get_prices_history_range("123", 10, 30, None).await;
        if more {
            assert!(result.is_err())
        } else {
            assert_eq!(
                result.unwrap().history,
                vec![json!({"t":10,"p":0.375}), json!({"t":20,"p":0.375})]
            );
        }
        assert!(c
            .get_prices_history_interval("123", PricesHistoryInterval::OneDay, Some(u32::MAX))
            .await
            .is_err());
        for m in mocks {
            m.assert_async().await;
        }
    }
}

#[tokio::test]
async fn search_maps_event_markets_and_pagination() {
    let mut server = Server::new_async().await;
    let mock=server.mock("GET","/public-search").match_query(Matcher::AllOf(vec![
 Matcher::UrlEncoded("q".into(),"A & B".into()),Matcher::UrlEncoded("page".into(),"2".into()),Matcher::UrlEncoded("limit_per_type".into(),"3".into())]))
 .with_body(json!({"events":[{"id":"1","slug":"match","title":"A vs B","markets":[{"id":"2","slug":"win","question":"Winner?","active":true,"closed":false,"outcomes":["Yes","No"],"clobTokenIds":["6","7"]}]}],"pagination":{"hasMore":true,"totalResults":10}}).to_string()).create_async().await;
    let c =
        ClobClient::new("http://localhost").with_public_api_urls(&server.url(), "http://localhost");
    let page = c.search_events("A & B", 2, 3).await.unwrap();
    assert!(page.pagination.has_more);
    assert_eq!(page.events[0].markets[0].trading_ids().unwrap(), ["6", "7"]);
    mock.assert_async().await;
}
