use mockito::{Matcher, Server};
use polyfill_rs::{ApiCredentials, ClientConfig, PolyfillError, Side};
use rust_decimal_macros::dec;
use serde_json::json;

use polyfill_rs::client::data::*;
use polyfill_rs::{ClobClient, DEFAULT_BASE_URL};

#[tokio::test]
#[ignore = "reads public Data API v2 feeds and portfolio data"]
async fn live_data_api() -> Result<(), Box<dyn std::error::Error>> {
    let c = ClobClient::new(DEFAULT_BASE_URL);
    let data = c.data();
    let first = PageRequest::first(3);
    let trades = data.trades(&TradeFilters::default(), first).await?;
    let next = first.next(&trades)?.ok_or("Expected another trade page")?;
    assert!(!data
        .trades(&TradeFilters::default(), next)
        .await?
        .data
        .is_empty());
    let sample = trades.data.first().ok_or("Expected a public trade")?;
    let user = sample.proxy_wallet.as_str();
    let conditions = [sample.condition_id.as_str()];
    data.positions(
        &PositionFilters {
            user: Some(user),
            status: Some(PositionStatus::Closed),
            ..Default::default()
        },
        first,
    )
    .await?;
    data.activity(user, &ActivityFilters::default(), first)
        .await?;
    data.portfolio_value(user, &[]).await?;
    data.user_stats(user).await?;
    data.user_pnl(user, "1d", "1h").await?;
    data.user_volume(user, None, None).await?;
    data.holders(
        &conditions,
        &HolderFilters {
            include_pnl: Some(true),
            ..Default::default()
        },
        first,
    )
    .await?;
    data.open_interest(&conditions).await?;
    let board = LeaderboardFilters {
        time_period: Some(Period::Day),
        sort_by: Some(Ranking::Volume),
        ..Default::default()
    };
    assert!(!data.leaderboard(&board, first).await?.data.is_empty());
    data.user_standing(user, &board).await?;
    data.builders(Period::Week, first).await?;
    data.builder_volume(Period::Day, 1).await?;
    Ok(())
}

const USER: &str = "0x1111111111111111111111111111111111111111";

fn client(s: &Server) -> ClobClient {
    ClobClient::from_config(ClientConfig {
        private_key: Some("12".repeat(32)),
        api_credentials: Some(ApiCredentials {
            api_key: "test".into(),
            secret: "dGVzdA==".into(),
            passphrase: "test".into(),
        }),
        ..Default::default()
    })
    .unwrap()
    .with_public_api_urls("unused", &s.url())
}

fn param(k: &str, v: &str) -> Matcher {
    Matcher::UrlEncoded(k.into(), v.into())
}

#[tokio::test]
async fn position_filters_and_cursors_survive_short_pages() {
    let mut s = Server::new_async().await;
    let c = client(&s);
    let data = c.data();
    let ids = [
        format!("0x{}", "11".repeat(32)),
        format!("0x{}", "22".repeat(32)),
    ];
    let conditions = [ids[0].as_str(), ids[1].as_str()];
    let filters = PositionFilters {
        user: Some(USER),
        markets: Markets::Conditions(&conditions),
        status: Some(PositionStatus::RedeemableLost),
        ..Default::default()
    };
    let mut mocks = vec![];
    for (cursor, next) in [(None, Some("a+&/=")), (Some("a+&/="), None)] {
        let mut query = vec![
            param("user", USER),
            param("condition", &ids.join(",")),
            param("status", "REDEEMABLE_LOST"),
            param("limit", "7"),
        ];
        if let Some(cursor) = cursor {
            query.push(param("cursor", cursor));
        }
        mocks.push(
            s.mock("GET", "/v2/positions")
                .match_header("poly_api_key", Matcher::Missing)
                .match_header("poly_signature", Matcher::Missing)
                .match_query(Matcher::AllOf(query))
                .with_body(
                    json!({"data":[],"pagination":{"has_more":next.is_some(),"next_cursor":next}})
                        .to_string(),
                )
                .create_async()
                .await,
        );
    }
    let first = PageRequest::first(7);
    let page = data.positions(&filters, first).await.unwrap();
    let next = first.next(&page).unwrap().unwrap();
    assert!(next.next(&page).is_err());
    let last = data.positions(&filters, next).await.unwrap();
    assert!(next.next(&last).unwrap().is_none());
    for mock in mocks {
        mock.assert_async().await;
    }
}

#[tokio::test]
async fn wallet_analytics_handle_nulls_and_missing_economics() {
    let mut s = Server::new_async().await;
    let c = client(&s);
    let data = c.data();
    let stats = s
        .mock("GET", "/v2/user-stats")
        .match_query(param("user", USER))
        .with_body(r#"{"data":null}"#)
        .create_async()
        .await;
    assert!(data.user_stats(USER).await.unwrap().is_none());
    stats.assert_async().await;
    let pnl = s.mock("GET","/v2/user-pnl")
        .match_query(Matcher::AllOf(vec![param("user",USER),param("interval","1d"),param("fidelity","1h")]))
        .with_body(json!({"data":{"proxy_wallet":USER,"interval":"1d","fidelity":"1h","points":[{
            "timestamp":42,"source_block":123,"realized_market_pnl":0,"realized_lp_pnl":0,"realized_combo_pnl":0,
            "realized_pnl":"-0.000005","volume":5,"volume_usdc":2.5,"trade_count":1,"deposits":null,"fees_paid":0
        }]}}).to_string()).create_async().await;
    let series = data.user_pnl(USER, "1d", "1h").await.unwrap();
    pnl.assert_async().await;
    let row = &series.points[0];
    assert_eq!(row.realized_pnl, dec!(-0.000005));
    assert_eq!(row.fees_paid, Some(dec!(0)));
    assert!(row.deposits.is_none());
    assert!(row.withdrawals.is_none());
    let value = s
        .mock("GET", "/v2/value")
        .match_query(param("user", USER))
        .with_status(429)
        .with_body(r#"{"error":"rate limit"}"#)
        .create_async()
        .await;
    assert!(matches!(
        data.portfolio_value(USER, &[]).await,
        Err(PolyfillError::RateLimit { .. })
    ));
    value.assert_async().await;
}

#[tokio::test]
async fn trade_and_activity_queries_distinguish_event_ids_and_trade_sides() {
    let mut s = Server::new_async().await;
    let c = client(&s);
    let data = c.data();
    let req = PageRequest::first(10);
    let trades = s
        .mock("GET", "/v2/trades")
        .match_query(Matcher::AllOf(vec![
            param("event_id", "123,456"),
            param("side", "SELL"),
            param("taker_only", "false"),
            param("filter_type", "CASH"),
        ]))
        .with_body(
            json!({"data":[{"proxy_wallet":USER,"side":"SELL","token_id":"1",
        "condition_id":"c","size":"1.125","price":0.45,"timestamp":45,"transaction_hash":"h"}],
        "pagination":{"has_more":false}})
            .to_string(),
        )
        .create_async()
        .await;
    let page = data
        .trades(
            &TradeFilters {
                markets: Markets::Events(&[123, 456]),
                side: Some(Side::SELL),
                taker_only: Some(false),
                filter_type: Some(SizeUnit::Cash),
                ..Default::default()
            },
            req,
        )
        .await
        .unwrap();
    trades.assert_async().await;
    assert_eq!(page.data[0].size, dec!(1.125));
    let activity = s
        .mock("GET", "/v2/activity")
        .match_query(Matcher::AllOf(vec![
            param("type", "MERGE,SPLIT"),
            param("user", USER),
        ]))
        .with_body(
            json!({"data":[{"type":"MERGE","timestamp":47,"proxy_wallet":USER,"side":""}],
            "pagination":{"has_more":true}})
            .to_string(),
        )
        .create_async()
        .await;
    let page = data
        .activity(
            USER,
            &ActivityFilters {
                activity_type: Some("MERGE,SPLIT"),
                ..Default::default()
            },
            req,
        )
        .await
        .unwrap();
    activity.assert_async().await;
    assert_eq!(page.data[0].activity_type, "MERGE");
    assert!(req.next(&page).is_err());
}

#[tokio::test]
async fn reject_invalid_scopes_before_requesting_data() {
    let s = Server::new_async().await;
    let c = client(&s);
    let data = c.data();
    let condition = format!("0x{}", "ab".repeat(32));
    let ids = [condition.as_str(); 21];
    let page = PageRequest::first(10);
    let holder = HolderFilters {
        include_pnl: Some(true),
        ..Default::default()
    };
    let invalid = [
        data.holders(&ids[..2], &holder, page).await.unwrap_err(),
        data.open_interest(&ids).await.unwrap_err(),
        data.portfolio_value("invalid", &[]).await.unwrap_err(),
        data.positions(&PositionFilters::default(), page)
            .await
            .unwrap_err(),
        data.positions(
            &PositionFilters {
                markets: Markets::Conditions(&ids[..2]),
                ..Default::default()
            },
            page,
        )
        .await
        .unwrap_err(),
        data.trades(
            &TradeFilters {
                start: Some(12),
                ..Default::default()
            },
            page,
        )
        .await
        .unwrap_err(),
        data.builders(Period::Week, PageRequest::first(0))
            .await
            .unwrap_err(),
        data.builder_volume(Period::Month, 91).await.unwrap_err(),
    ];
    for e in invalid {
        assert!(matches!(e, PolyfillError::Validation { .. }));
    }
}

#[tokio::test]
async fn unavailable_preserves_retry_after_for_callers_and_retries() {
    use polyfill_rs::retry::{with_retry, RetryConfig};
    use std::time::Duration;

    let mut server = Server::new_async().await;
    let c = client(&server);
    let unavailable = server
        .mock("GET", "/v2/value")
        .match_query(param("user", USER))
        .with_status(503)
        .with_header("Retry-After", "30")
        .with_body(r#"{"code":"request_timeout","retryable":true}"#)
        .expect(1)
        .create_async()
        .await;
    let error = c.data().portfolio_value(USER, &[]).await.unwrap_err();
    unavailable.assert_async().await;
    assert!(matches!(error, PolyfillError::Api { status: 503, .. }));
    assert!(error.is_retryable());
    let wait = Duration::from_secs(30);
    assert_eq!(error.retry_delay(), Some(wait));
    assert_eq!(error.clone().retry_delay(), Some(wait));

    // A short local backoff must not override the server's minimum wait.
    tokio::time::pause();
    let start = tokio::time::Instant::now();
    let mut first = Some(error);
    with_retry(&RetryConfig::default(), || {
        std::future::ready(match first.take() {
            Some(error) => Err(error),
            None => Ok(()),
        })
    })
    .await
    .unwrap();
    assert!(start.elapsed() >= wait);
}

#[tokio::test]
async fn unavailable_without_a_usable_header_keeps_the_default_delay() {
    use std::time::Duration;
    for header in [None, Some("not-a-date")] {
        let mut server = Server::new_async().await;
        let mut response = server.mock("GET", "/v2/oi").with_status(503);
        if let Some(value) = header {
            response = response.with_header("Retry-After", value);
        }
        let mock = response.create_async().await;
        let error = client(&server).data().open_interest(&[]).await.unwrap_err();
        mock.assert_async().await;
        assert_eq!(error.retry_delay(), Some(Duration::from_millis(500)));
    }
}
