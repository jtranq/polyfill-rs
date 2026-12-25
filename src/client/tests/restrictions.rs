use super::*;
use crate::TradingRestriction::*;
use std::time::Duration;

#[tokio::test]
async fn explicit_restrictions_preserve_the_delay_without_replay() {
    for (status, body, header, expected, seconds) in [
        (425, "", "3", Restarting, Some(3)),
        (425, "", "invalid", Restarting, None),
        (
            503,
            r#"{"code":"post_only_mode","retry_after_seconds":79}"#,
            "7",
            PostOnly,
            Some(7),
        ),
        (
            503,
            r#"{"code":"post_only_mode","retry_after_seconds":79}"#,
            "",
            PostOnly,
            Some(79),
        ),
        (
            503,
            r#"{"error":"trading is disabled"}"#,
            "",
            TradingDisabled,
            None,
        ),
    ] {
        let mut server = Server::new_async().await;
        let mock = server
            .mock("POST", "/order")
            .with_status(status)
            .with_header("Retry-After", header)
            .with_body(body)
            .expect(1)
            .create_async()
            .await;
        let client = create_test_client_with_l2_auth(&server.url());
        let (order, mut options) = batch_entry();
        options.post_only = false;
        let err = client.post_order(order, Some(&options)).await.unwrap_err();
        assert_eq!(err.is_retryable(), expected == Restarting);
        assert_eq!(err.retry_delay(), seconds.map(Duration::from_secs));
        assert!(
            matches!(err, PolyfillError::TradingRestricted { restriction, .. } if restriction == expected)
        );
        mock.assert_async().await;
    }
}

#[tokio::test]
async fn generic_unavailable_is_not_a_restart() {
    let mut server = Server::new_async().await;
    let mock = server
        .mock("POST", "/orders")
        .with_status(503)
        .with_body("upstream unavailable")
        .expect(1)
        .create_async()
        .await;
    let client = create_test_client_with_l2_auth(&server.url());
    assert!(matches!(
        client.post_orders(vec![batch_entry()]).await,
        Err(PolyfillError::Api { status: 503, .. })
    ));
    mock.assert_async().await;
}

#[tokio::test]
async fn restrictions_only_reject_the_affected_batch_items() {
    let mut server = Server::new_async().await;
    let mock = server.mock("POST","/orders").with_body(json!([
        {"success":true,"orderID":"a","status":"live","makingAmount":"1","takingAmount":"2"},
        {"success":true,"orderID":"","status":"","makingAmount":"","takingAmount":"","errorMsg":"post-only mode: only post-only orders and cancels are allowed"},
        {"success":false,"orderID":"","status":"","makingAmount":"","takingAmount":"","code":"post_only_mode","retry_after_seconds":7}
    ]).to_string()).expect(1).create_async().await;
    let client = create_test_client_with_l2_auth(&server.url());
    let rows = client
        .post_orders(vec![batch_entry(), batch_entry(), batch_entry()])
        .await
        .unwrap();
    assert!(rows[0].success);
    assert_eq!(rows[0].trading_restriction(), None);
    for row in &rows[1..] {
        assert!(!row.success);
        assert_eq!(row.trading_restriction(), Some(PostOnly));
    }
    assert_eq!(rows[2].retry_after_seconds, Some(7));
    mock.assert_async().await;
}
