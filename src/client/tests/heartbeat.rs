use super::*;
use futures::StreamExt;
use std::time::Duration;
use tokio::time::{advance, pause, resume};

const PATH: &str = "/v1/heartbeats";

async fn accept(server: &mut Server, id: &str, next: &str) -> mockito::Mock {
    server
        .mock("POST", PATH)
        .match_body(Matcher::Json(json!({"heartbeat_id":id})))
        .match_request(|request| {
            let ts = request.header("poly_timestamp")[0]
                .to_str()
                .unwrap()
                .parse()
                .unwrap();
            let signature = crate::auth::build_hmac_signature_bytes(
                b"test_secret_key_12345",
                ts,
                "POST",
                PATH,
                Some(request.body().unwrap()),
            )
            .unwrap();
            request.header("poly_api_key")[0] == "test_key"
                && request.header("poly_signature")[0] == signature.as_str()
        })
        .with_body(json!({"heartbeat_id":next}).to_string())
        .expect(1)
        .create_async()
        .await
}

#[tokio::test]
async fn stream_is_lazy_serial_and_rotates_ids_every_five_seconds() {
    let mut server = Server::new_async().await;
    let first = accept(&mut server, "", "id-a").await;
    let second = accept(&mut server, "id-a", "id-b").await;
    let client = create_test_client_with_l2_auth(&server.url());
    let mut stream = client.trading_heartbeats().unwrap();
    assert!(!first.matched_async().await);
    assert!(client.trading_heartbeats().is_err());
    assert!(client
        .for_exchange(crate::Exchange::V3)
        .trading_heartbeats()
        .is_err());
    assert!(client.post_heartbeat("").await.is_err());
    assert_eq!(stream.next().await.unwrap().unwrap(), "id-a");
    pause();
    advance(Duration::from_secs(4)).await;
    assert!(futures::poll!(stream.next()).is_pending());
    advance(Duration::from_secs(1)).await;
    resume();
    assert_eq!(stream.next().await.unwrap().unwrap(), "id-b");
    drop(stream);
    drop(client.trading_heartbeats().unwrap());
    first.assert_async().await;
    second.assert_async().await;
}

#[tokio::test]
async fn mismatched_id_is_retried_once_with_a_fresh_signature() {
    for expected in ["correct", ""] {
        let mut server = Server::new_async().await;
        let mismatch = server
            .mock("POST", PATH)
            .match_body(Matcher::Json(json!({"heartbeat_id":"wrong"})))
            .with_status(400)
            .with_body(
                json!({"heartbeat_id":expected, "error_msg":"Invalid Heartbeat ID"}).to_string(),
            )
            .expect(1)
            .create_async()
            .await;
        let retry = accept(&mut server, expected, "rotated").await;
        let client = create_test_client_with_l2_auth(&server.url());
        assert_eq!(client.post_heartbeat("wrong").await.unwrap(), "rotated");
        mismatch.assert_async().await;
        retry.assert_async().await;
    }
}

#[tokio::test]
async fn failures_end_the_stream_and_do_not_restart_it() {
    for (status, body, count) in [
        (
            400,
            r#"{"heartbeat_id":"a","error_msg":"Invalid Heartbeat ID"}"#,
            2,
        ),
        (400, r#"{"heartbeat_id":"a","error_msg":"other error"}"#, 1),
        (401, "unauthorized", 1),
        (429, "slow down", 1),
        (500, "down", 1),
        (200, "{}", 1),
        (200, r#"{"heartbeat_id":""}"#, 1),
    ] {
        let mut server = Server::new_async().await;
        let mock = server
            .mock("POST", PATH)
            .with_status(status)
            .with_body(body)
            .expect(count)
            .create_async()
            .await;
        let client = create_test_client_with_l2_auth(&server.url());
        let mut stream = client.trading_heartbeats().unwrap();
        let err = stream.next().await.unwrap().unwrap_err();
        if status == 429 {
            assert!(matches!(err, PolyfillError::RateLimit { .. }));
        }
        assert!(stream.next().await.is_none());
        mock.assert_async().await;
    }
}

#[tokio::test]
async fn lost_liveness_is_reported_before_sending_another_request() {
    let mut server = Server::new_async().await;
    let first = accept(&mut server, "", "a").await;
    let client = create_test_client_with_l2_auth(&server.url());
    let mut stream = client.trading_heartbeats().unwrap();
    assert_eq!(stream.next().await.unwrap().unwrap(), "a");
    pause();
    advance(Duration::from_secs(11)).await;
    assert!(matches!(
        stream.next().await.unwrap(),
        Err(PolyfillError::Timeout { .. })
    ));
    assert!(stream.next().await.is_none());
    resume();
    first.assert_async().await;
}

#[tokio::test]
async fn heartbeat_requires_credentials_and_limits_stalled_requests() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    assert!(create_test_client(&url).trading_heartbeats().is_err());
    let client = create_test_client_with_l2_auth(&url);
    let mut stream = client.trading_heartbeats().unwrap();
    pause();
    assert!(futures::poll!(stream.next()).is_pending());
    advance(Duration::from_secs(4)).await;
    assert!(matches!(
        stream.next().await.unwrap(),
        Err(PolyfillError::Timeout { .. })
    ));
    assert!(stream.next().await.is_none());
}
