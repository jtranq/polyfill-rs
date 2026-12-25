use super::*;
use rust_decimal_macros::dec;
use serde_json::json;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

fn execution(id: &str, status: &str) -> Value {
    json!({"event_type":"trade","id":id,"market":"m","asset_id":"1","price":"0.5",
    "side":"BUY","size":"10","match_time":"101","status":status,"taker_order_id":"t",
    "maker_orders":[
        {"order_id":"a","matched_amount":"3","price":"0.5","asset_id":"1","side":"SELL"},
        {"order_id":"b","matched_amount":"7","price":"0.5","asset_id":"1","side":"SELL"}
    ]})
}

fn order() -> Value {
    json!({"id":"a","status":"LIVE","market":"m","original_size":"10","size_matched":"2",
        "outcome":"yes","maker_address":"address","owner":"owner","side":"SELL","price":"0.5",
        "asset_id":"1","expiration":"0","created_at":100,"associate_trades":null})
}

#[test]
fn settlement_is_idempotent_and_keeps_the_fill_breakdown() {
    for status in ["FAILED", "CONFIRMED"] {
        let mut ledger = Ledger::default();
        let mut early = execution("x", &format!("TRADE_STATUS_{status}"));
        early["transaction_hash"] = json!("0xabc");
        early["maker_orders"] = Value::Null;
        let first = serde_json::from_value(early).unwrap();
        ledger.trade(first).unwrap();
        let matched: TradeMessage = serde_json::from_value(execution("x", "MATCHED")).unwrap();
        ledger.trade(matched.clone()).unwrap();
        assert!(ledger.trade(matched).is_none());
        let t = &ledger.snapshot.trades["x"];
        assert_eq!(t.status.as_deref(), Some(status));
        assert_eq!(t.transaction_hash.as_deref(), Some("0xabc"));
        assert_eq!(t.matched_size("t"), Some(dec!(10)));
        assert_eq!(t.matched_size("a"), Some(dec!(3)));
        assert_eq!(t.matched_size("b"), Some(dec!(7)));
        assert_eq!(t.matched_size("unknown"), None);
    }
}

#[test]
fn stale_updates_cannot_reopen_a_filled_order_or_reduce_matched_size() {
    let mut ledger = Ledger::default();
    let mut row: OrderMessage = serde_json::from_value(order()).unwrap();
    ledger.order(row.clone());
    row.size_matched = Some(dec!(1));
    ledger.order(row.clone());
    assert_eq!(ledger.snapshot.open_orders["a"].size_matched, Some(dec!(2)));
    row.size_matched = Some(dec!(10));
    assert!(matches!(
        ledger.order(row.clone()),
        Some(AccountEvent::Closed(_))
    ));
    row.size_matched = Some(dec!(2));
    assert!(ledger.order(row).is_none());
    assert!(ledger.snapshot.open_orders.is_empty());
}

#[test]
fn malformed_batches_and_missing_credentials_fail_closed() {
    assert!(decode(&json!([execution("x","MATCHED"),{"event_type":"trade"}]).to_string()).is_err());
    assert!(decode("INVALID AUTH").is_err());
    assert!(ClobClient::new("http://localhost")
        .reconnecting_account(0, Default::default())
        .is_err());
}

async fn reply(socket: TcpStream, round: usize) {
    let mut socket = BufReader::new(socket);
    let mut request = String::new();
    loop {
        let mut line = String::new();
        assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        request.push_str(&line);
    }
    assert!(request.to_lowercase().contains("poly_signature:"));
    let rows = if request.starts_with("GET /data/orders?") {
        vec![order()]
    } else {
        assert!(request.starts_with("GET /data/trades?"));
        assert!(request.contains("after=100"));
        let mut rows = vec![execution("x", "MATCHED")];
        if round == 1 {
            rows.push(execution("missed", "CONFIRMED"));
        }
        rows
    };
    let body = json!({"data":rows,"next_cursor":"LTE="}).to_string();
    let response=format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",body.len());
    socket
        .get_mut()
        .write_all(response.as_bytes())
        .await
        .unwrap();
}

#[tokio::test]
async fn subscribe_before_rest_then_recover_a_missed_trade_after_close() {
    tokio::time::timeout(Duration::from_secs(8), async {
        let http = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ws = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", ws.local_addr().unwrap());
        let auth = ApiCredentials {
            api_key: "test".into(),
            secret: "dGVzdA==".into(),
            passphrase: "test".into(),
        };
        let client = ClobClient::from_config(ClientConfig {
            base_url: format!("http://{}", http.local_addr().unwrap()),
            private_key: Some("12".repeat(32)),
            api_credentials: Some(auth.clone()),
            ..Default::default()
        })
        .unwrap();
        let mut feed = subscribe(
            &client,
            &url,
            auth,
            100,
            ReconnectConfig {
                base_delay: Duration::ZERO,
                max_retries: 1,
                ..Default::default()
            },
        )
        .unwrap();
        let (tx, mut rx) = mpsc::channel::<()>(1);
        let peer = async move {
            for round in 0..2 {
                let mut socket = tokio_tungstenite::accept_async(ws.accept().await.unwrap().0)
                    .await
                    .unwrap();
                let sub: Value = serde_json::from_str(
                    &socket.next().await.unwrap().unwrap().into_text().unwrap(),
                )
                .unwrap();
                assert_eq!(sub["type"], "user");
                assert_eq!(sub["auth"]["apiKey"], "test");
                let a = http.accept().await.unwrap().0;
                let b = http.accept().await.unwrap().0;
                if round == 0 {
                    let mut cancel = order();
                    cancel["event_type"] = json!("order");
                    cancel["type"] = json!("CANCELLATION");
                    let frame = json!([cancel, execution("x", "CONFIRMED")]);
                    socket.send(Message::Text(frame.to_string())).await.unwrap();
                    // A control pong proves the reader polled past the frame.
                    socket.send(Message::Ping(vec![1])).await.unwrap();
                    assert!(socket.next().await.unwrap().unwrap().is_pong());
                }
                tokio::join!(reply(a, round), reply(b, round));
                rx.recv().await.unwrap();
                if round == 1 {
                    let batch = json!([execution("x", "MATCHED"), execution("live", "MATCHED")]);
                    socket.send(Message::Text(batch.to_string())).await.unwrap();
                }
                socket.close(None).await.unwrap();
            }
        };
        let reader = async move {
            for round in 0..2 {
                let event = feed.next().await.unwrap().unwrap();
                let AccountEvent::Reconciled(snapshot) = event else {
                    panic!("unexpected {event:?}")
                };
                assert!(snapshot.open_orders.is_empty());
                assert_eq!(snapshot.trades["x"].status.as_deref(), Some("CONFIRMED"));
                assert_eq!(snapshot.trades.len(), 1 + round);
                assert_eq!(snapshot.trades.contains_key("missed"), round == 1);
                tx.send(()).await.unwrap();
                if round == 0 {
                    assert!(matches!(
                        feed.next().await,
                        Some(Ok(AccountEvent::Retrying { attempt: 1, .. }))
                    ));
                }
            }
            assert!(matches!(feed.next().await,Some(Ok(AccountEvent::Trade(t))) if t.id=="live"));
            assert!(feed.next().await.unwrap().is_err());
            assert!(feed.next().await.is_none());
        };
        tokio::join!(peer, reader);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn failed_handshake_uses_the_retry_budget() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let auth = ApiCredentials {
        api_key: "test".into(),
        secret: "dGVzdA==".into(),
        passphrase: "test".into(),
    };
    let client = ClobClient::new("http://localhost");
    let mut feed = subscribe(
        &client,
        &url,
        auth,
        100,
        ReconnectConfig {
            base_delay: Duration::ZERO,
            max_retries: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let peer = async {
        for _ in 0..2 {
            drop(listener.accept().await.unwrap());
        }
    };
    let reader = async {
        assert!(matches!(
            feed.next().await,
            Some(Ok(AccountEvent::Retrying { attempt: 1, .. }))
        ));
        assert!(feed.next().await.unwrap().is_err());
        assert!(feed.next().await.is_none());
    };
    tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(reader, peer);
    })
    .await
    .unwrap();
}
