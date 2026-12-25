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

fn trade_at(status: &str, last_update: Option<u64>, timestamp: Option<u64>) -> TradeMessage {
    let mut trade: TradeMessage = serde_json::from_value(execution("x", status)).unwrap();
    trade.last_update = last_update;
    trade.timestamp = timestamp;
    trade
}

#[test]
fn trade_ordering_falls_back_to_websocket_milliseconds() {
    let mut ledger = Ledger::default();
    ledger.trade(trade_at("TRADE_STATUS_MATCHED", Some(101), None));
    for (status, millis) in [("MINED", 101_250), ("RETRYING", 101_500)] {
        let event = ledger.trade(trade_at(status, None, Some(millis)));
        assert!(
            matches!(event, Some(AccountEvent::Trade(t)) if t.status.as_deref() == Some(status))
        );
    }
    assert!(ledger
        .trade(trade_at("MINED", None, Some(101_499)))
        .is_none());
    assert!(ledger
        .trade(trade_at("MINED", Some(101), Some(102_000)))
        .is_none());
    assert!(ledger.trade(trade_at("MINED", Some(102), None)).is_some());
    assert!(ledger
        .trade(trade_at("RETRYING", None, Some(101_999)))
        .is_none());
}

#[test]
fn duplicate_trade_advances_the_clock_without_emitting_an_event() {
    let mut ledger = Ledger::default();
    ledger.trade(trade_at("MINED", Some(101), None));
    assert!(ledger
        .trade(trade_at("TRADE_STATUS_MINED", Some(103), None))
        .is_none());
    assert!(ledger
        .trade(trade_at("RETRYING", Some(102), None))
        .is_none());
    assert_eq!(ledger.snapshot.trades["x"].last_update, Some(103));

    assert!(ledger
        .trade(trade_at("MINED", None, Some(103_500)))
        .is_none());
    assert!(ledger.trade(trade_at("MINED", Some(103), None)).is_none());
    assert!(ledger
        .trade(trade_at("RETRYING", None, Some(103_499)))
        .is_none());
    assert_eq!(ledger.snapshot.trades["x"].timestamp, Some(103_500));
    assert!(ledger
        .trade(trade_at("RETRYING", None, Some(103_501)))
        .is_some());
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
    let mut queued = VecDeque::new();
    let malformed = json!([execution("x", "MATCHED"), {"event_type":"trade"}]);
    assert!(enqueue_batch(&mut queued, &malformed.to_string()).is_err());
    assert!(enqueue_batch(&mut queued, "INVALID AUTH").is_err());
    assert!(queued.is_empty());
    assert!(ClobClient::new("http://localhost")
        .reconnecting_account(0, Default::default())
        .is_err());
}

#[test]
fn incoming_batches_cannot_overflow_a_partially_drained_queue() {
    let trade = StreamMessage::Trade(trade_at("MATCHED", None, None));
    let mut queued = VecDeque::from(vec![trade; MAX_BUFFERED - 1]);
    let batch = json!([execution("y", "MATCHED"), execution("z", "MATCHED")]);
    assert!(enqueue_batch(&mut queued, &batch.to_string()).is_err());
    assert_eq!(queued.len(), MAX_BUFFERED - 1);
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
async fn slow_batch_consumer_sends_pings_reads_pongs_and_stops_at_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let auth = ApiCredentials {
        api_key: "test".into(),
        secret: "dGVzdA==".into(),
        passphrase: "test".into(),
    };
    let mut socket = WebSocketStream::new(&url).with_auth(auth.clone());
    let accept = async {
        let mut peer = tokio_tungstenite::accept_async(listener.accept().await.unwrap().0)
            .await
            .unwrap();
        peer.next().await.unwrap().unwrap();
        peer
    };
    let (subscribed, mut peer) = tokio::join!(socket.subscribe_user_channel(vec![]), accept);
    subscribed.unwrap();
    peer.get_ref().set_nodelay(true).unwrap();
    let client = ClobClient::new("http://localhost");
    let trade = trade_at("MINED", None, None);
    let queued = (0..MAX_BUFFERED)
        .map(|i| {
            let mut t = trade.clone();
            t.id = i.to_string();
            StreamMessage::Trade(t)
        })
        .collect();
    tokio::time::pause();
    let mut session = Session {
        client: &client,
        url: &url,
        auth,
        after: 0,
        active: Some(socket),
        connected: Instant::now(),
        queued,
        ledger: Ledger::default(),
        attempts: 0,
        retry_at: None,
    };

    for i in 0..MAX_BUFFERED {
        tokio::time::advance(Duration::from_millis(10)).await;
        let event = session.step().await.unwrap();
        assert!(matches!(event, AccountEvent::Trade(t) if t.id == i.to_string()));
        if i == 1200 {
            assert_eq!(session.active.as_ref().unwrap().stats.messages_sent, 2);
            assert_eq!(
                peer.next().await.unwrap().unwrap(),
                Message::Text("PING".into())
            );
            peer.send(Message::Text("PONG".into())).await.unwrap();
            peer.send(Message::Text(execution("later", "MATCHED").to_string()))
                .await
                .unwrap();
        }
    }

    // Over 40 seconds have passed. Only the PONG kept the connection live.
    assert_eq!(session.queued.len(), 1);
    assert!(matches!(session.step().await.unwrap(), AccountEvent::Trade(t) if t.id == "later"));
    session.queued.push_back(StreamMessage::Trade(trade));
    tokio::time::advance(LIVENESS_TIMEOUT).await;
    assert!(matches!(
        session.step().await,
        Err(PolyfillError::Timeout { .. })
    ));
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

#[test]
fn exact_match_time_survives_reconciliation_and_settlement_updates() {
    let mut ledger = Ledger::default();
    let mut rest = execution("x", "MATCHED");
    ledger
        .trade(serde_json::from_value(rest.clone()).unwrap())
        .unwrap();
    let micros = "1782753357257821";
    rest["match_time_micro"] = json!(micros);
    let live: StreamMessage = serde_json::from_value(rest.clone()).unwrap();
    let updated = ledger.apply(live.clone()).unwrap();
    assert!(
        matches!(updated, AccountEvent::Trade(t) if t.match_time_micro.as_deref()==Some(micros))
    );
    assert!(ledger.apply(live).is_none());
    let exact: TradeMessage = serde_json::from_value(rest).unwrap();
    assert_eq!(exact.match_time_micro.as_deref(), Some(micros));
    ledger.trade(trade_at("MINED", Some(104), None)).unwrap();
    assert_eq!(
        ledger.snapshot.trades["x"].match_time_micro.as_deref(),
        Some(micros)
    );
}

#[test]
fn sparse_settlement_preserves_match_time_and_microseconds() {
    let mut ledger = Ledger::default();
    let mut matched = trade_at("MATCHED", Some(101), None);
    matched.match_time_micro = Some("101000007".into());
    ledger.trade(matched).unwrap();
    let mut confirmed = trade_at("CONFIRMED", Some(104), None);
    confirmed.matchtime = None;
    let Some(AccountEvent::Trade(fill)) = ledger.trade(confirmed.clone()) else {
        panic!("expected confirmation");
    };
    assert_eq!(fill.matchtime, Some(101));
    assert_eq!(fill.match_time_micro.as_deref(), Some("101000007"));
    assert_eq!(fill.last_update, Some(104));
    assert!(ledger.trade(confirmed).is_none());
}

#[test]
fn late_match_time_enriches_a_confirmed_fill_once() {
    let mut ledger = Ledger::default();
    let mut confirmed = trade_at("CONFIRMED", Some(104), None);
    confirmed.matchtime = None;
    ledger.trade(confirmed).unwrap();
    let matched = trade_at("MATCHED", Some(101), None);
    let Some(AccountEvent::Trade(fill)) = ledger.trade(matched.clone()) else {
        panic!("expected match time enrichment");
    };
    assert_eq!(fill.status.as_deref(), Some("CONFIRMED"));
    assert_eq!(fill.last_update, Some(104));
    assert_eq!(fill.matchtime, Some(101));
    assert_eq!(ledger.snapshot.trades["x"], fill);
    assert!(ledger.trade(matched).is_none());
}
