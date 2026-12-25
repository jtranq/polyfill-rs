use polyfill_rs::{
    decode::parse_stream_messages,
    types::{BookCursor, ChangeAction},
    OrderBookImpl, OrderBookManager, Side, StreamMessage, WsBookUpdateProcessor,
};
use rust_decimal_macros::dec;
use serde_json::{json, Value};

fn snapshot(id: &str, seq: u64) -> Value {
    json!({
        "event_type": "book", "market": "market", "asset_id": id,
        "timestamp": "1798129507234", "hash": "", "epoch": "a", "seq": seq,
        "bids": [{"price":"0.52","size":"5"}], "asks": []
    })
}

fn change(id: &str, seq: u64, size: &str) -> Value {
    json!({
        "asset_id": id, "price": "0.52", "side": "BUY", "size": size,
        "hash": "", "epoch": "a", "seq": seq
    })
}

fn changes(entries: Vec<Value>) -> Value {
    json!({
        "event_type": "price_change", "market": "market",
        "timestamp": "1798129507235", "price_changes": entries
    })
}

#[test]
fn snapshots_and_changes_use_the_same_position_on_both_paths() {
    // Two BTC books in the same millisecond. The second removed the 0.52 bid.
    let first = snapshot("yes", 34167);
    let mut second = snapshot("yes", 34171);
    second["bids"] = json!([]);
    second["asks"] = json!([{"price":"0.53","size":"24.931508"}]);
    let mut stale = first.clone();
    stale["timestamp"] = json!("1798129507236");
    let frames = [
        first,
        second,
        stale,
        changes(vec![
            change("yes", 34171, "10"),
            change("yes", 34172, "0.000001"),
        ]),
        changes(vec![change("yes", 34172, "4")]),
        snapshot("yes", 34171),
        changes(vec![change("yes", 34173, "0")]),
    ];
    let books = OrderBookManager::new(10);
    books.get_or_create_book("yes").unwrap();
    let mut processor = WsBookUpdateProcessor::new(2048);
    let mut typed = OrderBookImpl::new("yes".into(), 10);
    let expected = [
        Some(dec!(5)),
        None,
        None,
        Some(dec!(0.000001)),
        Some(dec!(0.000001)),
        Some(dec!(0.000001)),
        None,
    ];
    for (frame, bid) in frames.into_iter().zip(expected) {
        let raw = frame.to_string();
        let event = parse_stream_messages(&raw).unwrap().remove(0);
        match event {
            StreamMessage::Book(book) => typed.apply_book_update(&book).unwrap(),
            StreamMessage::PriceChange(msg) => {
                for entry in msg.price_changes {
                    assert_ne!(
                        typed.apply_price_change(&entry, msg.timestamp).unwrap(),
                        ChangeAction::Resubscribe
                    );
                }
            },
            _ => unreachable!(),
        }
        let stats = processor.process_text(raw, &books).unwrap();
        assert!(stats.resync_assets.is_empty());
        let view = books.get_book("yes").unwrap();
        assert_eq!(view.bids.first().map(|l| l.size), bid);
        assert_eq!(typed.best_bid().map(|l| l.size), bid);
        assert_eq!(view.ws_cursor, typed.ws_cursor);
        assert_eq!(
            view.asks.first().map(|l| l.size),
            typed.best_ask().map(|l| l.size)
        );
    }
    assert_eq!(typed.last_delta_sequence, 0);
    assert_eq!(typed.last_snapshot_timestamp_ms, 1798129507234);
    assert_eq!(typed.analytics().total_ask_size, dec!(24.931508));
    assert_eq!(typed.best_ask_fast().unwrap().size, 249315);
    assert_eq!(
        typed
            .calculate_market_impact(Side::BUY, dec!(24.931508))
            .unwrap()
            .total_cost,
        dec!(13.21369924)
    );
}

#[test]
fn unnumbered_snapshot_bootstraps_and_discontinuities_wait_for_a_new_book() {
    let books = OrderBookManager::new(10);
    books.get_or_create_book("yes").unwrap();
    let mut processor = WsBookUpdateProcessor::new(2048);
    let mut process = |frame: Value| processor.process_text(frame.to_string(), &books).unwrap();
    let mut initial = snapshot("yes", 0);
    initial.as_object_mut().unwrap().remove("epoch");
    initial.as_object_mut().unwrap().remove("seq");
    let mut restart = change("yes", 43, "9");
    restart["epoch"] = json!("b");
    let mut missing = change("yes", 43, "9");
    missing.as_object_mut().unwrap().remove("epoch");
    missing.as_object_mut().unwrap().remove("seq");
    for invalid in [restart, missing, change("yes", 44, "9")] {
        assert_eq!(
            process(changes(vec![change("yes", 10, "1")])).price_changes_applied,
            0
        );
        process(initial.clone());
        assert_eq!(
            books.get_book("yes").unwrap().ws_cursor,
            BookCursor::Unsequenced
        );
        assert_eq!(
            process(changes(vec![change("yes", 42, "3")])).price_changes_applied,
            1
        );
        let stats = process(changes(vec![invalid, change("yes", 43, "2")]));
        assert_eq!(stats.resync_assets, ["yes"]);
        let book = books.get_book("yes").unwrap();
        assert!(book.bids.is_empty());
        assert_eq!(book.ws_cursor, BookCursor::AwaitingSnapshot);
    }
    process(snapshot("yes", 0));
    let stats = process(changes(vec![change("yes", 0, "1"), change("yes", 1, "2")]));
    assert_eq!(stats.price_changes_applied, 1);
    assert_eq!(books.get_book("yes").unwrap().bids[0].size, dec!(2));
}

#[test]
fn a_full_snapshot_can_restart_the_sequence() {
    let books = OrderBookManager::new(10);
    books.get_or_create_book("yes").unwrap();
    let mut processor = WsBookUpdateProcessor::new(2048);
    let mut restarted = snapshot("yes", 0);
    restarted["epoch"] = json!("b");
    restarted["timestamp"] = json!("1");
    let mut next = change("yes", 1, "2.456789");
    next["epoch"] = json!("b");
    let payload = json!([snapshot("yes", 41), restarted, changes(vec![next])]);
    let stats = processor.process_text(payload.to_string(), &books).unwrap();
    assert!(stats.resync_assets.is_empty());
    let book = books.get_book("yes").unwrap();
    assert_eq!(book.bids[0].size, dec!(2.456789));
    assert_eq!(
        book.ws_cursor,
        BookCursor::Sequenced {
            epoch: "b".into(),
            seq: 1
        }
    );
    assert_eq!(book.last_snapshot_timestamp_ms, 1);
}

#[test]
fn malformed_levels_do_not_advance_the_book() {
    let books = OrderBookManager::new(10);
    books.get_or_create_book("yes").unwrap();
    let mut processor = WsBookUpdateProcessor::new(2048);
    let mut process = |frame: Value| processor.process_text(frame.to_string(), &books);
    process(snapshot("yes", 3)).unwrap();
    let mut partial = snapshot("yes", 5);
    partial.as_object_mut().unwrap().remove("epoch");
    assert!(process(partial).is_err());
    let mut invalid = snapshot("yes", 5);
    invalid["bids"][0]["size"] = json!("0.0000001");
    assert!(process(invalid).is_err());
    assert!(process(changes(vec![change("yes", 4, "1"), change("yes", 5, "-1")])).is_err());
    assert_eq!(books.get_book("yes").unwrap().bids[0].size, dec!(5));
    assert_eq!(
        process(changes(vec![change("yes", 4, "2")]))
            .unwrap()
            .price_changes_applied,
        1
    );
}

#[cfg(feature = "stream")]
#[tokio::test]
async fn only_the_outcome_with_a_gap_is_resubscribed() {
    use futures::{SinkExt, StreamExt};
    use polyfill_rs::WebSocketStream;
    use std::time::Duration;
    use tokio_tungstenite::tungstenite::Message;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let peer = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(socket).await.unwrap();
        socket.next().await.unwrap().unwrap();
        for frame in [
            json!([snapshot("yes", 41), snapshot("no", 41)]),
            changes(vec![change("yes", 42, "10"), change("no", 42, "10")]),
            changes(vec![change("yes", 44, "11"), change("no", 43, "12")]),
        ] {
            socket.send(Message::Text(frame.to_string())).await.unwrap();
        }
        for op in ["unsubscribe", "subscribe"] {
            let frame = socket.next().await.unwrap().unwrap().into_text().unwrap();
            let frame: Value = serde_json::from_str(&frame).unwrap();
            assert_eq!(frame["operation"], op);
            assert_eq!(frame["assets_ids"], json!(["yes"]));
        }
        for frame in [
            changes(vec![change("yes", 45, "20")]),
            snapshot("yes", 45),
            changes(vec![change("yes", 46, "21")]),
        ] {
            socket.send(Message::Text(frame.to_string())).await.unwrap();
        }
    });
    let books = OrderBookManager::new(10);
    books.get_or_create_book("yes").unwrap();
    books.get_or_create_book("no").unwrap();
    let mut stream = WebSocketStream::new(&url);
    stream
        .subscribe_market_channel(vec!["yes".into(), "no".into()])
        .await
        .unwrap();
    let mut feed = stream.into_book_applier(&books, WsBookUpdateProcessor::new(2048));
    tokio::time::timeout(Duration::from_secs(5), async {
        assert_eq!(feed.next().await.unwrap().unwrap().book_messages, 2);
        assert_eq!(feed.next().await.unwrap().unwrap().price_changes_applied, 2);
        assert_eq!(feed.next().await.unwrap().unwrap().resync_assets, ["yes"]);
        assert!(books.get_book("yes").unwrap().bids.is_empty());
        assert_eq!(books.get_book("no").unwrap().bids[0].size, dec!(12));
        assert_eq!(feed.next().await.unwrap().unwrap().book_messages, 1);
        assert_eq!(feed.next().await.unwrap().unwrap().price_changes_applied, 1);
        assert_eq!(books.get_book("yes").unwrap().bids[0].size, dec!(21));
        peer.await.unwrap();
    })
    .await
    .unwrap();
}
