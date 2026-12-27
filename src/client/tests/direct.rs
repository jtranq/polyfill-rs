use super::*;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

const TIMEOUT: Duration = Duration::from_secs(3);
const OK: &str =
    r#"{"success":true,"orderID":"ok","status":"live","makingAmount":"100","takingAmount":"250"}"#;

async fn fixture() -> (ClobClient, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    (create_test_client_with_l2_auth(&base), listener)
}

async fn read_order(socket: &mut BufReader<TcpStream>, path: &str) {
    let mut line = String::new();
    socket.read_line(&mut line).await.unwrap();
    assert_eq!(line, format!("POST {path} HTTP/1.1\r\n"));
    let mut headers = std::collections::HashMap::new();
    loop {
        line.clear();
        assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
        if line == "\r\n" {
            break;
        }
        let (name, value) = line.split_once(':').unwrap();
        headers.insert(name.to_lowercase(), value.trim().to_owned());
    }
    assert_eq!(
        headers["host"],
        socket.get_ref().local_addr().unwrap().to_string()
    );
    assert_eq!(headers["poly_api_key"], "test_key");
    assert_eq!(headers["poly_passphrase"], "test_passphrase");
    let mut body = vec![0; headers["content-length"].parse().unwrap()];
    socket.read_exact(&mut body).await.unwrap();
    let signature = crate::auth::build_hmac_signature_bytes(
        b"test_secret_key_12345",
        headers["poly_timestamp"].parse().unwrap(),
        "POST",
        path,
        Some(&body),
    )
    .unwrap();
    assert_eq!(headers["poly_signature"], signature);
    let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload.is_array(), path == "/orders");
}

#[tokio::test]
async fn single_and_batch_share_one_socket_and_handle_the_final_reply() {
    let (client, listener) = fixture().await;
    let mut conn = client.open_order_connection(TIMEOUT).await.unwrap();
    let (socket, _) = listener.accept().await.unwrap();
    drop(listener);
    let server = tokio::spawn(async move {
        let mut socket = BufReader::new(socket);
        read_order(&mut socket, "/order").await;
        // Split the response into chunks so receiving headers isn't enough.
        let head = format!(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{:x}\r\n",
            OK.len()
        );
        socket.write_all(head.as_bytes()).await.unwrap();
        tokio::task::yield_now().await;
        socket
            .write_all(format!("{OK}\r\n0\r\n\r\n").as_bytes())
            .await
            .unwrap();
        read_order(&mut socket, "/orders").await;
        let body = format!("[{OK},{OK}]");
        let reply = format!(
            "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        );
        socket.write_all(reply.as_bytes()).await.unwrap();
    });
    let (order, options) = batch_entry();
    assert!(conn.post_order(order.clone(), None).await.is_err());
    assert!(conn.post_orders(vec![]).await.is_err());
    assert!(!conn.is_closed());
    assert!(
        conn.post_order(order, Some(&options))
            .await
            .unwrap()
            .success
    );
    let result = conn
        .post_orders(vec![batch_entry(), batch_entry()])
        .await
        .unwrap();
    assert_eq!(result.len(), 2);
    assert!(result.iter().all(|row| row.success));
    server.await.unwrap();
    assert!(conn.is_closed());
}

#[tokio::test]
async fn cancelled_submissions_cannot_consume_a_late_reply_or_replay() {
    let (client, listener) = fixture().await;
    let mut conn = client.open_order_connection(TIMEOUT).await.unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let mut socket = BufReader::new(stream);
    let (order, options) = batch_entry();
    tokio::select! {
        _ = read_order(&mut socket, "/order") => {}
        result = conn.post_order(order.clone(), Some(&options)) => panic!("unexpected result: {result:?}"),
    }
    assert!(conn.is_closed());
    assert!(conn.post_order(order, Some(&options)).await.is_err());
    assert_eq!(socket.read(&mut [0u8]).await.unwrap(), 0);
    assert!(futures::poll!(Box::pin(listener.accept())).is_pending());
}

#[tokio::test]
async fn interrupted_acknowledgements_and_timeouts_retire_the_connection() {
    for partial in [true, false] {
        let (client, listener) = fixture().await;
        let mut conn = client
            .open_order_connection(Duration::from_secs(1))
            .await
            .unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = BufReader::new(stream);
        let (order, options) = batch_entry();
        let mut submission = Box::pin(conn.post_order(order, Some(&options)));
        tokio::select! {
            _ = read_order(&mut socket, "/order") => {}
            result = &mut submission => panic!("unexpected result: {result:?}"),
        }
        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 50\r\n\r\n{")
            .await
            .unwrap();
        if partial {
            socket.shutdown().await.unwrap();
        } else {
            tokio::time::pause();
            tokio::time::advance(TIMEOUT).await;
        }
        let error = submission.await.unwrap_err();
        if !partial {
            assert!(matches!(error, PolyfillError::Timeout { .. }));
        }
        assert!(conn.is_closed());
    }
}

#[tokio::test]
async fn direct_restrictions_keep_the_server_delay_and_never_follow_redirects() {
    let mut server = Server::new_async().await;
    let client = create_test_client_with_l2_auth(&server.url());
    for status in [425, 307] {
        let mock = server
            .mock("POST", "/order")
            .with_status(status)
            .with_header("Retry-After", "7")
            .with_header("Location", "/unexpected")
            .expect(1)
            .create_async()
            .await;
        let mut conn = client.open_order_connection(TIMEOUT).await.unwrap();
        let (order, options) = batch_entry();
        let err = conn.post_order(order, Some(&options)).await.unwrap_err();
        if status == 425 {
            assert!(matches!(
                err,
                PolyfillError::TradingRestricted { status: 425, .. }
            ));
            assert_eq!(err.retry_delay(), Some(Duration::from_secs(7)));
        } else {
            assert!(matches!(err, PolyfillError::Api { status: 307, .. }));
        }
        mock.assert_async().await;
        server.reset();
    }
}

#[tokio::test]
async fn direct_order_rejections_invalidate_prepared_paths() {
    let mut server = Server::new_async().await;
    let client = create_test_client_with_l2_auth(&server.url());
    let tick = server
        .mock("GET", "/tick-size?token_id=123")
        .with_body(r#"{"minimum_tick_size":"0.01"}"#)
        .create_async()
        .await;
    let risk = server
        .mock("GET", "/neg-risk?token_id=123")
        .with_body(r#"{"neg_risk":false}"#)
        .create_async()
        .await;
    let post = server
        .mock("POST", "/order")
        .with_status(400)
        .expect(1)
        .create_async()
        .await;
    let path = client
        .prepare_order_path("123", None, None, None)
        .await
        .unwrap();
    let mut conn = client.open_order_connection(TIMEOUT).await.unwrap();
    let sign = || path.create_limit_order(Side::BUY, Decimal::new(5, 1), Decimal::TEN, None);
    assert!(matches!(
        conn.post_order(sign().unwrap(), None).await,
        Err(PolyfillError::Api { status: 400, .. })
    ));
    assert!(sign().is_err());
    tick.assert_async().await;
    risk.assert_async().await;
    post.assert_async().await;
}

#[tokio::test]
async fn direct_orders_require_https_except_on_loopback() {
    for url in [
        "http://example.org",
        "https://user@example.org",
        "https://example.org?foo",
        "https://example.org#frag",
    ] {
        let client = ClobClient::new(url);
        assert!(matches!(
            client.open_order_connection(TIMEOUT).await,
            Err(PolyfillError::Config { .. })
        ));
    }
}

#[tokio::test]
async fn public_reads_preserve_queries_and_share_the_socket_with_submissions() {
    use std::io::Write;
    let (client, listener) = fixture().await;
    let mut conn = client.open_order_connection(TIMEOUT).await.unwrap();
    let (socket, _) = listener.accept().await.unwrap();
    drop(listener);
    let server = tokio::spawn(async move {
        let mut socket = BufReader::new(socket);
        let mut line = String::new();
        for (target, body) in [
            (
                "/simplified-markets?next_cursor=A%2F%2B%3D+%26",
                r#"{"count":0,"limit":1000,"next_cursor":"END","data":[]}"#.to_owned(),
            ),
            ("/book?token_id=123", market_order_book().to_string()),
        ] {
            line.clear();
            socket.read_line(&mut line).await.unwrap();
            assert_eq!(line, format!("GET {target} HTTP/1.1\r\n"));
            let mut gzip = false;
            loop {
                line.clear();
                assert_ne!(socket.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                let header = line.to_ascii_lowercase();
                gzip |= header.trim() == "accept-encoding: gzip";
                assert!(!header.starts_with("poly_"));
            }
            assert!(gzip);
            let mut encoder =
                flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            encoder.write_all(body.as_bytes()).unwrap();
            let encoded = encoder.finish().unwrap();
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\n\r\n",
                encoded.len()
            );
            socket.write_all(head.as_bytes()).await.unwrap();
            socket.write_all(&encoded).await.unwrap();
        }
        read_order(&mut socket, "/order").await;
        let reply = format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{OK}",
            OK.len()
        );
        socket.write_all(reply.as_bytes()).await.unwrap();
    });
    let page = conn.get_simplified_markets(Some("A/+= &")).await.unwrap();
    assert_eq!(page.next_cursor.as_deref(), Some("END"));
    assert_eq!(conn.get_order_book("123").await.unwrap().asset_id, "123");
    let (order, options) = batch_entry();
    assert!(
        conn.post_order(order, Some(&options))
            .await
            .unwrap()
            .success
    );
    server.await.unwrap();
}

#[tokio::test]
async fn direct_books_invalidate_prepared_orders_and_http_errors_retire_the_socket() {
    let mut server = Server::new_async().await;
    let client = create_test_client_with_l2_auth(&server.url());
    let tick = server
        .mock("GET", "/tick-size?token_id=123")
        .with_body(r#"{"minimum_tick_size":"0.01"}"#)
        .create_async()
        .await;
    let risk = server
        .mock("GET", "/neg-risk?token_id=123")
        .with_body(r#"{"neg_risk":false}"#)
        .create_async()
        .await;
    let book = server
        .mock("GET", "/book?token_id=123")
        .with_body(market_order_book().to_string())
        .create_async()
        .await;
    let page = server
        .mock("GET", "/simplified-markets?next_cursor=MA%3D%3D")
        .with_status(503)
        .with_header("Retry-After", "30")
        .expect(1)
        .create_async()
        .await;
    let path = client
        .prepare_order_path("123", None, None, None)
        .await
        .unwrap();
    let sign = || path.create_limit_order(Side::BUY, Decimal::new(5, 1), Decimal::TEN, None);
    assert!(sign().is_ok());
    let mut conn = client.open_order_connection(TIMEOUT).await.unwrap();
    assert!(conn.get_order_book("123").await.unwrap().neg_risk);
    assert!(sign().is_err());
    let mut conn = client.open_order_connection(TIMEOUT).await.unwrap();
    let error = conn.get_simplified_markets(None).await.unwrap_err();
    assert!(
        matches!(error, PolyfillError::Api { status: 503, .. }),
        "{error:?}"
    );
    assert_eq!(error.retry_delay(), Some(Duration::from_secs(30)));
    assert!(conn.is_closed());
    for mock in [tick, risk, book, page] {
        mock.assert_async().await;
    }
}
