use super::*;

const PATH: &str = "/simplified-markets?next_cursor=MA==";
const FIRST: &str = "Sat, 26 Dec 2026 12:00:00 GMT";
const SECOND: &str = "Sat, 26 Dec 2026 12:00:30 GMT";

fn page(server: &mut Server, modified: &str, next: &str) -> mockito::Mock {
    server
        .mock("GET", PATH)
        .with_header("cache-control", "public, max-age=30")
        .with_header("last-modified", modified)
        .with_header("vary", "Origin, Accept-Encoding")
        .with_body(json!({"limit":1000, "count":0, "next_cursor":next, "data":[]}).to_string())
}

async fn seed(server: &mut Server, client: &ClobClient) {
    let first = page(server, FIRST, "old")
        .match_header("if-modified-since", Matcher::Missing)
        .create_async()
        .await;
    let response = client.get_simplified_markets(None).await.unwrap();
    assert_eq!(response.next_cursor.as_deref(), Some("old"));
    first.assert_async().await;
    first.remove_async().await;
}

#[tokio::test]
async fn validates_every_read_and_replaces_changed_pages() {
    let mut server = Server::new_async().await;
    let client = ClobClient::new(&server.url());
    seed(&mut server, &client).await;
    let changed = page(&mut server, SECOND, "new")
        .match_header("if-modified-since", FIRST)
        .create_async()
        .await;
    let response = client.get_simplified_markets(None).await.unwrap();
    assert_eq!(response.next_cursor.as_deref(), Some("new"));
    changed.assert_async().await;
    let unavailable = server
        .mock("GET", PATH)
        .match_header("if-modified-since", SECOND)
        .with_status(503)
        .create_async()
        .await;
    assert!(matches!(
        client.get_simplified_markets(None).await,
        Err(PolyfillError::Api { status: 503, .. })
    ));
    unavailable.assert_async().await;
}

#[tokio::test]
async fn mismatched_304_requires_a_full_read() {
    let mut server = Server::new_async().await;
    let client = ClobClient::new(&server.url());
    seed(&mut server, &client).await;
    let changed = server
        .mock("GET", PATH)
        .match_header("if-modified-since", FIRST)
        .with_status(304)
        .with_header("cache-control", "public")
        .with_header("last-modified", SECOND)
        .create_async()
        .await;
    let full = page(&mut server, SECOND, "updated")
        .match_header("if-modified-since", Matcher::Missing)
        .create_async()
        .await;
    let response = client.get_simplified_markets(None).await.unwrap();
    assert_eq!(response.next_cursor.as_deref(), Some("updated"));
    changed.assert_async().await;
    full.assert_async().await;
}

#[tokio::test]
async fn never_sends_a_validator_for_a_different_cursor_or_host() {
    let mut server = Server::new_async().await;
    let mut other = Server::new_async().await;
    let mut client = ClobClient::new(&server.url());
    seed(&mut server, &client).await;
    let cursor = server
        .mock("GET", "/simplified-markets?next_cursor=abc")
        .match_header("if-modified-since", Matcher::Missing)
        .with_status(400)
        .create_async()
        .await;
    assert!(client.get_simplified_markets(Some("abc")).await.is_err());
    cursor.assert_async().await;
    client.base_url = other.url();
    seed(&mut other, &client).await;
}

#[tokio::test]
async fn skips_uncacheable_pages_and_invalid_validators() {
    let mut server = Server::new_async().await;
    for (policy, vary, stamp) in [
        ("public, no-store", "Origin", FIRST),
        ("private", "Origin", FIRST),
        ("public", "*", FIRST),
        ("public", "Authorization", FIRST),
        ("public", "Origin", "invalid"),
    ] {
        let client = ClobClient::new(&server.url());
        let m = server
            .mock("GET", PATH)
            .match_header("if-modified-since", Matcher::Missing)
            .with_header("cache-control", policy)
            .with_header("last-modified", stamp)
            .with_header("vary", vary)
            .with_body(r#"{"count":0,"limit":1000,"data":[]}"#)
            .expect(2)
            .create_async()
            .await;
        for _ in 0..2 {
            client.get_simplified_markets(None).await.unwrap();
        }
        m.assert_async().await;
        m.remove_async().await;
    }
}

#[tokio::test]
async fn malformed_and_oversized_responses_are_not_reused() {
    let mut server = Server::new_async().await;
    let client = ClobClient::new(&server.url());
    let malformed = page(&mut server, FIRST, "old")
        .with_body("{")
        .create_async()
        .await;
    assert!(matches!(
        client.get_simplified_markets(None).await,
        Err(PolyfillError::Parse { .. })
    ));
    malformed.assert_async().await;
    malformed.remove_async().await;
    let oversized = page(&mut server, FIRST, "old")
        .match_header("if-modified-since", Matcher::Missing)
        .with_body(format!(
            r#"{{"count":0,"limit":1,"data":[],"extra":"{}"}}"#,
            "x".repeat(1024 * 1024)
        ))
        .create_async()
        .await;
    client.get_simplified_markets(None).await.unwrap();
    oversized.assert_async().await;
    oversized.remove_async().await;
    seed(&mut server, &client).await;
}

fn pool(origin: &str) -> reqwest::Client {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(reqwest::header::ORIGIN, origin.parse().unwrap());
    reqwest::Client::builder()
        .no_proxy()
        .default_headers(headers)
        .build()
        .unwrap()
}

#[tokio::test]
async fn different_origins_with_the_same_timestamp_have_distinct_pages() {
    let mut server = Server::new_async().await;
    let mut first = ClobClient::new(&server.url());
    first.http_client = pool("https://one.example");
    let mut second = first.clone();
    second.http_client = pool("https://two.example");
    let first_page = page(&mut server, FIRST, "one")
        .match_header("origin", "https://one.example")
        .create_async()
        .await;
    let second_page = page(&mut server, FIRST, "two")
        .match_header("origin", "https://two.example")
        .match_header("if-modified-since", Matcher::Missing)
        .create_async()
        .await;
    let one = first.get_simplified_markets(None).await.unwrap();
    assert_eq!(one.next_cursor.as_deref(), Some("one"));
    let two = second.get_simplified_markets(None).await.unwrap();
    assert_eq!(two.next_cursor.as_deref(), Some("two"));
    first_page.assert_async().await;
    second_page.assert_async().await;
}

#[tokio::test]
async fn replacing_the_http_client_requires_a_fresh_body() {
    let mut server = Server::new_async().await;
    let mut client = ClobClient::new(&server.url());
    seed(&mut server, &client).await;
    client.http_client = pool("https://other.example");
    let conditional = server
        .mock("GET", PATH)
        .match_header("origin", "https://other.example")
        .match_header("if-modified-since", FIRST)
        .with_status(304)
        .with_header("cache-control", "public")
        .with_header("vary", "Origin, Accept-Encoding")
        .with_header("last-modified", FIRST)
        .create_async()
        .await;
    let full = page(&mut server, FIRST, "other")
        .match_header("origin", "https://other.example")
        .match_header("if-modified-since", Matcher::Missing)
        .create_async()
        .await;
    let response = client.get_simplified_markets(None).await.unwrap();
    assert_eq!(response.next_cursor.as_deref(), Some("other"));
    conditional.assert_async().await;
    full.assert_async().await;
}

#[tokio::test]
async fn reuses_a_revalidated_page_on_a_warm_connection() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    // mockito closes each connection. Keep one socket open for both reads.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let client = ClobClient::new(&format!("http://{}", listener.local_addr().unwrap()));
    let server = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.unwrap();
        drop(listener);
        let mut socket = BufReader::new(socket);
        let page = r#"{"limit":1000,"count":0,"next_cursor":"old","data":[]}"#;
        for (status, body) in [("200 OK", page), ("304 Not Modified", "")] {
            let mut headers = String::new();
            while !headers.ends_with("\r\n\r\n") {
                assert_ne!(socket.read_line(&mut headers).await.unwrap(), 0);
            }
            assert_eq!(
                headers.to_ascii_lowercase().contains("if-modified-since:"),
                body.is_empty()
            );
            let reply = format!(
                "HTTP/1.1 {status}\r\nCache-Control: public\r\nLast-Modified: {FIRST}\r\nVary: Origin, Accept-Encoding\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(reply.as_bytes()).await.unwrap();
        }
    });
    for cursor in [None, Some("MA==")] {
        let page = client.get_simplified_markets(cursor).await.unwrap();
        assert_eq!(page.next_cursor.as_deref(), Some("old"));
    }
    server.await.unwrap();
}

#[test]
fn cursor_padding_is_literal_and_other_characters_are_escaped() {
    let client = ClobClient::new("https://example.org");
    for (cursor, expected) in [
        (None, "MA=="),
        (Some("MA=="), "MA=="),
        (Some("MTA="), "MTA="),
        (Some("abc-_123"), "abc-_123"),
        (Some("A/+= &"), "A%2F%2B%3D+%26"),
        (Some("a&b=#="), "a%26b%3D%23%3D"),
        (Some("%3D="), "%253D%3D"),
    ] {
        let req = client.simplified_markets_request(cursor).build().unwrap();
        let url = req.url();
        assert_eq!(url.query().unwrap(), format!("next_cursor={expected}"));
        assert_eq!(url.query_pairs().count(), 1);
        assert_eq!(
            url.query_pairs().next().unwrap().1,
            cursor.unwrap_or("MA==")
        );
    }
}
