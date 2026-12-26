//! Local benchmark using dummy credentials and a loopback-only mock exchange.
//! Run both signers with `bash scripts/benchmark_orders.sh`. Append `--matrix`
//! to measure prepared and cached orders for both exchanges with full-size IDs.
//! `loopback` ends when the server receives the entire request. Matrix mode
//! also measures the submission portion alone (`signed-to-wire`) and the
//! full time from order construction through response decoding (`ack`).
//! Use `--direct` instead of `--matrix` to run those same cases over the
//! dedicated polyfill connection. The SDK always uses its own pooled client.
use polyfill_rs::{ApiCredentials, ClientConfig, ClobClient, Exchange, OrderArgs, Side};
use rust_decimal_macros::dec;
use std::{
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

const FULL_ID: &str =
    "88931920255225360704564730313838171857837118715172603866514937874856280153778";

#[derive(Default, Debug)]
struct Log {
    paths: Vec<&'static str>,
    posted: Option<Instant>,
    orders: Vec<serde_json::Value>,
}
type Trace = Arc<Mutex<Log>>;

fn take(trace: &Trace) -> Log {
    let mut trace = trace.lock().unwrap();
    std::mem::take(&mut *trace)
}

async fn connection(socket: TcpStream, trace: Trace) -> std::io::Result<()> {
    socket.set_nodelay(true)?;
    let mut stream = BufReader::new(socket);
    loop {
        let mut request = String::new();
        if stream.read_line(&mut request).await? == 0 {
            return Ok(());
        }
        let mut length = 0;
        loop {
            let mut line = String::new();
            if stream.read_line(&mut line).await? == 0 {
                return Ok(());
            }
            if line == "\r\n" {
                break;
            }
            if let Some(n) = line.to_lowercase().strip_prefix("content-length:") {
                length = n.trim().parse().unwrap();
            }
        }
        let mut body = vec![0u8; length];
        stream.read_exact(&mut body).await?;
        let now = Instant::now();
        let mut parts = request.split_whitespace();
        let method = parts.next().unwrap();
        let path = parts.next().unwrap();
        let (label, data) = match (method, path.split('?').next().unwrap()) {
            ("GET", "/version") => ("version", r#"{"version":2}"#),
            ("GET", "/tick-size") => ("tick", r#"{"minimum_tick_size":"0.01"}"#),
            ("GET", "/neg-risk") => ("risk", r#"{"neg_risk":false}"#),
            ("POST", "/order") => (
                "post",
                r#"{"success":true,"orderID":"order-1","status":"live","makingAmount":"100","takingAmount":"250","transactionsHashes":[],"tradeIds":[],"errorMsg":""}"#,
            ),
            _ => panic!("unexpected request {request}"),
        };
        {
            let mut log = trace.lock().unwrap();
            log.paths.push(label);
            if method == "POST" {
                log.posted = Some(now);
                let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
                log.orders.push(payload);
            }
        }
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{data}",
            data.len()
        );
        stream.write_all(response.as_bytes()).await?;
    }
}

async fn fixture() -> (ClobClient, Official, BenchmarkSigner, Trace) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", listener.local_addr().unwrap());
    let trace = Trace::default();
    let state = trace.clone();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(connection(socket, state.clone()));
        }
    });
    let client = ClobClient::from_config(ClientConfig {
        base_url,
        chain: 137,
        private_key: Some(format!("0x{}", "12".repeat(32))),
        api_credentials: Some(ApiCredentials {
            api_key: "ca274dac-39c5-43cb-9b21-da9b30526921".into(),
            secret: "dGVzdF9zZWNyZXRfa2V5XzEyMzQ1".into(),
            passphrase: "test_passphrase".into(),
        }),
        ..ClientConfig::default()
    })
    .unwrap();
    let signer = BenchmarkSigner::from_str(&format!("0x{}", "12".repeat(32)))
        .unwrap()
        .with_chain_id(Some(POLYGON));
    let creds = Credentials::new(
        Uuid::parse_str("ca274dac-39c5-43cb-9b21-da9b30526921").unwrap(),
        "dGVzdF9zZWNyZXRfa2V5XzEyMzQ1".to_owned(),
        "test_passphrase".to_owned(),
    );
    assert!(client.base_url.starts_with("http://127.0.0.1:"));
    let official = OfficialClient::new(&client.base_url, Config::default())
        .unwrap()
        .authentication_builder(&signer)
        .credentials(creds)
        .authenticate()
        .await
        .unwrap();
    (client, official, signer, trace)
}

#[cfg(not(feature = "native-signing"))]
use alloy_signer_local::PrivateKeySigner as BenchmarkSigner;
#[cfg(feature = "native-signing")]
use alloy_signer_local::Secp256k1Signer as BenchmarkSigner;
use polymarket_client_sdk_v2::{
    auth::{state::Authenticated, Credentials, Normal, Signer, Uuid},
    clob::{
        types::{OrderType as OfficialOrderType, Side as OfficialSide},
        Client as OfficialClient, Config,
    },
    types::U256,
    POLYGON,
};
use serde_json::Value;
use std::str::FromStr;
type Official = OfficialClient<Authenticated<Normal>>;
type Res<T> = Result<T, Box<dyn std::error::Error>>;

fn compare(a: &Value, b: &Value) {
    for key in [
        "tokenId",
        "side",
        "builder",
        "metadata",
        "signatureType",
        "expiration",
        "signer",
        "maker",
    ] {
        let left = &a["order"][key];
        let right = &b["order"][key];
        assert_eq!(
            left.to_string().to_ascii_lowercase(),
            right.to_string().to_ascii_lowercase(),
            "{key}"
        );
    }
    assert_eq!(a["orderType"], b["orderType"]);
    assert_eq!(a["owner"], b["owner"]);
    for key in ["postOnly", "deferExec"] {
        assert_eq!(
            a[key].as_bool().unwrap_or(false),
            b[key].as_bool().unwrap_or(false)
        );
    }
    for key in ["makerAmount", "takerAmount"] {
        assert!(a["order"][key].is_string());
        assert_eq!(a["order"][key], b["order"][key], "{key}");
    }
}

use polymarket_client_sdk_v2::clob::types::OrderPayload;
use std::hint::black_box;

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Res<()> {
    let mut args = std::env::args().skip(1);
    match (args.next().as_deref(), args.next()) {
        (None, None) => run(Exchange::V2, false, "123", "", false).await,
        (Some(mode @ ("--matrix" | "--direct")), None) => {
            let direct = mode == "--direct";
            if direct && !cfg!(feature = "direct-orders") {
                return Err("--direct requires the direct-orders feature".into());
            }
            for (exchange, cached, label) in [
                (Exchange::V2, false, "v2-prepared-"),
                (Exchange::V2, true, "v2-cached-"),
                (Exchange::V3, false, "v3-prepared-"),
                (Exchange::V3, true, "v3-cached-"),
            ] {
                run(exchange, cached, FULL_ID, label, direct).await?;
            }
            Ok(())
        },
        _ => Err("usage: order_latency [--matrix | --direct]".into()),
    }
}

async fn run(exchange: Exchange, cached: bool, id: &str, label: &str, direct: bool) -> Res<()> {
    let (client, official, signer, trace) = fixture().await;
    let client = client.for_exchange(exchange);
    #[cfg(feature = "direct-orders")]
    let mut connection = if direct {
        Some(
            client
                .open_order_connection(std::time::Duration::from_secs(5))
                .await?,
        )
    } else {
        None
    };
    let transport = if direct { "direct-" } else { "" };
    let token = U256::from_str(id)?;
    let price = dec!(0.5);
    let size = dec!(5);
    let args = OrderArgs::new(id, price, size, Side::BUY);
    let path = if cached {
        None
    } else {
        Some(client.prepare_order_path(id, None, None, None).await?)
    };
    let polyfill = || async {
        match &path {
            Some(path) => path.create_limit_order(Side::BUY, price, size, None),
            None => client.create_order(&args, None).await,
        }
    };
    let order = || {
        let builder = official.limit_order();
        match exchange {
            Exchange::V2 => builder.token_id(token),
            Exchange::V3 => builder.position_id(token),
        }
        .price(price)
        .size(size)
        .side(OfficialSide::Buy)
        .order_type(OfficialOrderType::GTC)
        .post_only(false)
        .build()
    };
    for _ in 0..128 {
        let order_result = polyfill().await?;
        let mut unsigned = order().await?;
        let msg = match (exchange, &mut unsigned.payload) {
            (Exchange::V2, OrderPayload::V2(msg)) | (Exchange::V3, OrderPayload::V3(msg)) => msg,
            _ => panic!("unexpected exchange version"),
        };
        msg.order.salt = U256::from(order_result.salt);
        msg.order.timestamp = U256::from_str(&order_result.timestamp)?;
        let signed = official.sign(&signer, unsigned).await?;
        assert_eq!(
            serde_json::to_value(&signed)?["order"]["signature"],
            order_result.signature
        );
    }
    eprintln!(
        "128 matching signatures. Setup requests {:?}",
        take(&trace).paths
    );
    let backend = if cfg!(feature = "native-signing") {
        "native"
    } else {
        "portable"
    };
    for (case, count) in [("build", 4000), ("loopback", 1200)] {
        // Refresh outside timed pairs so this measures cache hits even
        // on a machine that takes longer than the one-second cache lifetime.
        let mut warmed = Instant::now();
        // Alternate who goes first. Write the CSV after the timed loop.
        let post = case == "loopback";
        let stages = post && !label.is_empty();
        let mut results = Vec::with_capacity(count * if stages { 6 } else { 2 });
        for iteration in 0..count + 120 {
            if cached
                && (iteration == 0 || warmed.elapsed() >= std::time::Duration::from_millis(500))
            {
                assert!(take(&trace).paths.is_empty());
                warmed = Instant::now();
                client.prepare_order_path(id, None, None, None).await?;
                take(&trace);
            }
            let mut payloads = [Value::Null, Value::Null];
            for offset in 0..2 {
                let which = (iteration + offset) % 2;
                let start = Instant::now();
                let mut signed = start;
                match which {
                    0 => {
                        let order_result = polyfill().await?;
                        if post {
                            if stages {
                                signed = Instant::now();
                            }
                            #[cfg(feature = "direct-orders")]
                            let result = match &mut connection {
                                Some(socket) => socket.post_order(order_result, None).await?,
                                None => client.post_order(order_result, None).await?,
                            };
                            #[cfg(not(feature = "direct-orders"))]
                            let result = client.post_order(order_result, None).await?;
                            assert!(result.success);
                        } else {
                            black_box(order_result);
                        }
                    },
                    1 => {
                        let order_result = official.sign(&signer, order().await?).await?;
                        if post {
                            if stages {
                                signed = Instant::now();
                            }
                            assert!(official.post_order(order_result).await?.success)
                        } else {
                            black_box(order_result);
                        }
                    },
                    _ => unreachable!(),
                }
                let mut elapsed = start.elapsed();
                if post {
                    let mut info = take(&trace);
                    assert_eq!(info.paths, ["post"]);
                    // Stop at the last request byte received by the server.
                    let posted = info.posted.unwrap();
                    if stages && iteration >= 120 {
                        results.push(("ack", iteration, which, elapsed.as_nanos()));
                        results.push((
                            "signed-to-wire",
                            iteration,
                            which,
                            posted.duration_since(signed).as_nanos(),
                        ));
                    }
                    elapsed = posted.duration_since(start);
                    payloads[which] = info.orders.pop().unwrap();
                }
                if iteration >= 120 {
                    results.push((case, iteration, which, elapsed.as_nanos()));
                }
            }
            if post {
                compare(&payloads[0], &payloads[1]);
            }
        }
        assert!(take(&trace).paths.is_empty());
        for (step, iteration, which, elapsed) in results {
            let client = if which == 0 { "polyfill" } else { "official" };
            println!("{backend},{transport}{label}{step},{iteration},{client},{elapsed}");
        }
    }
    Ok(())
}
