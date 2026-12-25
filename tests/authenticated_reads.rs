//! Run with `bash scripts/check_authenticated_api.sh`. No credentials are created.
//! The signer address and existing L2 credentials suffice for every check.
use alloy_primitives::{Address, Signature, B256};
use alloy_signer::Signer;
use alloy_signer_local::PrivateKeySigner;
use chrono::Utc;
use polyfill_rs::{
    ApiCredentials, AssetType, BalanceAllowanceParams, ClientConfig, ClobClient, PolyfillError,
    TradeParams,
};
use std::time::Duration;

struct AddressOnly(Address);

#[async_trait::async_trait]
impl Signer for AddressOnly {
    fn address(&self) -> Address {
        self.0
    }
    fn chain_id(&self) -> Option<u64> {
        Some(137)
    }
    fn set_chain_id(&mut self, _: Option<u64>) {
        unreachable!()
    }
    async fn sign_hash(&self, _: &B256) -> alloy_signer::Result<Signature> {
        Err(alloy_signer::Error::other(
            "Signing disabled in account checks",
        ))
    }
}

// API errors may contain a response body. Never print it or the request.
fn checked<T>(operation: &str, result: polyfill_rs::Result<T>) -> T {
    match result {
        Ok(value) => value,
        Err(PolyfillError::Api { status, .. }) => panic!("{operation} returned HTTP {status}"),
        Err(error) => panic!("{operation} failed ({})", error.category()),
    }
}

fn account() -> ClobClient {
    // Read an explicitly selected file without modifying the process environment.
    let file = std::env::var_os("POLYFILL_AUTH_ENV").map(|path| {
        dotenvy::from_path_iter(path)
            .unwrap_or_else(|_| panic!("Cannot open POLYFILL_AUTH_ENV"))
            .collect::<Result<std::collections::HashMap<_, _>, _>>()
            .unwrap_or_else(|_| panic!("Cannot parse POLYFILL_AUTH_ENV"))
    });
    let get = |key: &str| {
        match &file {
            Some(values) => values.get(key).cloned(),
            None => std::env::var(key).ok(),
        }
        .filter(|v| !v.trim().is_empty())
    };
    let required = |key: &str| get(key).unwrap_or_else(|| panic!("Missing {key}"));
    let address = match get("POLYMARKET_ADDRESS") {
        Some(address) => address
            .parse()
            .unwrap_or_else(|_| panic!("Invalid signer address")),
        None if file.is_some() => required("POLYMARKET_PRIVATE_KEY")
            .parse::<PrivateKeySigner>()
            .unwrap_or_else(|_| panic!("Cannot derive signer address"))
            .address(),
        None => panic!("Missing POLYMARKET_ADDRESS"),
    };
    assert!(address != Address::ZERO, "Provide a signer address");
    let config = ClientConfig {
        api_credentials: Some(ApiCredentials {
            api_key: required("POLYMARKET_API_KEY"),
            secret: required("POLYMARKET_SECRET"),
            passphrase: required("POLYMARKET_PASSPHRASE"),
        }),
        signature_type: get("POLYMARKET_SIGNATURE_TYPE")
            .map(|s| s.parse().expect("Invalid signature type")),
        funder: get("POLYMARKET_FUNDER"),
        timeout: Some(Duration::from_secs(12)),
        ..Default::default()
    };
    checked(
        "Client configuration",
        ClobClient::from_signer(config, AddressOnly(address)),
    )
}

fn valid_balance(value: &serde_json::Value) -> bool {
    value["balance"]
        .as_str()
        .is_some_and(|s| s.parse::<rust_decimal::Decimal>().is_ok())
        && (value["allowances"].is_object() || value["allowance"].is_string())
}

async fn verify_http(c: &ClobClient) -> u64 {
    checked("Trading restrictions", c.closed_only_mode().await);
    checked("Open orders", c.get_orders(None, None).await);
    let now = Utc::now();
    let after = (now.timestamp() as u64).saturating_sub(3600);
    let fills = checked(
        "Trades",
        c.get_trades(
            Some(&TradeParams {
                id: None,
                market: None,
                asset_id: None,
                maker_address: None,
                before: None,
                after: Some(after),
            }),
            None,
        )
        .await,
    );
    for fill in fills {
        assert!(
            serde_json::from_value::<polyfill_rs::types::TradeMessage>(fill).is_ok(),
            "Incompatible trade response"
        );
    }
    let collateral = checked(
        "Collateral",
        c.get_balance_allowance(Some(BalanceAllowanceParams {
            asset_type: Some(AssetType::COLLATERAL),
            ..Default::default()
        }))
        .await,
    );
    assert!(valid_balance(&collateral), "Incompatible balance response");
    checked(
        "Earnings",
        c.earnings_for_user_for_day(now.date_naive(), None).await,
    );
    after
}

async fn verify(c: &ClobClient) {
    #[cfg(not(feature = "stream"))]
    verify_http(c).await;
    #[cfg(feature = "stream")]
    {
        use futures::TryStreamExt;
        use polyfill_rs::{AccountEvent, ReconnectConfig};
        let after = verify_http(c).await;
        let mut events = checked(
            "User channel",
            c.reconnecting_account(
                after,
                ReconnectConfig {
                    max_retries: 0,
                    ..Default::default()
                },
            ),
        );
        let event = checked("Account snapshot", events.try_next().await);
        assert!(
            matches!(event, Some(AccountEvent::Reconciled(_))),
            "No initial account snapshot"
        );
    }
}

#[tokio::test]
#[ignore = "Requires existing production credentials and explicit opt-in"]
async fn authenticated_reads() {
    assert!(
        std::env::var("POLYFILL_CHECK_AUTH").as_deref() == Ok("1"),
        "Use scripts/check_authenticated_api.sh"
    );
    tokio::time::timeout(Duration::from_secs(90), verify(&account()))
        .await
        .expect("Account reads exceeded 90 seconds");
}

#[test]
fn balance_check_rejects_error_bodies() {
    use serde_json::json;
    assert!(!valid_balance(&json!({"error":"unavailable"})));
    assert!(!valid_balance(
        &json!({"balance":"unknown","allowances":{}})
    ));
    assert!(valid_balance(&json!({"balance":"0","allowances":{}})));
}

#[tokio::test]
async fn account_probe_uses_signed_gets_with_existing_credentials() {
    use mockito::{Matcher, Server};
    let mut server = Server::new_async().await;
    let c = ClobClient::from_signer(
        ClientConfig {
            base_url: server.url(),
            api_credentials: Some(ApiCredentials {
                api_key: "test-key".into(),
                secret: "dGVzdA==".into(),
                passphrase: "example".into(),
            }),
            ..Default::default()
        },
        AddressOnly(Address::repeat_byte(1)),
    )
    .unwrap();
    let page = r#"{"data":[],"next_cursor":"LTE=","limit":100,"count":0}"#;
    let mut reads = Vec::new();
    for (endpoint, body) in [
        ("/auth/ban-status/closed-only", r#"{"closed_only":false}"#),
        ("/data/orders", page),
        ("/data/trades", page),
        ("/balance-allowance", r#"{"balance":"0","allowances":{}}"#),
        ("/rewards/user", page),
    ] {
        reads.push(
            server
                .mock("GET", endpoint)
                .match_query(Matcher::Any)
                .match_header("poly_api_key", "test-key")
                .match_header("poly_signature", Matcher::Any)
                .with_body(body)
                .create_async()
                .await,
        );
    }
    verify_http(&c).await;
    for read in reads {
        read.assert_async().await;
    }
}

#[test]
#[should_panic(expected = "Trades returned HTTP 503")]
fn non_auth_errors_also_fail_the_probe() {
    checked::<()>("Trades", Err(PolyfillError::api(503, "unavailable")));
}
