//! High-performance Rust client for Polymarket
//!
//! This module provides a production-ready client for interacting with
//! Polymarket, optimized for high-frequency trading environments.

pub mod access;
#[cfg(feature = "direct-orders")]
mod direct;
#[cfg(feature = "direct-orders")]
pub use direct::OrderConnection;
pub mod gamma;
mod local_book;
mod market_pages;
use crate::types::{MarketAmountUnit, MarketOrderInput};
use local_book::MarketInputs;
pub use local_book::PreparedMarketOrderPath;
pub(crate) mod metadata;

use metadata::{Cache, Snapshot, TokenCache};
use std::sync::Arc;

use crate::auth::{
    create_l2_headers, create_l2_headers_with_body_bytes, ClientSigner, OrderEndpoint,
    PreparedApiCredentials,
};
use crate::errors::{PolyfillError, Result};
use crate::http_config::{create_colocated_client, create_internet_client, prewarm_connections};
use crate::orders::Exchange;
use crate::types::{
    BuilderFeeRateResponse, CancelOrdersResponse, ClientConfig, ClobMarketInfo, CreateOrderOptions,
    MarketOrderArgs, OrderArgs, OrderType, PostOrder, PostOrderOptions, PostOrderResponse, Side,
    SignedOrderRequest,
};
use alloy_primitives::{Address, U256};
use alloy_signer_local::PrivateKeySigner;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, ACCEPT, CONTENT_TYPE, USER_AGENT};
use reqwest::Client;
use reqwest::{Method, RequestBuilder, Response};
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::net::{IpAddr, SocketAddr};
use std::str::FromStr;
use std::time::Duration;

pub mod data;
mod heartbeat;
pub mod history;
pub mod public;
pub mod rewards;

// Re-export types for compatibility
pub use crate::types::{ApiCredentials as ApiCreds, MarketOrderArgs as ClientMarketOrderArgs};

#[derive(Serialize)]
struct TokenRequest<'a> {
    token_id: &'a str,
}

#[derive(Serialize)]
struct PriceRequest<'a> {
    token_id: &'a str,
    side: &'a str,
}

fn polymarket_default_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        USER_AGENT,
        HeaderValue::from_static(concat!("polyfill-rs/", env!("CARGO_PKG_VERSION"))),
    );
    headers.insert(ACCEPT, HeaderValue::from_static("*/*"));
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    headers
}

fn build_http_client(
    host: &str,
    timeout: Option<Duration>,
    max_connections: Option<usize>,
) -> Client {
    let max_connections = max_connections.unwrap_or(10);
    let mut builder = reqwest::ClientBuilder::new()
        .no_proxy()
        .default_headers(polymarket_default_headers())
        // Adaptive flow control overrides both windows and stalls large first responses.
        .http2_initial_stream_window_size(512 * 1024)
        .http2_initial_connection_window_size(2 * 1024 * 1024)
        .tcp_nodelay(true)
        .pool_max_idle_per_host(max_connections)
        .pool_idle_timeout(Duration::from_secs(90));

    if let Some(timeout) = timeout {
        builder = builder.timeout(timeout);
    }

    if let Ok(resolve_ip) = std::env::var("POLYMARKET_RESOLVE_IP") {
        if let Ok(ip) = resolve_ip.parse::<IpAddr>() {
            if let Some(hostname) = extract_hostname(host) {
                builder = builder.resolve(hostname, SocketAddr::new(ip, 443));
            }
        }
    }

    builder.build().unwrap_or_else(|_| {
        reqwest::ClientBuilder::new()
            .no_proxy()
            .default_headers(polymarket_default_headers())
            .build()
            .expect("Failed to build reqwest client")
    })
}

fn extract_hostname(host: &str) -> Option<&str> {
    host.trim_start_matches("https://")
        .trim_start_matches("http://")
        .split('/')
        .next()
        .and_then(|authority| authority.split(':').next())
        .filter(|hostname| !hostname.is_empty())
}

/// Main client for interacting with Polymarket API
#[derive(Clone)]
pub struct ClobClient {
    pub http_client: Client,
    pub base_url: String,
    gamma_url: String,
    data_url: String,
    chain_id: u64,
    exchange: Exchange,
    heartbeat_sender: Arc<tokio::sync::Mutex<()>>,
    signer: Option<ClientSigner>,
    api_creds: Option<PreparedApiCredentials>,
    builder_code: Option<String>,
    order_builder: Option<crate::orders::OrderBuilder>,
    pub(crate) order_metadata: Arc<TokenCache>,
    order_metadata_ttl: Duration,
    market_fees: Arc<Cache<Option<crate::types::ClobFeeDetails>>>,
    builder_fees: Arc<Cache<u32>>,
    fee_cache_ttl: Duration,
    market_page: market_pages::PageCache,
    #[allow(dead_code)]
    connection_manager: Option<std::sync::Arc<crate::connection_manager::ConnectionManager>>,
}

struct ResolvedOptions {
    options: CreateOrderOptions,
    tick: Snapshot<Decimal>,
    risk: Option<Snapshot<bool>>,
}

#[derive(Default)]
struct ClientAuthConfig {
    signer: Option<ClientSigner>,
    api_creds: Option<PreparedApiCredentials>,
    builder_code: Option<String>,
    sig_type: Option<crate::orders::SigType>,
    funder: Option<Address>,
}

impl ClobClient {
    /// Check status before decoding any success payload and retain only a small
    /// error body excerpt, even when the upstream response is unexpectedly large.
    async fn ensure_success(mut response: Response) -> Result<Response> {
        let status = response.status();
        if status.is_success() {
            return Ok(response);
        }

        let retry_after = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| {
                value
                    .parse::<u64>()
                    .ok()
                    .map(Duration::from_secs)
                    .or_else(|| {
                        chrono::DateTime::parse_from_rfc2822(value)
                            .ok()
                            .map(|date| {
                                date.signed_duration_since(chrono::Utc::now())
                                    .to_std()
                                    .unwrap_or_default()
                            })
                    })
            });
        let (excerpt, truncated) = Self::error_excerpt(&mut response).await;
        let mut message = format!("HTTP {status}");
        if !excerpt.is_empty() {
            message.push_str(": ");
            message.push_str(&excerpt);
        }
        if truncated {
            message.push_str(" [truncated]");
        }
        // A generic gateway error gives no evidence that submission was rejected.
        let trading_request = matches!(
            response.url().path().rsplit('/').next(),
            Some("order" | "orders" | "cancel-all" | "cancel-market-orders")
        );
        if trading_request && status == reqwest::StatusCode::TOO_EARLY {
            return Err(PolyfillError::TradingRestricted {
                status: status.as_u16(),
                restriction: crate::TradingRestriction::Restarting,
                retry_after,
                message,
            });
        }
        if trading_request && status == reqwest::StatusCode::SERVICE_UNAVAILABLE {
            if let Ok(body) = serde_json::from_str::<Value>(&excerpt) {
                if let Some(restriction) = crate::TradingRestriction::from_response(
                    body["code"].as_str(),
                    body["error"].as_str().unwrap_or_default(),
                ) {
                    return Err(PolyfillError::TradingRestricted {
                        status: status.as_u16(),
                        restriction,
                        retry_after: retry_after.or_else(|| {
                            body["retry_after_seconds"]
                                .as_u64()
                                .map(Duration::from_secs)
                        }),
                        message,
                    });
                }
            }
        }
        if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
            Err(PolyfillError::RateLimit {
                message,
                retry_after,
            })
        } else {
            Err(PolyfillError::Api {
                status: status.as_u16(),
                message,
                error_code: None,
                retry_after,
            })
        }
    }

    async fn error_excerpt(response: &mut Response) -> (String, bool) {
        const MAX_ERROR_BODY_BYTES: usize = 4096;
        let mut body = Vec::new();
        while body.len() < MAX_ERROR_BODY_BYTES {
            // A body read failure must not hide the HTTP failure we already received.
            match response.chunk().await {
                Ok(Some(chunk)) => {
                    let keep = chunk.len().min(MAX_ERROR_BODY_BYTES - body.len());
                    body.extend_from_slice(&chunk[..keep]);
                },
                Ok(None) | Err(_) => break,
            }
        }
        let mut excerpt = String::from_utf8_lossy(&body).into_owned();
        let mut end = excerpt.len().min(MAX_ERROR_BODY_BYTES);
        while !excerpt.is_char_boundary(end) {
            end -= 1;
        }
        excerpt.truncate(end);
        (excerpt, body.len() == MAX_ERROR_BODY_BYTES)
    }

    async fn parse_json_response<T>(response: Response) -> Result<T>
    where
        T: DeserializeOwned,
    {
        let bytes = response
            .bytes()
            .await
            .map_err(|e| PolyfillError::network(format!("Failed to read response body: {e}"), e))?;
        crate::decode::fast_parse::parse_json_body(bytes)
    }

    fn build_client(
        host: &str,
        chain_id: u64,
        http_client: Client,
        auth: ClientAuthConfig,
    ) -> Self {
        let connection_manager = Some(std::sync::Arc::new(
            crate::connection_manager::ConnectionManager::new(
                http_client.clone(),
                host.to_string(),
            ),
        ));

        let order_builder = auth.signer.clone().map(|signer| {
            crate::orders::OrderBuilder::from_client_signer(signer, auth.sig_type, auth.funder)
        });

        Self {
            http_client,
            base_url: host.to_string(),
            gamma_url: "https://gamma-api.polymarket.com".into(),
            data_url: "https://data-api.polymarket.com".into(),
            chain_id,
            exchange: Exchange::V2,
            heartbeat_sender: Default::default(),
            signer: auth.signer,
            api_creds: auth.api_creds,
            builder_code: auth.builder_code,
            order_builder,
            order_metadata: Arc::default(),
            order_metadata_ttl: Duration::from_secs(1),
            market_fees: Arc::default(),
            builder_fees: Arc::default(),
            fee_cache_ttl: Duration::ZERO,
            market_page: Default::default(),
            connection_manager,
        }
    }

    /// Create a client with a reusable connection pool and fixed HTTP/2 receive windows.
    /// Connection prewarming is explicit through [`ClobClient::prewarm_connections`].
    pub fn new(host: &str) -> Self {
        let http_client = build_http_client(host, None, None);
        Self::build_client(host, 137, http_client, ClientAuthConfig::default())
    }

    /// Use a different HTTP client while sharing order metadata and fee caches.
    /// The returned client retains the same credentials and has its own keepalive worker.
    /// The supplied HTTP client controls timeouts, proxies and default headers.
    ///
    /// Build a fresh pool to keep bulk downloads off the trading connection.
    /// Cloning a reqwest client would reuse the same pool.
    ///
    /// ```no_run
    /// # async fn example(trading: &polyfill_rs::ClobClient) -> polyfill_rs::errors::Result<()> {
    /// let pool = polyfill_rs::http_config::create_optimized_client()?;
    /// let markets = trading.with_http_client(pool);
    /// let page = markets.get_simplified_markets(None).await?;
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn with_http_client(&self, http_client: Client) -> Self {
        let manager = crate::connection_manager::ConnectionManager::new(
            http_client.clone(),
            self.base_url.clone(),
        );
        Self {
            http_client,
            connection_manager: Some(Arc::new(manager)),
            ..self.clone()
        }
    }

    /// Use this exchange for all orders signed by the returned client. Connections,
    /// metadata, fee caches and the heartbeat sender are shared with the original.
    /// Choose once per market with `client.for_exchange(market.exchange()?)`.
    /// For Exchange V3 pass the position ID wherever a token ID is expected.
    #[must_use]
    pub fn for_exchange(&self, exchange: Exchange) -> Self {
        let mut client = self.clone();
        client.exchange = exchange;
        client.order_builder = client
            .order_builder
            .map(|builder| builder.with_exchange(exchange));
        client
    }

    /// Create a client from config. Orders default to Exchange V2.
    pub fn from_config(config: ClientConfig) -> Result<Self> {
        let signer = match config.private_key.as_deref() {
            Some(private_key) => Some(
                private_key
                    .parse::<PrivateKeySigner>()
                    .map_err(|e| PolyfillError::config(format!("Invalid private key: {e}")))?,
            ),
            None => None,
        };

        Self::with_signer_config(config, signer.map(ClientSigner::Local))
    }

    /// Use an Alloy signer such as a remote KMS signer for L1 authentication and orders.
    /// Leave `config.private_key` unset. Supply L2 credentials or derive them as usual.
    /// The signer must sign a precomputed EIP-712 digest without a message prefix.
    pub fn from_signer<S>(config: ClientConfig, signer: S) -> Result<Self>
    where
        S: alloy_signer::Signer + Send + Sync + 'static,
    {
        if config.private_key.is_some() {
            return Err(PolyfillError::config("Specify only one signing source"));
        }
        if signer.chain_id().is_some_and(|id| id != config.chain) {
            return Err(PolyfillError::config("Signer and client chains differ"));
        }
        Self::with_signer_config(config, Some(ClientSigner::External(Arc::new(signer))))
    }

    fn with_signer_config(config: ClientConfig, signer: Option<ClientSigner>) -> Result<Self> {
        let sig_type = config
            .signature_type
            .map(crate::orders::sig_type_from_u8)
            .transpose()?;
        let explicit_funder = config
            .funder
            .as_deref()
            .map(Address::from_str)
            .transpose()
            .map_err(|e| PolyfillError::config(format!("Invalid funder address: {e}")))?;
        let funder = match (&signer, sig_type) {
            (Some(signer), Some(sig_type)) => crate::orders::resolve_funder(
                signer.address(),
                config.chain,
                sig_type,
                explicit_funder,
            )?,
            _ => explicit_funder,
        };

        let http_client =
            build_http_client(&config.base_url, config.timeout, config.max_connections);

        Ok(Self::build_client(
            &config.base_url,
            config.chain,
            http_client,
            ClientAuthConfig {
                signer,
                api_creds: config
                    .api_credentials
                    .map(PreparedApiCredentials::try_new)
                    .transpose()?,
                builder_code: config.builder_code,
                sig_type,
                funder,
            },
        ))
    }

    /// Create a client optimized for co-located environments
    pub fn new_colocated(host: &str) -> Self {
        let http_client = create_colocated_client().unwrap_or_else(|_| {
            reqwest::ClientBuilder::new()
                .no_proxy()
                .build()
                .expect("Failed to build reqwest client")
        });
        Self::build_client(host, 137, http_client, ClientAuthConfig::default())
    }

    /// Create a client optimized for internet connections
    pub fn new_internet(host: &str) -> Self {
        let http_client = create_internet_client().unwrap_or_else(|_| {
            reqwest::ClientBuilder::new()
                .no_proxy()
                .build()
                .expect("Failed to build reqwest client")
        });
        Self::build_client(host, 137, http_client, ClientAuthConfig::default())
    }

    /// Create a client with L1 headers (for authentication)
    #[deprecated(note = "Use ClobClient::from_config(ClientConfig) for authenticated clients")]
    pub fn with_l1_headers(host: &str, private_key: &str, chain_id: u64) -> Self {
        Self::from_config(ClientConfig {
            base_url: host.to_string(),
            chain: chain_id,
            private_key: Some(private_key.to_string()),
            ..ClientConfig::default()
        })
        .expect("failed to build authenticated client")
    }

    /// Create a client with L2 headers (for API key authentication)
    #[deprecated(note = "Use ClobClient::from_config(ClientConfig) for authenticated clients")]
    pub fn with_l2_headers(
        host: &str,
        private_key: &str,
        chain_id: u64,
        api_creds: ApiCreds,
    ) -> Self {
        Self::from_config(ClientConfig {
            base_url: host.to_string(),
            chain: chain_id,
            private_key: Some(private_key.to_string()),
            api_credentials: Some(api_creds),
            ..ClientConfig::default()
        })
        .expect("failed to build authenticated client")
    }

    /// Set API credentials
    pub fn set_api_creds(&mut self, api_creds: ApiCreds) -> Result<()> {
        self.api_creds = Some(PreparedApiCredentials::try_new(api_creds)?);
        Ok(())
    }

    /// Subscribe to this account and reconcile open orders and trades on each connection.
    ///
    /// `after` is the lower bound for the REST trade query in Unix seconds. Set it
    /// before the earliest fill you need to recover. The stream keeps trade IDs
    /// for its lifetime. Persist a checkpoint before starting a new session.
    /// Keep polling to drive heartbeats and stop trading on a disconnection or error.
    #[cfg(feature = "stream")]
    pub fn reconnecting_account(
        &self,
        after: u64,
        config: crate::ReconnectConfig,
    ) -> Result<futures::stream::BoxStream<'_, Result<crate::AccountEvent>>> {
        self.order_builder()?;
        let auth = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;
        crate::stream::account::subscribe(
            self,
            "wss://ws-subscriptions-clob.polymarket.com/ws/user",
            auth.credentials().clone(),
            after,
            config,
        )
    }

    /// Start background keep-alive to maintain warm connection
    /// Sends periodic lightweight requests to prevent connection drops
    pub async fn start_keepalive(&self, interval: std::time::Duration) {
        if let Some(manager) = &self.connection_manager {
            manager.start_keepalive(interval).await;
        }
    }

    /// Stop keep-alive background task
    pub async fn stop_keepalive(&self) {
        if let Some(manager) = &self.connection_manager {
            manager.stop_keepalive().await;
        }
    }

    /// Pre-warm connections to reduce first-request latency
    pub async fn prewarm_connections(&self) -> Result<()> {
        prewarm_connections(&self.http_client, &self.base_url)
            .await
            .map_err(|e| {
                PolyfillError::network(format!("Failed to prewarm connections: {}", e), e)
            })?;
        Ok(())
    }

    /// Get the wallet address
    pub fn get_address(&self) -> Option<String> {
        use alloy_primitives::hex;
        self.signer
            .as_ref()
            .map(|s| hex::encode_prefixed(s.address().as_slice()))
    }

    /// Get the collateral token address for the current chain
    pub fn get_collateral_address(&self) -> Option<String> {
        let config = crate::orders::get_contract_config(self.chain_id, false)?;
        Some(config.collateral)
    }

    /// Get the conditional tokens contract address for the current chain
    pub fn get_conditional_address(&self) -> Option<String> {
        let config = crate::orders::get_contract_config(self.chain_id, false)?;
        Some(config.conditional_tokens)
    }

    /// Get the selected exchange contract on this chain. For V2 this returns
    /// the standard contract since negative risk is determined per market.
    pub fn get_exchange_address(&self) -> Option<String> {
        let address = self.exchange.address(self.chain_id, Some(false)).ok()?;
        Some(address.to_checksum(None))
    }

    /// Test basic connectivity
    pub async fn get_ok(&self) -> bool {
        match self
            .http_client
            .get(format!("{}/ok", self.base_url))
            .send()
            .await
        {
            Ok(response) => response.status().is_success(),
            Err(_) => false,
        }
    }

    /// Get server time
    pub async fn get_server_time(&self) -> Result<u64> {
        let response = self
            .http_client
            .get(format!("{}/time", self.base_url))
            .send()
            .await?;
        let response = Self::ensure_success(response).await?;

        let time_text = response.text().await?;
        let timestamp = time_text
            .trim()
            .parse::<u64>()
            .map_err(|e| PolyfillError::parse(format!("Invalid timestamp format: {}", e), None))?;

        Ok(timestamp)
    }

    /// Get order book for a token
    pub async fn get_order_book(&self, token_id: &str) -> Result<OrderBookSummary> {
        let book = self.fetch_order_book(token_id).await?;
        self.observe_order_book(token_id, &book);
        Ok(book)
    }

    fn observe_order_book(&self, token_id: &str, book: &OrderBookSummary) {
        if book.asset_id == token_id {
            self.order_metadata.check_book(book);
        }
    }

    fn order_book_request(&self, token_id: &str) -> RequestBuilder {
        self.http_client
            .get(format!("{}/book", self.base_url))
            .query(&[("token_id", token_id)])
    }

    async fn fetch_order_book(&self, token_id: &str) -> Result<OrderBookSummary> {
        let response = self.order_book_request(token_id).send().await?;
        let response = Self::ensure_success(response).await?;

        Self::parse_json_response(response).await
    }

    /// Get midpoint for a token
    pub async fn get_midpoint(&self, token_id: &str) -> Result<MidpointResponse> {
        let response = self
            .http_client
            .get(format!("{}/midpoint", self.base_url))
            .query(&[("token_id", token_id)])
            .send()
            .await?;
        let response = Self::ensure_success(response).await?;

        // A midpoint is a single decimal. Parse the response in place without
        // allocating a mutable copy or building a SIMD tape.
        let bytes = response
            .bytes()
            .await
            .map_err(|e| PolyfillError::network(format!("Failed to read response body: {e}"), e))?;
        Ok(serde_json::from_slice(&bytes)?)
    }

    /// Get spread for a token
    pub async fn get_spread(&self, token_id: &str) -> Result<SpreadResponse> {
        let response = self
            .http_client
            .get(format!("{}/spread", self.base_url))
            .query(&[("token_id", token_id)])
            .send()
            .await?;
        let response = Self::ensure_success(response).await?;

        let spread: SpreadResponse = response.json().await?;
        Ok(spread)
    }

    /// Get spreads for multiple tokens (batch)
    pub async fn get_spreads(
        &self,
        token_ids: &[String],
    ) -> Result<std::collections::HashMap<String, Decimal>> {
        let request_data: Vec<TokenRequest<'_>> = token_ids
            .iter()
            .map(|id| TokenRequest { token_id: id })
            .collect();

        let response = self
            .http_client
            .post(format!("{}/spreads", self.base_url))
            .json(&request_data)
            .send()
            .await?;
        let response = Self::ensure_success(response).await?;

        response
            .json::<std::collections::HashMap<String, Decimal>>()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))
    }

    /// Get price for a token and side
    pub async fn get_price(&self, token_id: &str, side: Side) -> Result<PriceResponse> {
        let response = self
            .http_client
            .get(format!("{}/price", self.base_url))
            .query(&[("token_id", token_id), ("side", side.as_str())])
            .send()
            .await?;
        let response = Self::ensure_success(response).await?;

        let price: PriceResponse = response.json().await?;
        Ok(price)
    }

    /// Get CLOB-level market info for a condition ID.
    pub async fn get_clob_market_info(&self, condition_id: &str) -> Result<ClobMarketInfo> {
        let market = self.fetch_clob_market_info(condition_id).await?;
        self.market_fees.check_observation(condition_id, &market.fd);
        Ok(market)
    }

    async fn fetch_clob_market_info(&self, condition_id: &str) -> Result<ClobMarketInfo> {
        let response = self
            .http_client
            .get(format!("{}/clob-markets/{}", self.base_url, condition_id))
            .send()
            .await?;
        let response = Self::ensure_success(response).await?;

        response
            .json::<ClobMarketInfo>()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {e}"), None))
    }

    /// Get V2 builder fee rates for a bytes32 builder code.
    pub async fn get_builder_fee_rate(&self, builder_code: &str) -> Result<BuilderFeeRateResponse> {
        let rate = self.fetch_builder_fee_rate(builder_code).await?;
        self.builder_fees
            .check_observation(builder_code, &rate.builder_taker_fee_rate_bps);
        Ok(rate)
    }

    async fn fetch_builder_fee_rate(&self, builder_code: &str) -> Result<BuilderFeeRateResponse> {
        crate::orders::validate_bytes32_hex("builder_code", builder_code)?;

        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;

        let endpoint = format!("/fees/builder-fees/{builder_code}");
        let headers = create_l2_headers::<Value>(signer, api_creds, "GET", &endpoint, None)?;
        let req = self.create_request_with_headers(Method::GET, &endpoint, headers.into_iter());

        let response = req.send().await?;
        let response = Self::ensure_success(response).await?;

        response
            .json::<BuilderFeeRateResponse>()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {e}"), None))
    }

    /// Reuse the minimum tick and negative risk flag for limit orders for up to
    /// this duration (one second by default). Use `Duration::ZERO` to refresh
    /// every time. Explicit lookups and path preparation always request fresh data.
    pub fn with_order_metadata_ttl(mut self, ttl: Duration) -> Self {
        self.order_metadata_ttl = ttl;
        self
    }

    /// Opt in to reusing fee rates for balance-adjusted market buys.
    /// The default is zero. A rate increase during this interval can cause a buy
    /// to exceed its intended budget. Books and balances are never cached.
    pub fn with_fee_cache_ttl(mut self, ttl: Duration) -> Self {
        self.fee_cache_ttl = ttl;
        self
    }

    /// Invalidate pending reads, cached metadata and prepared paths for one token.
    pub fn invalidate_order_metadata(&self, token_id: &str) {
        self.order_metadata.invalidate(token_id);
    }

    /// Invalidate all order metadata, including prepared paths and fee rates.
    pub fn clear_order_metadata(&self) {
        self.order_metadata.ticks.clear();
        self.order_metadata.risks.clear();
        self.order_metadata.markets.clear();
        self.clear_fee_cache();
    }

    /// Refresh fee rates on the next balance-adjusted buy.
    pub fn clear_fee_cache(&self) {
        self.market_fees.clear();
        self.builder_fees.clear();
    }

    /// Fetch the minimum tick size and refresh the limit-order cache.
    pub async fn get_tick_size(&self, token_id: &str) -> Result<Decimal> {
        Ok(*self
            .tick_snapshot(token_id, Duration::ZERO)
            .await?
            .value()?)
    }

    async fn tick_snapshot(&self, token_id: &str, ttl: Duration) -> Result<Snapshot<Decimal>> {
        self.order_metadata
            .ticks
            .get(
                &self.base_url,
                token_id,
                ttl,
                self.fetch_tick_size(token_id),
            )
            .await
    }

    async fn fetch_tick_size(&self, token_id: &str) -> Result<Decimal> {
        let response = self
            .http_client
            .get(format!("{}/tick-size", self.base_url))
            .query(&[("token_id", token_id)])
            .send()
            .await?;
        let response = Self::ensure_success(response).await?;

        let tick_size_response: Value = response.json().await?;
        let tick_size = tick_size_response["minimum_tick_size"]
            .as_str()
            .and_then(|s| Decimal::from_str(s).ok())
            .or_else(|| {
                tick_size_response["minimum_tick_size"]
                    .as_f64()
                    .and_then(Decimal::from_f64)
            })
            .filter(|t| *t > Decimal::ZERO && *t < Decimal::ONE)
            .ok_or_else(|| PolyfillError::parse("Invalid tick size format", None))?;

        self.order_metadata
            .markets
            .check_field(token_id, |m| m.tick_size != tick_size);
        Ok(tick_size)
    }

    /// Get maker fee rate (in bps) for a token
    pub async fn get_fee_rate_bps(&self, token_id: &str) -> Result<u32> {
        let response = self
            .http_client
            .get(format!("{}/fee-rate", self.base_url))
            .query(&[("token_id", token_id)])
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        let fee_rate: crate::types::FeeRateResponse = response
            .json()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))?;
        Ok(fee_rate.base_fee)
    }

    /// Create a new API key
    pub async fn create_api_key(&self, nonce: Option<U256>) -> Result<ApiCreds> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;

        let headers = signer.l1_headers(self.chain_id, nonce).await?;
        let req =
            self.create_request_with_headers(Method::POST, "/auth/api-key", headers.into_iter());

        let response = req.send().await?;
        let response = Self::ensure_success(response).await?;

        Ok(response.json::<ApiCreds>().await?)
    }

    /// Derive an existing API key
    pub async fn derive_api_key(&self, nonce: Option<U256>) -> Result<ApiCreds> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;

        let headers = signer.l1_headers(self.chain_id, nonce).await?;
        let req = self.create_request_with_headers(
            Method::GET,
            "/auth/derive-api-key",
            headers.into_iter(),
        );

        let response = req.send().await?;
        let response = Self::ensure_success(response).await?;

        Ok(response.json::<ApiCreds>().await?)
    }

    /// Create or derive API key (try create first, fallback to derive)
    pub async fn create_or_derive_api_key(&self, nonce: Option<U256>) -> Result<ApiCreds> {
        match self.create_api_key(nonce).await {
            Ok(creds) => Ok(creds),
            // Only fall back to derive on API status errors (server responded).
            // Propagate network/parse/internal errors so callers can handle them appropriately.
            Err(PolyfillError::Api { .. }) => self.derive_api_key(nonce).await,
            Err(err) => Err(err),
        }
    }

    /// Get all API keys for the authenticated user
    pub async fn get_api_keys(&self) -> Result<Vec<String>> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::config("Signer not configured"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::config("API credentials not configured"))?;

        let method = Method::GET;
        let endpoint = "/auth/api-keys";
        let headers =
            create_l2_headers::<Value>(signer, api_creds, method.as_str(), endpoint, None)?;

        let response = self
            .http_client
            .request(method, format!("{}{}", self.base_url, endpoint))
            .headers(
                headers
                    .into_iter()
                    .map(|(k, v)| (HeaderName::from_static(k), v.parse().unwrap()))
                    .collect(),
            )
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        let api_keys_response: crate::types::ApiKeysResponse = response
            .json()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))?;

        Ok(api_keys_response.api_keys)
    }

    /// Delete the current API key
    pub async fn delete_api_key(&self) -> Result<String> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::config("Signer not configured"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::config("API credentials not configured"))?;

        let method = Method::DELETE;
        let endpoint = "/auth/api-key";
        let headers =
            create_l2_headers::<Value>(signer, api_creds, method.as_str(), endpoint, None)?;

        let response = self
            .http_client
            .request(method, format!("{}{}", self.base_url, endpoint))
            .headers(
                headers
                    .into_iter()
                    .map(|(k, v)| (HeaderName::from_static(k), v.parse().unwrap()))
                    .collect(),
            )
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        response
            .text()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))
    }

    /// Helper to create request with headers
    fn create_request_with_headers(
        &self,
        method: Method,
        endpoint: &str,
        headers: impl Iterator<Item = (&'static str, String)>,
    ) -> RequestBuilder {
        let req = self
            .http_client
            .request(method, format!("{}{}", self.base_url, endpoint));
        headers.fold(req, |r, (k, v)| r.header(HeaderName::from_static(k), v))
    }

    fn serialize_json_body<T: ?Sized + Serialize>(body: &T) -> Result<Vec<u8>> {
        serde_json::to_vec(body)
            .map_err(|e| PolyfillError::parse(format!("Failed to serialize body: {e}"), None))
    }

    fn create_request_with_json_bytes(
        &self,
        method: Method,
        endpoint: &str,
        headers: impl Iterator<Item = (&'static str, String)>,
        body_bytes: Vec<u8>,
    ) -> RequestBuilder {
        self.create_request_with_headers(method, endpoint, headers)
            .header(CONTENT_TYPE, "application/json")
            .body(body_bytes)
    }

    /// Fetch the negative risk flag and refresh the limit-order cache.
    pub async fn get_neg_risk(&self, token_id: &str) -> Result<bool> {
        Ok(*self
            .risk_snapshot(token_id, Duration::ZERO)
            .await?
            .value()?)
    }

    async fn risk_snapshot(&self, token_id: &str, ttl: Duration) -> Result<Snapshot<bool>> {
        self.order_metadata
            .risks
            .get(&self.base_url, token_id, ttl, self.fetch_neg_risk(token_id))
            .await
    }

    async fn fetch_neg_risk(&self, token_id: &str) -> Result<bool> {
        let response = self
            .http_client
            .get(format!("{}/neg-risk", self.base_url))
            .query(&[("token_id", token_id)])
            .send()
            .await?;
        let response = Self::ensure_success(response).await?;

        let neg_risk_response: Value = response.json().await?;
        let neg_risk = neg_risk_response["neg_risk"]
            .as_bool()
            .ok_or_else(|| PolyfillError::parse("Invalid neg risk format", None))?;

        self.order_metadata
            .markets
            .check_field(token_id, |m| m.neg_risk != neg_risk);
        Ok(neg_risk)
    }

    fn validate_tick_size(
        token_id: &str,
        tick_size: Option<Decimal>,
        min_tick_size: Decimal,
    ) -> Result<Decimal> {
        match tick_size {
            None => Ok(min_tick_size),
            Some(t) => {
                if t < min_tick_size {
                    Err(PolyfillError::validation(format!(
                        "Tick size {} is smaller than min_tick_size {} for token_id: {}",
                        t, min_tick_size, token_id
                    )))
                } else if t > Decimal::ONE || !crate::types::is_price_tick_aligned(t, min_tick_size)
                {
                    Err(PolyfillError::validation(format!(
                        "Tick size {t} is not a multiple of min_tick_size {min_tick_size}"
                    )))
                } else {
                    Ok(t)
                }
            },
        }
    }

    async fn get_filled_order_options(
        &self,
        token_id: &str,
        options: Option<&CreateOrderOptions>,
        ttl: Duration,
    ) -> Result<ResolvedOptions> {
        let mut requested = options.copied().unwrap_or_default();
        // All position orders use the same contract, including negative risk markets.
        if self.exchange == Exchange::V3 {
            requested.neg_risk = Some(false);
        }
        let tick = self.tick_snapshot(token_id, ttl);
        let (tick, risk) = if requested.neg_risk.is_some() {
            (tick.await?, None)
        } else {
            let (tick, risk) = tokio::try_join!(tick, self.risk_snapshot(token_id, ttl))?;
            (tick, Some(risk))
        };
        // Check both snapshots after the join. One may have changed while the
        // other request was outstanding. Never cache a caller's overrides.
        let tick_size = Self::validate_tick_size(token_id, requested.tick_size, *tick.value()?)?;
        let neg_risk = match &risk {
            Some(snapshot) => Some(*snapshot.value()?),
            None => requested.neg_risk,
        };
        Ok(ResolvedOptions {
            options: CreateOrderOptions {
                tick_size: Some(tick_size),
                neg_risk,
            },
            tick,
            risk,
        })
    }

    fn order_builder(&self) -> Result<&crate::orders::OrderBuilder> {
        self.order_builder
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Order builder not initialized"))
    }

    async fn builder_taker_fee_rate(
        &self,
        builder_code: Option<&str>,
    ) -> Result<Option<Snapshot<u32>>> {
        let Some(code) = builder_code.filter(|code| *code != crate::orders::BYTES32_ZERO) else {
            return Ok(None);
        };
        self.builder_fees
            .get(&self.base_url, code, self.fee_cache_ttl, async {
                let rate = self.fetch_builder_fee_rate(code).await?;
                Ok(rate.builder_taker_fee_rate_bps)
            })
            .await
            .map(Some)
    }

    /// Fetch fresh order metadata and prepare a reusable signing path for one token.
    /// Concurrent requests share outstanding reads. If invalidated during a lookup,
    /// preparation fails and the next call starts a fresh lookup.
    ///
    /// Prepared paths keep their inputs beyond the automatic cache TTL. Explicit
    /// invalidation, observed changes and cache eviction disable affected paths.
    pub async fn prepare_order_path(
        &self,
        token_id: &str,
        options: Option<&CreateOrderOptions>,
        builder_code: Option<&str>,
        metadata: Option<&str>,
    ) -> Result<crate::orders::PreparedOrderPath> {
        let order_builder = self.order_builder()?;

        let resolved = self
            .get_filled_order_options(token_id, options, Duration::ZERO)
            .await?;
        let create_order_options = resolved.options;
        let builder_code = builder_code.or(self.builder_code.as_deref());

        let mut path = order_builder.prepare_order_path(
            self.chain_id,
            token_id,
            create_order_options.tick_size.expect("Should be filled"),
            create_order_options.neg_risk.expect("Should be filled"),
            builder_code,
            metadata,
        )?;
        path.invalidated = resolved.tick.invalidated;
        path.risk_invalidated = resolved.risk.map(|risk| risk.invalidated);
        Ok(path)
    }

    /// Sign a limit order at an exact multiple of the tick size.
    pub async fn create_order(
        &self,
        order_args: &OrderArgs,
        options: Option<&CreateOrderOptions>,
    ) -> Result<SignedOrderRequest> {
        let order_builder = self.order_builder()?;

        let rules = self
            .get_filled_order_options(&order_args.token_id, options, self.order_metadata_ttl)
            .await?;
        let order = order_builder
            .limit_draft(
                self.chain_id,
                order_args,
                &rules.options,
                self.builder_code.as_deref(),
            )?
            .sign()
            .await?;
        rules.tick.value()?;
        if let Some(risk) = &rules.risk {
            risk.value()?;
        }
        Ok(order)
    }

    /// Create a market order using the book snapshot for prices, tick size and
    /// negative risk. A buy with a balance also looks up fees for the book's market.
    /// Price limits must be exact multiples of the tick size. The final share count
    /// must meet the book's minimum after fees and rounding.
    pub async fn create_market_order<'a>(
        &self,
        order_args: impl Into<MarketOrderInput<'a>>,
        options: Option<&CreateOrderOptions>,
    ) -> Result<SignedOrderRequest> {
        let request = order_args.into();
        let order_args = self.market_args(request)?;
        let book = self.get_order_book(&order_args.token_id).await?;
        if book.asset_id != order_args.token_id {
            return Err(PolyfillError::validation(
                "Order book asset does not match the requested token",
            ));
        }
        let levels = match order_args.side {
            Side::BUY => &book.asks,
            Side::SELL => &book.bids,
        };
        // REST returns the best price last. Managed books store it first.
        let market_price = crate::orders::OrderBuilder::price_from_best(
            levels.iter().rev().map(|l| (l.price, l.size)),
            order_args.amount,
            request.unit,
            order_args.order_type,
        )?;
        self.sign_market_order(
            order_args,
            request.unit,
            options,
            &MarketInputs::from(&book),
            market_price,
            || Ok(()),
        )
        .await
    }

    fn market_args(&self, request: MarketOrderInput<'_>) -> Result<MarketOrderArgs> {
        self.order_builder()?;
        let mut order_args = request.validated_args()?.clone();
        if order_args.builder_code.is_none() {
            order_args.builder_code = self.builder_code.clone();
        }

        Ok(order_args)
    }

    async fn sign_market_order(
        &self,
        mut order_args: MarketOrderArgs,
        unit: MarketAmountUnit,
        options: Option<&CreateOrderOptions>,
        book: &MarketInputs,
        market_price: Decimal,
        recheck: impl Fn() -> Result<()>,
    ) -> Result<SignedOrderRequest> {
        let options = options.copied().unwrap_or_default();
        let create_order_options = CreateOrderOptions {
            tick_size: Some(Self::validate_tick_size(
                &order_args.token_id,
                options.tick_size,
                book.tick_size,
            )?),
            neg_risk: Some(options.neg_risk.unwrap_or(book.neg_risk)),
        };

        crate::orders::validate_price_limit(&order_args, market_price)?;
        let price = order_args.price_limit.unwrap_or(market_price);
        crate::orders::validate_price(
            price,
            create_order_options.tick_size.expect("Should be filled"),
        )?;

        if order_args.side == Side::BUY {
            if let Some(user_balance) = order_args.user_usdc_balance {
                let (market, builder) = tokio::try_join!(
                    self.market_fees
                        .get(&self.base_url, &book.market, self.fee_cache_ttl, async {
                            self.fetch_clob_market_info(&book.market)
                                .await
                                .map(|info| info.fd)
                        }),
                    self.builder_taker_fee_rate(order_args.builder_code.as_deref()),
                )?;
                let builder_taker_fee_rate = match builder {
                    Some(snapshot) => Decimal::from(*snapshot.value()?) / Decimal::from(10_000_u32),
                    None => Decimal::ZERO,
                };
                let fee_details = market
                    .value()?
                    .clone()
                    .unwrap_or(crate::types::ClobFeeDetails {
                        r: Decimal::ZERO,
                        e: 0,
                        to: false,
                    });
                order_args.amount = crate::orders::adjust_buy_amount_for_fees(
                    order_args.amount,
                    price,
                    user_balance,
                    fee_details.r,
                    fee_details.e,
                    builder_taker_fee_rate,
                )?;
            }
        }

        recheck()?;
        let builder = self.order_builder()?;
        let draft = builder.create_market_order_with_min_size(
            self.chain_id,
            MarketOrderInput {
                args: &order_args,
                unit,
            },
            price,
            &create_order_options,
            book.min_order_size,
        )?;
        let signed = draft.sign().await?;
        if builder.is_external() {
            recheck()?;
        }
        Ok(signed)
    }

    fn order_payload(
        &self,
        order: SignedOrderRequest,
        options: PostOrderOptions,
    ) -> Result<PostOrder> {
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;
        if options.post_only && matches!(options.order_type, OrderType::FOK | OrderType::FAK) {
            return Err(PolyfillError::validation(
                "post_only is not supported for FOK/FAK orders",
            ));
        }
        let expiration = order.expiration.parse::<u64>().map_err(|e| {
            PolyfillError::validation(format!(
                "Invalid order expiration '{}': {e}",
                order.expiration
            ))
        })?;
        if expiration > 0 && options.order_type != OrderType::GTD {
            return Err(PolyfillError::validation(
                "expiration is only supported for GTD orders",
            ));
        }

        Ok(PostOrder::new(order, api_creds.api_key.clone(), options))
    }

    fn signed_order_request(
        &self,
        endpoint: OrderEndpoint,
        body: &impl Serialize,
        count: usize,
    ) -> Result<RequestBuilder> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;
        // A typical signed order takes 700 to 900 bytes. Batches are capped at 15.
        let mut bytes = Vec::with_capacity(1024 * count);
        serde_json::to_writer(&mut bytes, body)
            .map_err(|e| PolyfillError::parse(format!("Failed to serialize body: {e}"), None))?;
        api_creds.order_request(
            &self.http_client,
            &self.base_url,
            signer.address(),
            endpoint,
            bytes,
        )
    }

    async fn submit_signed_orders<T: DeserializeOwned>(request: RequestBuilder) -> Result<T> {
        Self::decode_order_response(request.send().await?).await
    }

    async fn decode_order_response<T: DeserializeOwned>(response: Response) -> Result<T> {
        Self::ensure_success(response)
            .await?
            .json()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {e}"), None))
    }

    fn order_rejected(&self, token_id: &str) {
        self.invalidate_order_metadata(token_id);
        if !self.fee_cache_ttl.is_zero() {
            self.clear_fee_cache();
        }
    }

    /// Post an order to the exchange
    pub async fn post_order(
        &self,
        order: SignedOrderRequest,
        options: Option<&PostOrderOptions>,
    ) -> Result<PostOrderResponse> {
        self.post_order_via(order, options, Self::submit_signed_orders)
            .await
    }

    async fn post_order_via<F: std::future::Future<Output = Result<PostOrderResponse>>>(
        &self,
        order: SignedOrderRequest,
        options: Option<&PostOrderOptions>,
        send: impl FnOnce(RequestBuilder) -> F,
    ) -> Result<PostOrderResponse> {
        let body = self.order_payload(order, options.copied().unwrap_or_default())?;
        let request = self.signed_order_request(OrderEndpoint::Single, &body, 1)?;
        let mut result = send(request).await;
        if let Ok(response) = &mut result {
            if response.trading_restriction().is_some() {
                response.success = false;
                return result;
            }
        }
        // A rejection can mean the server's tick or fees changed. Never retry a POST.
        if matches!(
            &result,
            Err(PolyfillError::Api {
                status: 400..=499,
                ..
            })
        ) || result.as_ref().is_ok_and(|response| !response.success)
        {
            self.order_rejected(&body.order.token_id);
        }
        result
    }

    /// Submit 1 to 15 signed orders in one authenticated request.
    ///
    /// Each pair carries its own time in force and execution flags. Results are
    /// in input order. Inspect every `success` flag, as the exchange may accept
    /// only part of a batch. On an ambiguous error reconcile before resubmitting.
    pub async fn post_orders(
        &self,
        orders: Vec<(SignedOrderRequest, PostOrderOptions)>,
    ) -> Result<Vec<PostOrderResponse>> {
        self.post_orders_via(orders, Self::submit_signed_orders)
            .await
    }

    async fn post_orders_via<F: std::future::Future<Output = Result<Vec<PostOrderResponse>>>>(
        &self,
        orders: Vec<(SignedOrderRequest, PostOrderOptions)>,
        send: impl FnOnce(RequestBuilder) -> F,
    ) -> Result<Vec<PostOrderResponse>> {
        if !(1..=15).contains(&orders.len()) {
            return Err(PolyfillError::validation(
                "A batch must contain 1 to 15 orders",
            ));
        }
        let body = orders
            .into_iter()
            .map(|(order, options)| self.order_payload(order, options))
            .collect::<Result<Vec<_>>>()?;
        let request = self.signed_order_request(OrderEndpoint::Batch, &body, body.len())?;
        let mut responses = match send(request).await {
            Ok(responses) => responses,
            Err(
                err @ PolyfillError::Api {
                    status: 400..=499, ..
                },
            ) => {
                for item in &body {
                    self.order_rejected(&item.order.token_id);
                }
                return Err(err);
            },
            Err(err) => return Err(err),
        };
        if responses.len() != body.len() {
            return Err(PolyfillError::parse(
                format!(
                    "Received {} results for {} orders. Reconcile before resubmitting",
                    responses.len(),
                    body.len()
                ),
                None,
            ));
        }
        for (item, response) in body.iter().zip(&mut responses) {
            // The documented batch response can pair a restriction with success=true.
            if response.trading_restriction().is_some() {
                response.success = false;
            } else if !response.success {
                self.order_rejected(&item.order.token_id);
            }
        }
        Ok(responses)
    }

    /// Sign a limit order with the prepared account and submit it with one POST.
    ///
    /// The path fixes the token, builder code and metadata. The signing account
    /// and chain must match this client. Price bounds use the prepared tick size.
    pub async fn create_and_post_prepared_order(
        &self,
        path: &crate::orders::PreparedOrderPath,
        side: Side,
        price: Decimal,
        size: Decimal,
        expiration: Option<u64>,
        post_options: Option<&PostOrderOptions>,
    ) -> Result<PostOrderResponse> {
        if !path.matches_builder(self.chain_id, self.order_builder()?) {
            return Err(PolyfillError::validation(
                "Prepared order path belongs to a different account, chain or exchange",
            ));
        }
        let order = path
            .create_limit_order_async(side, price, size, expiration)
            .await?;
        self.post_order(order, post_options).await
    }

    /// Create and post an order in one call
    pub async fn create_and_post_order(
        &self,
        order_args: &OrderArgs,
        create_options: Option<&CreateOrderOptions>,
        post_options: Option<&PostOrderOptions>,
    ) -> Result<PostOrderResponse> {
        let order = self.create_order(order_args, create_options).await?;
        self.post_order(order, post_options).await
    }

    /// Create and post a market order in one call.
    pub async fn create_and_post_market_order<'a>(
        &self,
        order_args: impl Into<MarketOrderInput<'a>>,
        create_options: Option<&CreateOrderOptions>,
        post_options: Option<&PostOrderOptions>,
    ) -> Result<PostOrderResponse> {
        let order_args = order_args.into();
        let post_options = post_options.copied().unwrap_or(PostOrderOptions {
            order_type: order_args.args.order_type,
            post_only: false,
            defer_exec: false,
        });
        if post_options.order_type != order_args.args.order_type {
            return Err(PolyfillError::validation(
                "Market order policies must match",
            ));
        }
        let order = self.create_market_order(order_args, create_options).await?;
        self.post_order(order, Some(&post_options)).await
    }

    /// Cancel an order
    pub async fn cancel(&self, order_id: &str) -> Result<CancelOrdersResponse> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;

        let body = std::collections::HashMap::from([("orderID", order_id)]);
        let body_bytes = Self::serialize_json_body(&body)?;

        let headers = create_l2_headers_with_body_bytes(
            signer,
            api_creds,
            "DELETE",
            "/order",
            Some(&body_bytes),
        )?;
        let req = self.create_request_with_json_bytes(
            Method::DELETE,
            "/order",
            headers.into_iter(),
            body_bytes,
        );

        let response = req.send().await?;
        let response = Self::ensure_success(response).await?;

        response
            .json::<CancelOrdersResponse>()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {e}"), None))
    }

    /// Cancel multiple orders
    pub async fn cancel_orders(&self, order_ids: &[String]) -> Result<CancelOrdersResponse> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;

        let body_bytes = Self::serialize_json_body(order_ids)?;
        let headers = create_l2_headers_with_body_bytes(
            signer,
            api_creds,
            "DELETE",
            "/orders",
            Some(&body_bytes),
        )?;
        let req = self.create_request_with_json_bytes(
            Method::DELETE,
            "/orders",
            headers.into_iter(),
            body_bytes,
        );

        let response = req.send().await?;
        let response = Self::ensure_success(response).await?;

        response
            .json::<CancelOrdersResponse>()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {e}"), None))
    }

    /// Cancel all orders
    pub async fn cancel_all(&self) -> Result<CancelOrdersResponse> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;

        let headers = create_l2_headers::<Value>(signer, api_creds, "DELETE", "/cancel-all", None)?;
        let req =
            self.create_request_with_headers(Method::DELETE, "/cancel-all", headers.into_iter());

        let response = req.send().await?;
        let response = Self::ensure_success(response).await?;

        response
            .json::<CancelOrdersResponse>()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {e}"), None))
    }

    /// Get balance and allowance information for all assets
    ///
    /// This returns the current balance and allowance for each asset in your account.
    /// Balance is how much you own, allowance is how much the exchange can spend on your behalf.
    ///
    /// You need both balance and allowance to place orders - the exchange needs permission
    /// to move your tokens when orders are filled.
    pub async fn get_balance_allowance(
        &self,
        params: Option<crate::types::BalanceAllowanceParams>,
    ) -> Result<Value> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;

        let mut params = params.unwrap_or_default();
        if params.signature_type.is_none() {
            params.set_signature_type(
                self.order_builder
                    .as_ref()
                    .expect("OrderBuilder not set")
                    .get_sig_type(),
            );
        }

        let query_params = params.to_query_params();

        let method = Method::GET;
        let endpoint = "/balance-allowance";
        let headers =
            create_l2_headers::<Value>(signer, api_creds, method.as_str(), endpoint, None)?;

        let response = self
            .http_client
            .request(method, format!("{}{}", self.base_url, endpoint))
            .headers(
                headers
                    .into_iter()
                    .map(|(k, v)| (HeaderName::from_static(k), v.parse().unwrap()))
                    .collect(),
            )
            .query(&query_params)
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        response
            .json::<Value>()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))
    }

    /// Set up notifications for order fills and other events
    ///
    /// This configures push notifications so you get alerted when:
    /// - Your orders get filled
    /// - Your orders get cancelled
    /// - Market conditions change significantly
    ///
    /// The signature proves you own the account and want to receive notifications.
    pub async fn get_notifications(&self) -> Result<Value> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;

        let method = Method::GET;
        let endpoint = "/notifications";
        let headers =
            create_l2_headers::<Value>(signer, api_creds, method.as_str(), endpoint, None)?;

        let response = self
            .http_client
            .request(method, format!("{}{}", self.base_url, endpoint))
            .headers(
                headers
                    .into_iter()
                    .map(|(k, v)| (HeaderName::from_static(k), v.parse().unwrap()))
                    .collect(),
            )
            .query(&[(
                "signature_type",
                &self
                    .order_builder
                    .as_ref()
                    .expect("OrderBuilder not set")
                    .get_sig_type()
                    .to_string(),
            )])
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        response
            .json::<Value>()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))
    }

    /// Get midpoints for multiple tokens in a single request
    ///
    /// This is much more efficient than calling get_midpoint() multiple times.
    /// Instead of N round trips, you make just 1 request and get all the midpoints back.
    ///
    /// Midpoints are returned as a HashMap where the key is the token_id and the value
    /// is the midpoint price (or None if there's no valid midpoint).
    pub async fn get_midpoints(
        &self,
        token_ids: &[String],
    ) -> Result<std::collections::HashMap<String, Decimal>> {
        let request_data: Vec<TokenRequest<'_>> = token_ids
            .iter()
            .map(|id| TokenRequest { token_id: id })
            .collect();

        let response = self
            .http_client
            .post(format!("{}/midpoints", self.base_url))
            .json(&request_data)
            .send()
            .await?;
        let response = Self::ensure_success(response).await?;

        let midpoints: std::collections::HashMap<String, Decimal> = response.json().await?;
        Ok(midpoints)
    }

    /// Get bid/ask/mid prices for multiple tokens in a single request
    ///
    /// This gives you the full price picture for multiple tokens at once.
    /// Much more efficient than individual calls, especially when you're tracking
    /// a portfolio or comparing multiple markets.
    ///
    /// Returns bid (best buy price), ask (best sell price), and mid (average) for each token.
    pub async fn get_prices(
        &self,
        book_params: &[crate::types::BookParams],
    ) -> Result<std::collections::HashMap<String, std::collections::HashMap<Side, Decimal>>> {
        let request_data: Vec<PriceRequest<'_>> = book_params
            .iter()
            .map(|params| PriceRequest {
                token_id: &params.token_id,
                side: params.side.as_str(),
            })
            .collect();

        let response = self
            .http_client
            .post(format!("{}/prices", self.base_url))
            .json(&request_data)
            .send()
            .await?;
        let response = Self::ensure_success(response).await?;

        let prices: std::collections::HashMap<String, std::collections::HashMap<Side, Decimal>> =
            response.json().await?;
        Ok(prices)
    }

    /// Get order book for multiple tokens (batch) - reference implementation compatible
    pub async fn get_order_books(&self, token_ids: &[String]) -> Result<Vec<OrderBookSummary>> {
        let request_data: Vec<TokenRequest<'_>> = token_ids
            .iter()
            .map(|id| TokenRequest { token_id: id })
            .collect();

        let response = self
            .http_client
            .post(format!("{}/books", self.base_url))
            .json(&request_data)
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        let books = response
            .json::<Vec<OrderBookSummary>>()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))?;
        for book in &books {
            self.order_metadata.check_book(book);
        }
        Ok(books)
    }

    /// Get single order by ID
    pub async fn get_order(&self, order_id: &str) -> Result<crate::types::OpenOrder> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::config("Signer not configured"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::config("API credentials not configured"))?;

        let method = Method::GET;
        let endpoint = &format!("/data/order/{}", order_id);
        let headers =
            create_l2_headers::<Value>(signer, api_creds, method.as_str(), endpoint, None)?;

        let response = self
            .http_client
            .request(method, format!("{}{}", self.base_url, endpoint))
            .headers(
                headers
                    .into_iter()
                    .map(|(k, v)| (HeaderName::from_static(k), v.parse().unwrap()))
                    .collect(),
            )
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        response
            .json::<crate::types::OpenOrder>()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))
    }

    /// Get last trade price for a token
    pub async fn get_last_trade_price(&self, token_id: &str) -> Result<Value> {
        let response = self
            .http_client
            .get(format!("{}/last-trade-price", self.base_url))
            .query(&[("token_id", token_id)])
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        response
            .json::<Value>()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))
    }

    /// Get last trade prices for multiple tokens
    pub async fn get_last_trade_prices(&self, token_ids: &[String]) -> Result<Value> {
        let request_data: Vec<TokenRequest<'_>> = token_ids
            .iter()
            .map(|id| TokenRequest { token_id: id })
            .collect();

        let response = self
            .http_client
            .post(format!("{}/last-trades-prices", self.base_url))
            .json(&request_data)
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        response
            .json::<Value>()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))
    }

    /// Cancel market orders with optional filters.
    /// A successful HTTP response can still contain per-order failures in `not_canceled`.
    pub async fn cancel_market_orders(
        &self,
        market: Option<&str>,
        asset_id: Option<&str>,
    ) -> Result<Value> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::config("Signer not configured"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::config("API credentials not configured"))?;

        let method = Method::DELETE;
        let endpoint = "/cancel-market-orders";
        let body = std::collections::HashMap::from([
            ("market", market.unwrap_or("")),
            ("asset_id", asset_id.unwrap_or("")),
        ]);
        let body_bytes = Self::serialize_json_body(&body)?;

        let headers = create_l2_headers_with_body_bytes(
            signer,
            api_creds,
            method.as_str(),
            endpoint,
            Some(&body_bytes),
        )?;

        let response = self
            .create_request_with_json_bytes(method, endpoint, headers.into_iter(), body_bytes)
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        response
            .json::<Value>()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))
    }

    /// Drop (delete) notifications by IDs
    pub async fn drop_notifications(&self, ids: &[String]) -> Result<Value> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::config("Signer not configured"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::config("API credentials not configured"))?;

        let method = Method::DELETE;
        let endpoint = "/notifications";
        let headers =
            create_l2_headers::<Value>(signer, api_creds, method.as_str(), endpoint, None)?;

        let response = self
            .http_client
            .request(method, format!("{}{}", self.base_url, endpoint))
            .headers(
                headers
                    .into_iter()
                    .map(|(k, v)| (HeaderName::from_static(k), v.parse().unwrap()))
                    .collect(),
            )
            .query(&[("ids", ids.join(","))])
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        response
            .json::<Value>()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))
    }

    /// Refresh the cached balance and allowances. Returns [`Value::Null`] when
    /// the exchange acknowledges the refresh with an empty response.
    pub async fn update_balance_allowance(
        &self,
        params: Option<crate::types::BalanceAllowanceParams>,
    ) -> Result<Value> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::config("Signer not configured"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::config("API credentials not configured"))?;

        let mut params = params.unwrap_or_default();
        if params.signature_type.is_none() {
            params.set_signature_type(
                self.order_builder
                    .as_ref()
                    .expect("OrderBuilder not set")
                    .get_sig_type(),
            );
        }

        let query_params = params.to_query_params();

        let method = Method::GET;
        let endpoint = "/balance-allowance/update";
        let headers =
            create_l2_headers::<Value>(signer, api_creds, method.as_str(), endpoint, None)?;

        let response = self
            .http_client
            .request(method, format!("{}{}", self.base_url, endpoint))
            .headers(
                headers
                    .into_iter()
                    .map(|(k, v)| (HeaderName::from_static(k), v.parse().unwrap()))
                    .collect(),
            )
            .query(&query_params)
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        let body = response.bytes().await?;
        if body.is_empty() {
            return Ok(Value::Null);
        }
        Ok(serde_json::from_slice(&body)?)
    }

    /// Check if an order is scoring
    pub async fn is_order_scoring(&self, order_id: &str) -> Result<bool> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::config("Signer not configured"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::config("API credentials not configured"))?;

        let method = Method::GET;
        let endpoint = "/order-scoring";
        let headers =
            create_l2_headers::<Value>(signer, api_creds, method.as_str(), endpoint, None)?;

        let response = self
            .http_client
            .request(method, format!("{}{}", self.base_url, endpoint))
            .headers(
                headers
                    .into_iter()
                    .map(|(k, v)| (HeaderName::from_static(k), v.parse().unwrap()))
                    .collect(),
            )
            .query(&[("order_id", order_id)])
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        #[derive(Deserialize)]
        struct ScoringResponse {
            scoring: bool,
        }
        let result: ScoringResponse = response
            .json()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))?;

        Ok(result.scoring)
    }

    /// Check if multiple orders are scoring
    pub async fn are_orders_scoring(
        &self,
        order_ids: &[&str],
    ) -> Result<std::collections::HashMap<String, bool>> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::config("Signer not configured"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::config("API credentials not configured"))?;

        let method = Method::POST;
        let endpoint = "/orders-scoring";
        let body_bytes = Self::serialize_json_body(order_ids)?;
        let headers = create_l2_headers_with_body_bytes(
            signer,
            api_creds,
            method.as_str(),
            endpoint,
            Some(&body_bytes),
        )?;

        let response = self
            .create_request_with_json_bytes(method, endpoint, headers.into_iter(), body_bytes)
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        response
            .json::<std::collections::HashMap<String, bool>>()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))
    }

    // ============================================================================
    // RFQ (Market Maker) endpoints
    // ============================================================================

    /// Create an RFQ request.
    pub async fn create_rfq_request(
        &self,
        request: &crate::types::RfqCreateRequest,
    ) -> Result<crate::types::RfqCreateRequestResponse> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;

        let method = Method::POST;
        let endpoint = "/rfq/request";
        let body_bytes = Self::serialize_json_body(request)?;
        let headers = create_l2_headers_with_body_bytes(
            signer,
            api_creds,
            method.as_str(),
            endpoint,
            Some(&body_bytes),
        )?;

        let response = self
            .create_request_with_json_bytes(method, endpoint, headers.into_iter(), body_bytes)
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        response
            .json()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))
    }

    /// Cancel an RFQ request.
    pub async fn cancel_rfq_request(&self, request_id: &str) -> Result<()> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;

        let method = Method::DELETE;
        let endpoint = "/rfq/request";
        let body = crate::types::RfqCancelRequest {
            request_id: request_id.to_string(),
        };
        let body_bytes = Self::serialize_json_body(&body)?;
        let headers = create_l2_headers_with_body_bytes(
            signer,
            api_creds,
            method.as_str(),
            endpoint,
            Some(&body_bytes),
        )?;

        let response = self
            .create_request_with_json_bytes(method, endpoint, headers.into_iter(), body_bytes)
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        Self::ensure_success(response).await?;

        Ok(())
    }

    /// Get RFQ requests (requester).
    pub async fn get_rfq_requests(
        &self,
        params: Option<&crate::types::RfqRequestsParams>,
    ) -> Result<crate::types::RfqListResponse<crate::types::RfqRequestData>> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;

        let method = Method::GET;
        let endpoint = "/rfq/data/requests";
        let headers =
            create_l2_headers::<Value>(signer, api_creds, method.as_str(), endpoint, None)?;

        let query_params = params.cloned().unwrap_or_default().to_query_params();

        let response = self
            .create_request_with_headers(method, endpoint, headers.into_iter())
            .query(&query_params)
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        response
            .json()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))
    }

    /// Create an RFQ quote.
    pub async fn create_rfq_quote(
        &self,
        quote: &crate::types::RfqCreateQuote,
    ) -> Result<crate::types::RfqCreateQuoteResponse> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;

        let method = Method::POST;
        let endpoint = "/rfq/quote";
        let body_bytes = Self::serialize_json_body(quote)?;
        let headers = create_l2_headers_with_body_bytes(
            signer,
            api_creds,
            method.as_str(),
            endpoint,
            Some(&body_bytes),
        )?;

        let response = self
            .create_request_with_json_bytes(method, endpoint, headers.into_iter(), body_bytes)
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        response
            .json()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))
    }

    /// Cancel an RFQ quote.
    pub async fn cancel_rfq_quote(&self, quote_id: &str) -> Result<()> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;

        let method = Method::DELETE;
        let endpoint = "/rfq/quote";
        let body = crate::types::RfqCancelQuote {
            quote_id: quote_id.to_string(),
        };
        let body_bytes = Self::serialize_json_body(&body)?;
        let headers = create_l2_headers_with_body_bytes(
            signer,
            api_creds,
            method.as_str(),
            endpoint,
            Some(&body_bytes),
        )?;

        let response = self
            .create_request_with_json_bytes(method, endpoint, headers.into_iter(), body_bytes)
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        Self::ensure_success(response).await?;

        Ok(())
    }

    /// Get quotes for the requester.
    pub async fn get_rfq_requester_quotes(
        &self,
        params: Option<&crate::types::RfqQuotesParams>,
    ) -> Result<crate::types::RfqListResponse<crate::types::RfqQuoteData>> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;

        let method = Method::GET;
        let endpoint = "/rfq/data/requester/quotes";
        let headers =
            create_l2_headers::<Value>(signer, api_creds, method.as_str(), endpoint, None)?;

        let query_params = params.cloned().unwrap_or_default().to_query_params();

        let response = self
            .create_request_with_headers(method, endpoint, headers.into_iter())
            .query(&query_params)
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        response
            .json()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))
    }

    /// Get quotes for the quoter.
    pub async fn get_rfq_quoter_quotes(
        &self,
        params: Option<&crate::types::RfqQuotesParams>,
    ) -> Result<crate::types::RfqListResponse<crate::types::RfqQuoteData>> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;

        let method = Method::GET;
        let endpoint = "/rfq/data/quoter/quotes";
        let headers =
            create_l2_headers::<Value>(signer, api_creds, method.as_str(), endpoint, None)?;

        let query_params = params.cloned().unwrap_or_default().to_query_params();

        let response = self
            .create_request_with_headers(method, endpoint, headers.into_iter())
            .query(&query_params)
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        response
            .json()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))
    }

    /// Get best quote for a request.
    pub async fn get_rfq_best_quote(&self, request_id: &str) -> Result<crate::types::RfqQuoteData> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;

        let method = Method::GET;
        let endpoint = "/rfq/data/best-quote";
        let headers =
            create_l2_headers::<Value>(signer, api_creds, method.as_str(), endpoint, None)?;

        let response = self
            .create_request_with_headers(method, endpoint, headers.into_iter())
            .query(&[("requestId", request_id)])
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        response
            .json()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))
    }

    /// Accept the best quote and post the resulting order.
    pub async fn accept_rfq_quote(
        &self,
        body: &crate::types::RfqOrderExecutionRequest,
    ) -> Result<()> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;

        let method = Method::POST;
        let endpoint = "/rfq/request/accept";
        let body_bytes = Self::serialize_json_body(body)?;
        let headers = create_l2_headers_with_body_bytes(
            signer,
            api_creds,
            method.as_str(),
            endpoint,
            Some(&body_bytes),
        )?;

        let response = self
            .create_request_with_json_bytes(method, endpoint, headers.into_iter(), body_bytes)
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        Self::ensure_success(response).await?;

        Ok(())
    }

    /// Approve the accepted quote's order (Quoter).
    pub async fn approve_rfq_order(
        &self,
        body: &crate::types::RfqOrderExecutionRequest,
    ) -> Result<crate::types::RfqApproveOrderResponse> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let api_creds = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;

        let method = Method::POST;
        let endpoint = "/rfq/quote/approve";
        let body_bytes = Self::serialize_json_body(body)?;
        let headers = create_l2_headers_with_body_bytes(
            signer,
            api_creds,
            method.as_str(),
            endpoint,
            Some(&body_bytes),
        )?;

        let response = self
            .create_request_with_json_bytes(method, endpoint, headers.into_iter(), body_bytes)
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        response
            .json()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))
    }

    /// Get sampling markets with pagination
    pub async fn get_sampling_markets(
        &self,
        next_cursor: Option<&str>,
    ) -> Result<crate::types::MarketsResponse> {
        let next_cursor = next_cursor.unwrap_or("MA=="); // INITIAL_CURSOR

        let response = self
            .http_client
            .get(format!("{}/sampling-markets", self.base_url))
            .query(&[("next_cursor", next_cursor)])
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        Self::parse_json_response(response).await
    }

    /// Get sampling simplified markets with pagination
    pub async fn get_sampling_simplified_markets(
        &self,
        next_cursor: Option<&str>,
    ) -> Result<crate::types::SimplifiedMarketsResponse> {
        let next_cursor = next_cursor.unwrap_or("MA=="); // INITIAL_CURSOR

        let response = self
            .http_client
            .get(format!("{}/sampling-simplified-markets", self.base_url))
            .query(&[("next_cursor", next_cursor)])
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        Self::parse_json_response(response).await
    }

    /// Get markets with pagination
    pub async fn get_markets(
        &self,
        next_cursor: Option<&str>,
    ) -> Result<crate::types::MarketsResponse> {
        let next_cursor = next_cursor.unwrap_or("MA=="); // INITIAL_CURSOR

        let response = self
            .http_client
            .get(format!("{}/markets", self.base_url))
            .query(&[("next_cursor", next_cursor)])
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        Self::parse_json_response(response).await
    }

    fn simplified_markets_request(&self, next_cursor: Option<&str>) -> RequestBuilder {
        let cursor = next_cursor.unwrap_or("MA==");
        // The CDN keys pages by the literal query. Preserve Base64 padding
        // like the official client so both clients share one cache entry.
        if cursor.ends_with('=')
            && cursor
                .trim_end_matches('=')
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        {
            return self.http_client.get(format!(
                "{}/simplified-markets?next_cursor={cursor}",
                self.base_url
            ));
        }
        self.http_client
            .get(format!("{}/simplified-markets", self.base_url))
            .query(&[("next_cursor", cursor)])
    }

    /// Fetch a page of simplified markets. Repeated reads still contact the server.
    /// A matching HTTP 304 lets us reuse the last public page.
    pub async fn get_simplified_markets(
        &self,
        next_cursor: Option<&str>,
    ) -> Result<crate::types::SimplifiedMarketsResponse> {
        self.market_page.fetch(self, next_cursor).await
    }

    /// Get single market by condition ID
    pub async fn get_market(&self, condition_id: &str) -> Result<crate::types::Market> {
        let response = self
            .http_client
            .get(format!("{}/markets/{}", self.base_url, condition_id))
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        response
            .json::<crate::types::Market>()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))
    }

    /// Get market trades events
    pub async fn get_market_trades_events(&self, condition_id: &str) -> Result<Value> {
        let response = self
            .http_client
            .get(format!(
                "{}/live-activity/events/{}",
                self.base_url, condition_id
            ))
            .send()
            .await
            .map_err(|e| PolyfillError::network(format!("Request failed: {}", e), e))?;
        let response = Self::ensure_success(response).await?;

        response
            .json::<Value>()
            .await
            .map_err(|e| PolyfillError::parse(format!("Failed to parse response: {}", e), None))
    }
}

// Re-export types from the canonical location in types.rs
pub use crate::types::{
    CancelOrdersResponse as TypedCancelOrdersResponse, ClobMarketInfo as TypedClobMarketInfo,
    CreateOrderOptions as TypedCreateOrderOptions, Market, MarketsResponse, MidpointResponse,
    NegRiskResponse, OrderBookSummary, OrderSummary, PostOrderOptions as TypedPostOrderOptions,
    PostOrderResponse as TypedPostOrderResponse, PriceResponse, PricesHistoryInterval,
    PricesHistoryResponse, Rewards, SpreadResponse, TickSizeResponse, Token,
};

// Re-export for compatibility
pub type PolyfillClient = ClobClient;

#[cfg(test)]
mod tests {
    #[cfg(feature = "direct-orders")]
    mod direct;
    mod exchange;
    mod external;
    mod local_book;
    mod market_pages;
    mod restrictions;
    use super::{ClobClient, OrderArgs as ClientOrderArgs};
    use crate::types::{
        CreateOrderOptions, OrderType, PostOrderOptions, PricesHistoryInterval, RfqCreateQuote,
        RfqCreateRequest, RfqOrderExecutionRequest, RfqQuotesParams, RfqRequestsParams, Side,
        SignedOrderRequest,
    };
    use crate::{ApiCredentials, ClientConfig, PolyfillError};
    use mockito::{Matcher, Server};
    use rust_decimal::Decimal;
    use serde_json::json;
    use std::str::FromStr;
    use tokio;

    fn create_test_client(base_url: &str) -> ClobClient {
        ClobClient::new(base_url)
    }

    fn create_test_client_with_auth(base_url: &str) -> ClobClient {
        ClobClient::from_config(ClientConfig {
            base_url: base_url.to_string(),
            chain: 137,
            private_key: Some(
                "0x1234567890123456789012345678901234567890123456789012345678901234".to_string(),
            ),
            ..ClientConfig::default()
        })
        .expect("test auth client")
    }

    mod heartbeat;
    mod history;

    fn create_test_client_with_l2_auth(base_url: &str) -> ClobClient {
        let api_creds = ApiCredentials {
            api_key: "test_key".to_string(),
            // URL-safe base64 so HMAC header generation succeeds.
            secret: "dGVzdF9zZWNyZXRfa2V5XzEyMzQ1".to_string(),
            passphrase: "test_passphrase".to_string(),
        };

        ClobClient::from_config(ClientConfig {
            base_url: base_url.to_string(),
            chain: 137,
            private_key: Some(
                "0x1234567890123456789012345678901234567890123456789012345678901234".to_string(),
            ),
            api_credentials: Some(api_creds),
            ..ClientConfig::default()
        })
        .expect("test l2 auth client")
    }

    fn sample_signed_order() -> SignedOrderRequest {
        SignedOrderRequest {
            salt: 42,
            maker: "0x1111111111111111111111111111111111111111".to_string(),
            signer: "0x2222222222222222222222222222222222222222".to_string(),
            token_id: "123".to_string(),
            maker_amount: "100".to_string(),
            taker_amount: "250".to_string(),
            expiration: "1900000000".to_string(),
            side: "BUY".to_string(),
            signature_type: 0,
            timestamp: "1713916800000".to_string(),
            metadata: "0x0000000000000000000000000000000000000000000000000000000000000000"
                .to_string(),
            builder: "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                .to_string(),
            signature: "0xdeadbeef".to_string(),
        }
    }

    fn batch_entry() -> (SignedOrderRequest, PostOrderOptions) {
        (
            sample_signed_order(),
            PostOrderOptions {
                order_type: OrderType::GTD,
                post_only: true,
                defer_exec: true,
            },
        )
    }

    #[tokio::test]
    async fn rotating_credentials_replaces_warmed_order_headers() {
        let mut server = Server::new_async().await;
        let mut client = create_test_client_with_l2_auth(&server.url());
        for (key, pass) in [("test_key", "test_passphrase"), ("next_key", "next_pass")] {
            let post = server.mock("POST", "/order")
                .match_header("poly_api_key", key)
                .match_header("poly_passphrase", pass)
                .match_body(Matcher::PartialJson(json!({"owner": key})))
                .with_body(r#"{"success":true,"orderID":"1","status":"live","makingAmount":"100","takingAmount":"250"}"#)
                .create_async().await;
            let (order, options) = batch_entry();
            client.post_order(order, Some(&options)).await.unwrap();
            post.assert_async().await;
            if key == "test_key" {
                client
                    .set_api_creds(ApiCredentials {
                        api_key: "next_key".into(),
                        secret: "dGVzdA==".into(),
                        passphrase: "next_pass".into(),
                    })
                    .unwrap();
            }
        }
    }

    #[tokio::test]
    async fn batch_signs_the_exact_array_and_reports_partial_success() {
        let mut server = Server::new_async().await;
        let (first, options) = batch_entry();
        let mut second = first.clone();
        second.expiration = "0".into();
        second.token_id = "456".into();
        let expected = json!([
            {"order":first, "owner":"test_key", "orderType":"GTD", "postOnly":true, "deferExec":true},
            {"order":second, "owner":"test_key", "orderType":"GTC", "postOnly":false, "deferExec":false}
        ]);
        let mock = server.mock("POST", "/orders")
            .match_body(Matcher::Json(expected))
            .match_request(|req| {
                let ts = req.header("poly_timestamp")[0].to_str().unwrap().parse().unwrap();
                let signature = crate::auth::build_hmac_signature_bytes(b"test_secret_key_12345",
                    ts, "POST", "/orders", Some(req.body().unwrap())).unwrap();
                req.header("poly_signature")[0] == signature.as_str()
            })
            .with_body(json!([
                {"success":true,"orderID":"a","status":"matched","makingAmount":"1","takingAmount":"2","tradeIDs":["t"],"transactionsHashes":null,"errorMsg":null},
                {"success":false,"orderID":"","status":"","makingAmount":"","takingAmount":"","errorMsg":"invalid tick"}
            ]).to_string()).expect(1).create_async().await;
        let client = create_test_client_with_l2_auth(&server.url());
        let result = client
            .post_orders(vec![
                (first, options),
                (second, PostOrderOptions::default()),
            ])
            .await
            .unwrap();
        assert!(result[0].success);
        assert_eq!(result[0].trade_ids, ["t"]);
        assert!(!result[1].success);
        assert_eq!(result[1].error_msg, "invalid tick");
        mock.assert_async().await;
    }

    #[tokio::test]
    async fn batch_validates_all_entries_before_sending() {
        let mut server = Server::new_async().await;
        let mock = server
            .mock("POST", "/orders")
            .expect(0)
            .create_async()
            .await;
        let client = create_test_client_with_l2_auth(&server.url());
        for batch in [
            vec![],
            vec![batch_entry(); 16],
            vec![
                batch_entry(),
                (sample_signed_order(), PostOrderOptions::default()),
            ],
        ] {
            assert!(matches!(
                client.post_orders(batch).await,
                Err(PolyfillError::Validation { .. })
            ));
        }
        mock.assert_async().await;
    }

    #[tokio::test]
    async fn batch_checks_response_count_and_never_replays() {
        for (count, results, status) in [(1, 1, 200), (15, 15, 200), (2, 1, 200), (1, 0, 400)] {
            let mut server = Server::new_async().await;
            let item = json!({"success":true,"orderID":"a","status":"live","makingAmount":"","takingAmount":""});
            let mock = server
                .mock("POST", "/orders")
                .with_status(status)
                .with_body(serde_json::to_string(&vec![item; results]).unwrap())
                .expect(1)
                .create_async()
                .await;
            let client = create_test_client_with_l2_auth(&server.url());
            let response = client.post_orders(vec![batch_entry(); count]).await;
            assert_eq!(response.is_ok(), count == results);
            mock.assert_async().await;
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_client_creation() {
        let client = create_test_client("https://test.example.com");
        assert_eq!(client.base_url, "https://test.example.com");
        assert!(client.signer.is_none());
        assert!(client.api_creds.is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_client_from_config_with_signer() {
        let client = create_test_client_with_auth("https://test.example.com");
        assert_eq!(client.base_url, "https://test.example.com");
        assert!(client.signer.is_some());
        assert_eq!(client.chain_id, 137);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_client_from_config_with_api_credentials() {
        let api_creds = ApiCredentials {
            api_key: "test_key".to_string(),
            secret: "dGVzdF9zZWNyZXRfa2V5XzEyMzQ1".to_string(),
            passphrase: "test_passphrase".to_string(),
        };

        let client = ClobClient::from_config(ClientConfig {
            base_url: "https://test.example.com".to_string(),
            chain: 137,
            private_key: Some(
                "0x1234567890123456789012345678901234567890123456789012345678901234".to_string(),
            ),
            api_credentials: Some(api_creds.clone()),
            ..ClientConfig::default()
        })
        .expect("configured client");

        assert_eq!(client.base_url, "https://test.example.com");
        assert!(client.signer.is_some());
        assert!(client.api_creds.is_some());
        assert_eq!(client.chain_id, 137);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_set_api_creds() {
        let mut client = create_test_client("https://test.example.com");
        assert!(client.api_creds.is_none());

        let api_creds = ApiCredentials {
            api_key: "test_key".to_string(),
            secret: "dGVzdF9zZWNyZXRfa2V5XzEyMzQ1".to_string(),
            passphrase: "test_passphrase".to_string(),
        };

        client.set_api_creds(api_creds.clone()).unwrap();
        assert!(client.api_creds.is_some());
        assert_eq!(client.api_creds.unwrap().api_key, "test_key");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_from_config_rejects_invalid_api_secret() {
        let api_creds = ApiCredentials {
            api_key: "test_key".to_string(),
            secret: "not valid base64!".to_string(),
            passphrase: "test_passphrase".to_string(),
        };

        let err = match ClobClient::from_config(ClientConfig {
            base_url: "https://test.example.com".to_string(),
            chain: 137,
            private_key: Some(
                "0x1234567890123456789012345678901234567890123456789012345678901234".to_string(),
            ),
            api_credentials: Some(api_creds),
            ..ClientConfig::default()
        }) {
            Ok(_) => panic!("expected invalid API credentials to fail"),
            Err(err) => err,
        };

        assert!(err.to_string().contains("Failed to decode base64 secret"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_set_api_creds_rejects_invalid_api_secret() {
        let mut client = create_test_client("https://test.example.com");
        let api_creds = ApiCredentials {
            api_key: "test_key".to_string(),
            secret: "not valid base64!".to_string(),
            passphrase: "test_passphrase".to_string(),
        };

        let err = client.set_api_creds(api_creds).unwrap_err();

        assert!(client.api_creds.is_none());
        assert!(err.to_string().contains("Failed to decode base64 secret"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_sampling_markets_success() {
        let mut server = Server::new_async().await;
        let mock_response = r#"{
            "limit": 10,
            "count": 2, 
            "next_cursor": null,
            "data": [
                {
                    "condition_id": "0x123",
                    "version": "v2",
                    "tokens": [
                        {"token_id": "0x456", "outcome": "Yes", "price": 0.5, "winner": false},
                        {"token_id": "0x789", "outcome": "No", "price": 0.5, "winner": false}
                    ],
                    "rewards": {
                        "rates": null,
                        "min_size": 1.0,
                        "max_spread": 0.1,
                        "event_start_date": null,
                        "event_end_date": null,
                        "in_game_multiplier": null,
                        "reward_epoch": null
                    },
                    "min_incentive_size": null,
                    "max_incentive_spread": null,
                    "active": true,
                    "closed": false,
                    "question_id": "0x123",
                    "minimum_order_size": 1.0,
                    "minimum_tick_size": 0.01,
                    "description": "Test market",
                    "category": "test",
                    "end_date_iso": null,
                    "game_start_time": null,
                    "question": "Will this test pass?",
                    "market_slug": "test-market",
                    "seconds_delay": 0,
                    "icon": "",
                    "fpmm": ""
                }
            ]
        }"#;

        let mock = server
            .mock("GET", "/sampling-markets")
            .match_query(Matcher::UrlEncoded("next_cursor".into(), "MA==".into()))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(mock_response)
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let result = client.get_sampling_markets(None).await;

        mock.assert_async().await;
        assert!(result.is_ok());
        let markets = result.unwrap();
        assert_eq!(markets.data.len(), 1);
        assert_eq!(markets.data[0].question, "Will this test pass?");
        assert_eq!(markets.data[0].exchange().unwrap(), crate::Exchange::V3);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_sampling_markets_with_cursor() {
        let mut server = Server::new_async().await;
        let mock_response = r#"{
            "limit": 5,
            "count": 0,
            "next_cursor": null,
            "data": []
        }"#;

        let mock = server
            .mock("GET", "/sampling-markets")
            .match_query(Matcher::AllOf(vec![Matcher::UrlEncoded(
                "next_cursor".into(),
                "test_cursor".into(),
            )]))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(mock_response)
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let result = client.get_sampling_markets(Some("test_cursor")).await;

        mock.assert_async().await;
        assert!(result.is_ok());
        let markets = result.unwrap();
        assert_eq!(markets.data.len(), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_market_order_accepts_price_limit_at_best_rest_level() {
        let mut server = Server::new_async().await;
        let book = server
            .mock("GET", "/book")
            .match_query(Matcher::UrlEncoded("token_id".into(), "123".into()))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                json!({
                    "market": "0x123",
                    "asset_id": "123",
                    "hash": "0xabc123",
                    "timestamp": "1234567890",
                    "bids": [
                        {"price": "0.48", "size": "10"},
                        {"price": "0.50", "size": "10"}
                    ],
                    "asks": [
                        {"price": "0.52", "size": "10"},
                        {"price": "0.50", "size": "10"}
                    ],
                    "min_order_size": "1",
                    "neg_risk": false,
                    "tick_size": "0.01",
                    "last_trade_price": "0.50"
                })
                .to_string(),
            )
            .expect(2)
            .create_async()
            .await;
        let client = create_test_client_with_auth(&server.url());
        let options = CreateOrderOptions {
            tick_size: Some(Decimal::from_str("0.01").unwrap()),
            neg_risk: Some(false),
        };

        for (side, amount, maker, taker) in [
            (Side::SELL, "5", "5000000", "2500000"),
            (Side::BUY, "2.5", "2500000", "5000000"),
        ] {
            let mut args = crate::types::MarketOrderArgs::new(
                "123",
                Decimal::from_str(amount).unwrap(),
                side,
                OrderType::FOK,
            );
            args.price_limit = Some(Decimal::from_str("0.50").unwrap());
            let order = client
                .create_market_order(&args, Some(&options))
                .await
                .unwrap();
            assert_eq!(order.maker_amount, maker);
            assert_eq!(order.taker_amount, taker);
        }
        book.assert_async().await;
    }

    fn market_order_book() -> serde_json::Value {
        json!({
            "market": "condition-1",
            "asset_id": "123",
            "timestamp": "1234567890",
            "bids": [{"price": "0.48", "size": "100"}],
            "asks": [{"price": "0.50", "size": "100"}],
            "min_order_size": "1",
            "neg_risk": true,
            "tick_size": "0.01"
        })
    }

    #[tokio::test]
    async fn market_buy_uses_only_the_book_and_applicable_fees() {
        use crate::types::MarketOrderArgs;
        use rust_decimal_macros::dec;

        let mut server = Server::new_async().await;
        let client = create_test_client_with_l2_auth(&server.url());
        let book = server
            .mock("GET", "/book?token_id=123")
            .with_body(market_order_book().to_string())
            .expect(3)
            .create_async()
            .await;
        let fees = server
            .mock("GET", "/clob-markets/condition-1")
            .with_body(r#"{"fd":{"r":"0.01","e":2}}"#)
            .expect(2)
            .create_async()
            .await;
        let code = format!("0x{}", "a".repeat(64));
        let builder = server
            .mock("GET", format!("/fees/builder-fees/{code}").as_str())
            .with_body(r#"{"builder_maker_fee_rate_bps":5,"builder_taker_fee_rate_bps":12}"#)
            .create_async()
            .await;

        let mut args = MarketOrderArgs::new("123", dec!(25), Side::BUY, OrderType::FOK);
        args.price_limit = Some(dec!(0.50));
        for (balance, builder_code, maker, taker) in [
            (None, None, "25000000", "50000000"),
            (Some(dec!(25)), None, "24960000", "49920000"),
            (Some(dec!(25)), Some(code), "24930000", "49860000"),
        ] {
            args.user_usdc_balance = balance;
            args.builder_code = builder_code;
            let post = server.mock("POST", "/order")
                .match_body(Matcher::PartialJson(json!({
                    "order": {"tokenId":"123", "makerAmount":maker, "takerAmount":taker},
                    "orderType":"FOK"
                })))
                .with_body(r#"{"success":true,"orderID":"1","status":"live","makingAmount":"1","takingAmount":"1"}"#)
                .create_async().await;
            client
                .create_and_post_market_order(&args, None, None)
                .await
                .unwrap();
            post.assert_async().await;
        }
        book.assert_async().await;
        fees.assert_async().await;
        builder.assert_async().await;
    }

    #[tokio::test]
    async fn signing_rejects_invalid_market_orders_before_posting() {
        use crate::types::MarketOrderArgs;
        use rust_decimal_macros::dec;

        let mut server = Server::new_async().await;
        let client = create_test_client_with_l2_auth(&server.url());
        let book = server
            .mock("GET", "/book?token_id=123")
            .with_body(market_order_book().to_string())
            .expect(5)
            .create_async()
            .await;
        let fees = server
            .mock("GET", "/clob-markets/condition-1")
            .with_body(r#"{"fd":{"r":"0.01","e":2}}"#)
            .expect(2)
            .create_async()
            .await;
        let post = server.mock("POST", "/order").expect(0).create_async().await;
        for (side, amount, limit, balance, reason) in [
            (
                Side::BUY,
                dec!(10),
                Some(dec!(0.506)),
                Some(dec!(10)),
                "tick",
            ),
            (Side::SELL, dec!(10), Some(dec!(0.474)), None, "tick"),
            (Side::BUY, dec!(25), None, Some(dec!(0.01)), "zero"),
            (
                Side::BUY,
                dec!(25),
                None,
                Some(dec!(0.50)),
                "min_order_size",
            ),
            (Side::SELL, dec!(0.999), None, None, "min_order_size"),
        ] {
            let mut args = MarketOrderArgs::new("123", amount, side, OrderType::FOK);
            args.price_limit = limit;
            args.user_usdc_balance = balance;
            let err = client
                .create_and_post_market_order(&args, None, None)
                .await
                .unwrap_err();
            assert!(matches!(err, PolyfillError::Validation { .. }), "{err}");
            assert!(err.to_string().contains(reason), "{err}");
        }
        book.assert_async().await;
        fees.assert_async().await;
        post.assert_async().await;
    }

    #[tokio::test]
    async fn market_order_checks_book_token_tick_price_and_liquidity() {
        use crate::types::MarketOrderArgs;
        use rust_decimal_macros::dec;

        let mut server = Server::new_async().await;
        let client = create_test_client_with_auth(&server.url());
        let book = server
            .mock("GET", "/book?token_id=123")
            .with_body(market_order_book().to_string())
            .expect(3)
            .create_async()
            .await;
        let other = server
            .mock("GET", "/book?token_id=456")
            .with_body(market_order_book().to_string())
            .create_async()
            .await;

        for (token, amount, tick_size, limit, reason) in [
            ("456", dec!(1), None, None, "asset does not match"),
            (
                "123",
                dec!(1),
                Some(dec!(0.001)),
                None,
                "smaller than min_tick_size",
            ),
            (
                "123",
                dec!(1),
                None,
                Some(dec!(0.49)),
                "violates price_limit",
            ),
            ("123", dec!(51), None, None, "Not enough liquidity"),
        ] {
            let mut args = MarketOrderArgs::new(token, amount, Side::BUY, OrderType::FOK);
            args.price_limit = limit;
            let opts = CreateOrderOptions {
                tick_size,
                neg_risk: None,
            };
            let error = client
                .create_market_order(&args, Some(&opts))
                .await
                .unwrap_err();
            assert!(error.to_string().contains(reason), "{error}");
        }
        book.assert_async().await;
        other.assert_async().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_order_book_success() {
        let mut server = Server::new_async().await;
        let mock_response = r#"{
            "market": "0x123",
            "asset_id": "0x123",
            "hash": "0xabc123",
            "timestamp": "1234567890",
            "bids": [
                {"price": "0.75", "size": "100.0"}
            ],
            "asks": [
                {"price": "0.76", "size": "50.0"}
            ],
            "min_order_size": "1",
            "neg_risk": false,
            "tick_size": "0.01",
            "last_trade_price": "0.755"
        }"#;

        let mock = server
            .mock("GET", "/book")
            .match_query(Matcher::UrlEncoded("token_id".into(), "0x123".into()))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(mock_response)
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let result = client.get_order_book("0x123").await;

        mock.assert_async().await;
        assert!(result.is_ok());
        let book = result.unwrap();
        assert_eq!(book.market, "0x123");
        assert_eq!(book.bids.len(), 1);
        assert_eq!(book.asks.len(), 1);
        assert_eq!(book.min_order_size, Decimal::from_str("1").unwrap());
        assert!(!book.neg_risk);
        assert_eq!(book.tick_size, Decimal::from_str("0.01").unwrap());
        assert_eq!(
            book.last_trade_price,
            Some(Decimal::from_str("0.755").unwrap())
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_midpoint_success() {
        let mut server = Server::new_async().await;
        let mock_response = r#"{
            "mid": "0.755"
        }"#;

        let mock = server
            .mock("GET", "/midpoint")
            .match_query(Matcher::UrlEncoded("token_id".into(), "0x123".into()))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(mock_response)
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let result = client.get_midpoint("0x123").await;

        mock.assert_async().await;
        assert!(result.is_ok());
        let response = result.unwrap();
        assert_eq!(response.mid, Decimal::from_str("0.755").unwrap());
    }

    #[tokio::test]
    async fn midpoint_decoding_preserves_decimal_scale_and_rejects_invalid_quotes() {
        let mut server = Server::new_async().await;
        let client = create_test_client(&server.url());
        let valid = server
            .mock("GET", "/midpoint?token_id=1")
            .with_body(r#"{"mid":"0.123400","extra":true}"#)
            .create_async()
            .await;
        let invalid = server
            .mock("GET", "/midpoint?token_id=2")
            .with_body(r#"{"mid":"invalid"}"#)
            .create_async()
            .await;
        assert_eq!(
            client.get_midpoint("1").await.unwrap().mid.to_string(),
            "0.123400"
        );
        assert!(matches!(
            client.get_midpoint("2").await,
            Err(PolyfillError::Parse { .. })
        ));
        valid.assert_async().await;
        invalid.assert_async().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_spread_success() {
        let mut server = Server::new_async().await;
        let mock_response = r#"{
            "spread": "0.01"
        }"#;

        let mock = server
            .mock("GET", "/spread")
            .match_query(Matcher::UrlEncoded("token_id".into(), "0x123".into()))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(mock_response)
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let result = client.get_spread("0x123").await;

        mock.assert_async().await;
        assert!(result.is_ok());
        let response = result.unwrap();
        assert_eq!(response.spread, Decimal::from_str("0.01").unwrap());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_price_success() {
        let mut server = Server::new_async().await;
        let mock_response = r#"{
            "price": "0.76"
        }"#;

        let mock = server
            .mock("GET", "/price")
            .match_query(Matcher::AllOf(vec![
                Matcher::UrlEncoded("token_id".into(), "0x123".into()),
                Matcher::UrlEncoded("side".into(), "BUY".into()),
            ]))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(mock_response)
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let result = client.get_price("0x123", Side::BUY).await;

        mock.assert_async().await;
        assert!(result.is_ok());
        let response = result.unwrap();
        assert_eq!(response.price, Decimal::from_str("0.76").unwrap());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_prices_history_interval_rejects_hex_condition_id() {
        let client = create_test_client("https://test.example.com");
        let result = client
            .get_prices_history_interval("0xdeadbeef", PricesHistoryInterval::OneDay, None)
            .await;
        assert!(matches!(result, Err(PolyfillError::Validation { .. })));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_prices_history_interval_success() {
        let mut server = Server::new_async().await;
        let mock_response = r#"{"data":[{"timestamp":1,"price":0.57,"resolution_seconds":300}],"pagination":{"has_more":false}}"#;

        let mock = server
            .mock("GET", "/v2/prices-history")
            .match_query(Matcher::AllOf(vec![
                Matcher::UrlEncoded("token_id".into(), "12345".into()),
                Matcher::UrlEncoded("interval".into(), "1d".into()),
                Matcher::UrlEncoded("bucket_seconds".into(), "300".into()),
            ]))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(mock_response)
            .create_async()
            .await;

        let client =
            create_test_client(&server.url()).with_public_api_urls(&server.url(), &server.url());
        let response = client
            .get_prices_history_interval("12345", PricesHistoryInterval::OneDay, Some(5))
            .await
            .unwrap();

        mock.assert_async().await;
        assert_eq!(response.history, vec![json!({"t":1,"p":0.57})]);
    }

    #[test]
    fn a_coarser_tick_must_still_match_the_market_increments() {
        use rust_decimal_macros::dec;

        assert!(ClobClient::validate_tick_size("123", Some(dec!(0.0025)), dec!(0.001)).is_err());
        assert_eq!(
            ClobClient::validate_tick_size("123", Some(dec!(0.005)), dec!(0.0025)).unwrap(),
            dec!(0.005)
        );
    }

    #[tokio::test]
    async fn repeated_limits_reuse_server_metadata_and_validate_overrides() {
        use rust_decimal_macros::dec;

        let mut server = Server::new_async().await;
        let client = create_test_client_with_auth(&server.url());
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
        let args = ClientOrderArgs::new("123", dec!(0.51), dec!(10), Side::BUY);
        let mut opts = CreateOrderOptions {
            tick_size: Some(dec!(0.1)),
            neg_risk: Some(true),
        };
        // The supplied tick rejects this price but must not replace the server's minimum.
        assert!(client.create_order(&args, Some(&opts)).await.is_err());
        let orders =
            futures::future::join_all((0..8).map(|_| client.create_order(&args, None))).await;
        assert!(orders.iter().all(Result::is_ok));
        let order = client.create_order(&args, None).await.unwrap();
        assert_eq!(order.maker_amount, "5100000");
        opts.tick_size = Some(dec!(0.001));
        assert!(client.create_order(&args, Some(&opts)).await.is_err());
        tick.assert_async().await;
        risk.assert_async().await;
    }

    #[tokio::test]
    async fn explicit_reads_refresh_the_cache_and_retire_changed_paths() {
        use rust_decimal_macros::dec;

        let mut server = Server::new_async().await;
        let client = create_test_client_with_auth(&server.url());
        server
            .mock("GET", "/tick-size?token_id=123")
            .with_body(r#"{"minimum_tick_size":"0.001"}"#)
            .create_async()
            .await;
        let opts = CreateOrderOptions {
            tick_size: None,
            neg_risk: Some(false),
        };
        let path = client
            .prepare_order_path("123", Some(&opts), None, None)
            .await
            .unwrap();
        server.reset();
        let tick = server
            .mock("GET", "/tick-size?token_id=123")
            .with_body(r#"{"minimum_tick_size":"0.01"}"#)
            .create_async()
            .await;
        assert_eq!(client.get_tick_size("123").await.unwrap(), dec!(0.01));
        assert!(path
            .create_limit_order(Side::BUY, dec!(0.5), dec!(10), None)
            .is_err());
        let mut args = ClientOrderArgs::new("123", dec!(0.005), dec!(10), Side::BUY);
        assert!(client.create_order(&args, Some(&opts)).await.is_err());
        args.price = dec!(0.50);
        client.create_order(&args, Some(&opts)).await.unwrap();
        tick.assert_async().await;
    }

    #[tokio::test]
    async fn separate_http_pools_share_metadata_but_run_keepalive_independently() {
        use rust_decimal_macros::dec;
        use std::time::Duration;

        let mut server = Server::new_async().await;
        let trading = create_test_client_with_l2_auth(&server.url());
        let pool = reqwest::Client::builder()
            .no_proxy()
            .user_agent("market-data")
            .build()
            .unwrap();
        let reads = trading.with_http_client(pool);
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
            .match_header("user-agent", "market-data")
            .with_body(market_order_book().to_string())
            .create_async()
            .await;
        let ping = server
            .mock("GET", "/time")
            .match_header("user-agent", "market-data")
            .with_body("123")
            .create_async()
            .await;

        let path = trading
            .prepare_order_path("123", None, None, None)
            .await
            .unwrap();
        let sign = || path.create_limit_order(Side::BUY, dec!(0.5), dec!(10), None);
        assert!(sign().is_ok());
        assert!(reads.get_order_book("123").await.unwrap().neg_risk);
        assert!(sign().is_err());

        reads.start_keepalive(Duration::from_secs(60)).await;
        tokio::time::timeout(Duration::from_secs(3), async {
            while !ping.matched_async().await {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!trading.connection_manager.as_ref().unwrap().is_running());
        reads.stop_keepalive().await;
        for mock in [tick, risk, book, ping] {
            mock.assert_async().await;
        }
    }

    #[tokio::test]
    async fn book_changes_and_rejections_invalidate_without_reposting() {
        use rust_decimal_macros::dec;

        let mut server = Server::new_async().await;
        let client = create_test_client_with_l2_auth(&server.url());
        let tick = server
            .mock("GET", "/tick-size?token_id=123")
            .with_body(r#"{"minimum_tick_size":"0.01"}"#)
            .expect(2)
            .create_async()
            .await;
        let risk = server
            .mock("GET", "/neg-risk?token_id=123")
            .with_body(r#"{"neg_risk":false}"#)
            .expect(3)
            .create_async()
            .await;
        let path = client
            .prepare_order_path("123", None, None, None)
            .await
            .unwrap();
        server
            .mock("GET", "/book?token_id=123")
            .with_body(market_order_book().to_string())
            .create_async()
            .await;
        // The live book reports negative risk even though the cached flag is false.
        client.get_order_book("123").await.unwrap();
        assert!(path
            .create_limit_order(Side::BUY, dec!(0.5), dec!(10), None)
            .is_err());
        let post = server
            .mock("POST", "/order")
            .with_status(400)
            .with_body(r#"{"error":"invalid tick size"}"#)
            .create_async()
            .await;
        let args = ClientOrderArgs::new("123", dec!(0.5), dec!(10), Side::BUY);
        let err = client
            .create_and_post_order(&args, None, None)
            .await
            .unwrap_err();
        assert!(matches!(err, PolyfillError::Api { status: 400, .. }));
        client.create_order(&args, None).await.unwrap();
        tick.assert_async().await;
        risk.assert_async().await;
        post.assert_async().await;
    }

    #[tokio::test]
    async fn fee_caching_is_optional_and_never_reuses_books_or_balances() {
        use crate::types::MarketOrderArgs;
        use rust_decimal_macros::dec;
        use std::time::Duration;

        for (ttl, reads) in [(Duration::ZERO, 3), (Duration::from_secs(60), 2)] {
            let mut server = Server::new_async().await;
            let client = create_test_client_with_l2_auth(&server.url()).with_fee_cache_ttl(ttl);
            let book = server
                .mock("GET", "/book?token_id=123")
                .with_body(market_order_book().to_string())
                .expect(3)
                .create_async()
                .await;
            let fees = server
                .mock("GET", "/clob-markets/condition-1")
                .with_body(r#"{"fd":{"r":"0.01","e":2}}"#)
                .expect(reads)
                .create_async()
                .await;
            let code = format!("0x{}", "a".repeat(64));
            let builder = server
                .mock("GET", format!("/fees/builder-fees/{code}").as_str())
                .with_body(r#"{"builder_maker_fee_rate_bps":5,"builder_taker_fee_rate_bps":12}"#)
                .expect(reads)
                .create_async()
                .await;
            let mut args = MarketOrderArgs::new("123", dec!(25), Side::BUY, OrderType::FOK);
            args.builder_code = Some(code);
            for (i, balance, expected) in [
                (0, dec!(25), "24930000"),
                (1, dec!(24.0588), "24000000"),
                (2, dec!(30), "25000000"),
            ] {
                if i == 2 {
                    client.clear_fee_cache();
                }
                args.user_usdc_balance = Some(balance);
                let order = client.create_market_order(&args, None).await.unwrap();
                assert_eq!(order.maker_amount, expected);
            }
            book.assert_async().await;
            fees.assert_async().await;
            builder.assert_async().await;
        }
    }

    #[tokio::test]
    async fn simultaneous_preparations_share_reads_but_keep_their_own_options() {
        use rust_decimal_macros::dec;

        let mut server = Server::new_async().await;
        let client = create_test_client_with_auth(&server.url());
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
        let finer_tick = CreateOrderOptions {
            tick_size: Some(dec!(0.001)),
            neg_risk: Some(true),
        };
        let paths = futures::future::join_all((0..8).map(|i| {
            let options = (i == 0).then_some(&finer_tick);
            client.prepare_order_path("123", options, None, None)
        }))
        .await;
        assert!(matches!(paths[0], Err(PolyfillError::Validation { .. })));
        assert!(paths[1..].iter().all(Result::is_ok));
        tick.assert_async().await;
        risk.assert_async().await;

        // A later call must see fresh values. Supplied risk skips the second GET.
        server.reset();
        let changed = server
            .mock("GET", "/tick-size?token_id=123")
            .with_body(r#"{"minimum_tick_size":"0.001"}"#)
            .create_async()
            .await;
        client
            .prepare_order_path("123", Some(&finer_tick), None, None)
            .await
            .unwrap();
        changed.assert_async().await;
    }

    #[tokio::test]
    async fn shared_rate_limit_preserves_retry_after_and_allows_fresh_request() {
        let mut server = Server::new_async().await;
        let client = create_test_client(&server.url());
        let limited = server
            .mock("GET", "/neg-risk?token_id=123")
            .with_status(429)
            .with_header("retry-after", "7")
            .create_async()
            .await;
        let results = futures::future::join_all((0..8).map(|_| client.get_neg_risk("123"))).await;
        for result in results {
            assert!(
                matches!(result, Err(PolyfillError::RateLimit {retry_after: Some(delay), ..}) if delay.as_secs() == 7)
            );
        }
        limited.assert_async().await;
        server.reset();
        let retry = server
            .mock("GET", "/neg-risk?token_id=123")
            .with_body(r#"{"neg_risk":true}"#)
            .create_async()
            .await;
        assert!(client.get_neg_risk("123").await.unwrap());
        retry.assert_async().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_tick_size_success() {
        let mut server = Server::new_async().await;
        let mock_response = r#"{
            "minimum_tick_size": "0.01"
        }"#;

        let mock = server
            .mock("GET", "/tick-size")
            .match_query(Matcher::UrlEncoded("token_id".into(), "0x123".into()))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(mock_response)
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let result = client.get_tick_size("0x123").await;

        mock.assert_async().await;
        assert!(result.is_ok());
        let tick_size = result.unwrap();
        assert_eq!(tick_size, Decimal::from_str("0.01").unwrap());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_neg_risk_success() {
        let mut server = Server::new_async().await;
        let mock_response = r#"{
            "neg_risk": false
        }"#;

        let mock = server
            .mock("GET", "/neg-risk")
            .match_query(Matcher::UrlEncoded("token_id".into(), "0x123".into()))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(mock_response)
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let result = client.get_neg_risk("0x123").await;

        mock.assert_async().await;
        assert!(result.is_ok());
        let neg_risk = result.unwrap();
        assert!(!neg_risk);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_http_failures_are_errors_before_deserialization() {
        let mut server = Server::new_async().await;
        let client = create_test_client_with_l2_auth(&server.url());
        for status in [401, 500, 429] {
            for body in [r#"{"error":"request denied"}"#, "upstream unavailable"] {
                for (method, endpoint) in [
                    ("DELETE", "/cancel-market-orders"),
                    ("GET", "/balance-allowance"),
                    ("GET", "/balance-allowance/update"),
                    ("GET", "/order-scoring"),
                    ("GET", "/data/order/123"),
                    ("GET", "/data/orders"),
                    ("GET", "/markets"),
                    ("DELETE", "/auth/api-key"),
                    ("DELETE", "/rfq/request"),
                ] {
                    let mock = server
                        .mock(method, endpoint)
                        .match_query(Matcher::Any)
                        .with_status(status)
                        .with_header("retry-after", "7")
                        .with_body(body)
                        .create_async()
                        .await;
                    let result = match endpoint {
                        "/cancel-market-orders" => {
                            client.cancel_market_orders(None, None).await.map(|_| ())
                        },
                        "/balance-allowance" => {
                            client.get_balance_allowance(None).await.map(|_| ())
                        },
                        "/balance-allowance/update" => {
                            client.update_balance_allowance(None).await.map(|_| ())
                        },
                        "/order-scoring" => client.is_order_scoring("123").await.map(|_| ()),
                        "/data/order/123" => client.get_order("123").await.map(|_| ()),
                        "/data/orders" => client.get_orders(None, None).await.map(|_| ()),
                        "/markets" => client.get_markets(None).await.map(|_| ()),
                        "/auth/api-key" => client.delete_api_key().await.map(|_| ()),
                        "/rfq/request" => client.cancel_rfq_request("123").await,
                        _ => unreachable!(),
                    };
                    match result.expect_err(endpoint) {
                        PolyfillError::Api {
                            status: actual,
                            message,
                            ..
                        } if status != 429 => {
                            assert_eq!(actual, status as u16);
                            assert!(message.contains(body), "{message}");
                        },
                        PolyfillError::RateLimit {
                            message,
                            retry_after,
                        } if status == 429 => {
                            assert!(message.contains(body), "{message}");
                            assert_eq!(retry_after, Some(std::time::Duration::from_secs(7)));
                        },
                        error => panic!("{endpoint}: unexpected error {error:?}"),
                    }
                    mock.assert_async().await;
                }
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_scoring_requires_boolean_on_success() {
        let mut server = Server::new_async().await;
        let client = create_test_client_with_l2_auth(&server.url());
        for (body, expected) in [
            (r#"{"scoring":true}"#, Some(true)),
            (r#"{"scoring":false}"#, Some(false)),
            (r#"{"error":"unexpected"}"#, None),
            (r#"{"scoring":"false"}"#, None),
            (r#"{"scoring":null}"#, None),
        ] {
            let mock = server
                .mock("GET", "/order-scoring")
                .match_query(Matcher::Any)
                .with_status(200)
                .with_body(body)
                .create_async()
                .await;
            let result = client.is_order_scoring("123").await;
            if let Some(expected) = expected {
                assert_eq!(result.unwrap(), expected);
            } else {
                assert!(matches!(result, Err(PolyfillError::Parse { .. })));
            }
            mock.assert_async().await;
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_market_cancellation_preserves_per_order_failures() {
        let mut server = Server::new_async().await;
        let body = json!({"canceled": ["123"], "not_canceled": {"456": "already matched"}});
        let mock = server
            .mock("DELETE", "/cancel-market-orders")
            .with_status(200)
            .with_body(body.to_string())
            .create_async()
            .await;
        let client = create_test_client_with_l2_auth(&server.url());
        assert_eq!(client.cancel_market_orders(None, None).await.unwrap(), body);
        mock.assert_async().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_rate_limit_with_empty_body_and_retry_after_variants() {
        let mut server = Server::new_async().await;
        let client = create_test_client_with_l2_auth(&server.url());
        for (header, expected) in [
            (None, None),
            (Some("invalid"), None),
            (Some("0"), Some(std::time::Duration::ZERO)),
            (
                Some("Wed, 21 Oct 2015 07:28:00 GMT"),
                Some(std::time::Duration::ZERO),
            ),
        ] {
            let mut mock = server
                .mock("GET", "/order-scoring")
                .match_query(Matcher::Any)
                .with_status(429);
            if let Some(header) = header {
                mock = mock.with_header("retry-after", header);
            }
            let mock = mock.create_async().await;
            match client.is_order_scoring("123").await.unwrap_err() {
                PolyfillError::RateLimit {
                    message,
                    retry_after,
                } => {
                    assert!(message.contains("429"));
                    assert_eq!(retry_after, expected);
                },
                error => panic!("unexpected error {error:?}"),
            }
            mock.assert_async().await;
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_http_error_body_is_bounded() {
        let mut server = Server::new_async().await;
        let body = format!("diagnostic {}DO_NOT_RETAIN", "é".repeat(8192));
        let mock = server
            .mock("GET", "/order-scoring")
            .match_query(Matcher::Any)
            .with_status(500)
            .with_body(body)
            .create_async()
            .await;
        let client = create_test_client_with_l2_auth(&server.url());
        match client.is_order_scoring("123").await.unwrap_err() {
            PolyfillError::Api {
                status, message, ..
            } => {
                assert_eq!(status, 500);
                assert!(message.contains("diagnostic"));
                assert!(!message.contains("DO_NOT_RETAIN"));
                assert!(message.len() < 4200);
            },
            error => panic!("unexpected error {error:?}"),
        }
        mock.assert_async().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_api_error_handling() {
        let mut server = Server::new_async().await;

        let mock = server
            .mock("GET", "/book")
            .match_query(Matcher::UrlEncoded(
                "token_id".into(),
                "invalid_token".into(),
            ))
            .with_status(404)
            .with_header("content-type", "application/json")
            .with_body(r#"{"error": "Market not found"}"#)
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let result = client.get_order_book("invalid_token").await;

        mock.assert_async().await;
        assert!(result.is_err());

        let error = result.unwrap_err();
        // The error should be either Network or Api error
        assert!(
            matches!(error, PolyfillError::Network { .. })
                || matches!(error, PolyfillError::Api { .. })
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_network_error_handling() {
        // Test with invalid URL to simulate network error
        let client = create_test_client("http://invalid-host-that-does-not-exist.com");
        let result = client.get_order_book("0x123").await;

        assert!(result.is_err());
        let error = result.unwrap_err();
        assert!(matches!(error, PolyfillError::Network { .. }));
    }

    #[test]
    fn test_client_url_validation() {
        let client = create_test_client("https://test.example.com");
        assert_eq!(client.base_url, "https://test.example.com");

        let client2 = create_test_client("http://localhost:8080");
        assert_eq!(client2.base_url, "http://localhost:8080");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_midpoints_batch() {
        let mut server = Server::new_async().await;
        let mock_response = r#"{
            "0x123": "0.755",
            "0x456": "0.623"
        }"#;

        let mock = server
            .mock("POST", "/midpoints")
            .match_body(Matcher::JsonString(
                r#"[{"token_id":"0x123"},{"token_id":"0x456"}]"#.to_string(),
            ))
            .with_header("content-type", "application/json")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(mock_response)
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let token_ids = vec!["0x123".to_string(), "0x456".to_string()];
        let result = client.get_midpoints(&token_ids).await;

        mock.assert_async().await;
        assert!(result.is_ok());
        let midpoints = result.unwrap();
        assert_eq!(midpoints.len(), 2);
        assert_eq!(
            midpoints.get("0x123").unwrap(),
            &Decimal::from_str("0.755").unwrap()
        );
        assert_eq!(
            midpoints.get("0x456").unwrap(),
            &Decimal::from_str("0.623").unwrap()
        );
    }

    #[test]
    fn test_client_configuration() {
        let client = create_test_client("https://test.example.com");

        // Test initial state
        assert!(client.signer.is_none());
        assert!(client.api_creds.is_none());

        // Test with auth
        let auth_client = create_test_client_with_auth("https://test.example.com");
        assert!(auth_client.signer.is_some());
        assert_eq!(auth_client.chain_id, 137);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_ok() {
        let mut server = Server::new_async().await;
        let mock_response = r#"{"status": "ok"}"#;

        let mock = server
            .mock("GET", "/ok")
            .with_header("content-type", "application/json")
            .with_status(200)
            .with_body(mock_response)
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let result = client.get_ok().await;

        mock.assert_async().await;
        assert!(result);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_prices_batch() {
        let mut server = Server::new_async().await;
        let mock_response = r#"{
            "0x123": {
                "BUY": "0.755",
                "SELL": "0.745"
            },
            "0x456": {
                "BUY": "0.623",
                "SELL": "0.613"
            }
        }"#;

        let mock = server
            .mock("POST", "/prices")
            .match_body(Matcher::JsonString(
                r#"[{"token_id":"0x123","side":"BUY"},{"token_id":"0x456","side":"SELL"}]"#
                    .to_string(),
            ))
            .with_header("content-type", "application/json")
            .with_status(200)
            .with_body(mock_response)
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let book_params = vec![
            crate::types::BookParams {
                token_id: "0x123".to_string(),
                side: Side::BUY,
            },
            crate::types::BookParams {
                token_id: "0x456".to_string(),
                side: Side::SELL,
            },
        ];
        let result = client.get_prices(&book_params).await;

        mock.assert_async().await;
        assert!(result.is_ok());
        let prices = result.unwrap();
        assert_eq!(prices.len(), 2);
        assert!(prices.contains_key("0x123"));
        assert!(prices.contains_key("0x456"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_server_time() {
        let mut server = Server::new_async().await;
        let mock_response = "1234567890"; // Plain text response

        let mock = server
            .mock("GET", "/time")
            .with_status(200)
            .with_body(mock_response)
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let result = client.get_server_time().await;

        mock.assert_async().await;
        assert!(result.is_ok());
        let timestamp = result.unwrap();
        assert_eq!(timestamp, 1234567890);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_create_or_derive_api_key() {
        let mut server = Server::new_async().await;
        let mock_response = r#"{
            "apiKey": "test-api-key-123",
            "secret": "test-secret-456",
            "passphrase": "test-passphrase"
        }"#;

        // Mock both create and derive endpoints since the method tries both
        let create_mock = server
            .mock("POST", "/auth/api-key")
            .with_header("content-type", "application/json")
            .with_status(200)
            .with_body(mock_response)
            .create_async()
            .await;

        let client = create_test_client_with_auth(&server.url());
        let result = client.create_or_derive_api_key(None).await;

        create_mock.assert_async().await;
        assert!(result.is_ok());
        let api_creds = result.unwrap();
        assert_eq!(api_creds.api_key, "test-api-key-123");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_create_or_derive_api_key_falls_back_on_api_error() {
        let mut server = Server::new_async().await;

        // Create fails with a status error -> should fall back to derive.
        let create_mock = server
            .mock("POST", "/auth/api-key")
            .with_status(400)
            .with_header("content-type", "application/json")
            .with_body(r#"{"error":"key exists"}"#)
            .create_async()
            .await;

        let derive_mock = server
            .mock("GET", "/auth/derive-api-key")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{"apiKey":"derived-api-key","secret":"derived-secret","passphrase":"derived-pass"}"#,
            )
            .create_async()
            .await;

        let client = create_test_client_with_auth(&server.url());
        let result = client.create_or_derive_api_key(None).await;

        create_mock.assert_async().await;
        derive_mock.assert_async().await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap().api_key, "derived-api-key");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_create_or_derive_api_key_does_not_fallback_on_non_api_error() {
        let mut server = Server::new_async().await;

        // Create returns 200 but with invalid JSON -> not an API status error.
        let create_mock = server
            .mock("POST", "/auth/api-key")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body("not-json")
            .create_async()
            .await;

        // If we incorrectly fall back, this would be called.
        let derive_mock = server
            .mock("GET", "/auth/derive-api-key")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{"apiKey":"derived-api-key","secret":"derived-secret","passphrase":"derived-pass"}"#,
            )
            .expect(0)
            .create_async()
            .await;

        let client = create_test_client_with_auth(&server.url());
        let result = client.create_or_derive_api_key(None).await;

        create_mock.assert_async().await;
        derive_mock.assert_async().await;
        assert!(result.is_err());
    }
    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_order_books_batch() {
        let mut server = Server::new_async().await;
        let mock_response = r#"[
            {
                "market": "0x123",
                "asset_id": "0x123",
                "hash": "test-hash",
                "timestamp": "1234567890",
                "bids": [{"price": "0.75", "size": "100.0"}],
                "asks": [{"price": "0.76", "size": "50.0"}],
                "min_order_size": "1",
                "neg_risk": false,
                "tick_size": "0.01",
                "last_trade_price": null
            }
        ]"#;

        let mock = server
            .mock("POST", "/books")
            .match_body(Matcher::JsonString(r#"[{"token_id":"0x123"}]"#.to_string()))
            .with_header("content-type", "application/json")
            .with_status(200)
            .with_body(mock_response)
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let token_ids = vec!["0x123".to_string()];
        let result = client.get_order_books(&token_ids).await;

        mock.assert_async().await;
        if let Err(e) = &result {
            println!("Error: {:?}", e);
        }
        assert!(result.is_ok());
        let books = result.unwrap();
        assert_eq!(books.len(), 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_order_args_creation() {
        // Test OrderArgs creation and default values
        let order_args = ClientOrderArgs::new(
            "0x123",
            Decimal::from_str("0.75").unwrap(),
            Decimal::from_str("100.0").unwrap(),
            Side::BUY,
        );

        assert_eq!(order_args.token_id, "0x123");
        assert_eq!(order_args.price, Decimal::from_str("0.75").unwrap());
        assert_eq!(order_args.size, Decimal::from_str("100.0").unwrap());
        assert_eq!(order_args.side, Side::BUY);

        // Test default
        let default_args = ClientOrderArgs::default();
        assert_eq!(default_args.token_id, "");
        assert_eq!(default_args.price, Decimal::ZERO);
        assert_eq!(default_args.size, Decimal::ZERO);
        assert_eq!(default_args.side, Side::BUY);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn limit_orders_use_client_builder_code_unless_overridden() {
        use rust_decimal_macros::dec;

        let mut server = Server::new_async().await;
        let tick_size_mock = server
            .mock("GET", "/tick-size")
            .match_query(Matcher::UrlEncoded("token_id".into(), "123456".into()))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(r#"{"minimum_tick_size":"0.01"}"#)
            .create_async()
            .await;

        let client = ClobClient::from_config(ClientConfig {
            base_url: server.url(),
            chain: 137,
            private_key: Some(
                "0x1234567890123456789012345678901234567890123456789012345678901234".to_string(),
            ),
            builder_code: Some(
                "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_string(),
            ),
            ..ClientConfig::default()
        })
        .expect("test auth client with builder code");
        let options = CreateOrderOptions {
            tick_size: Some(Decimal::from_str("0.01").unwrap()),
            neg_risk: Some(false),
        };

        let prepared = client
            .prepare_order_path("123456", Some(&options), None, None)
            .await
            .unwrap();
        let order = prepared
            .create_limit_order(
                Side::BUY,
                Decimal::from_str("0.45").unwrap(),
                Decimal::from_str("12.34").unwrap(),
                Some(1_900_000_000),
            )
            .unwrap();

        let mut args = ClientOrderArgs::new("123456", dec!(0.45), dec!(12.34), Side::BUY);
        let ordinary = client.create_order(&args, Some(&options)).await.unwrap();
        assert_eq!(ordinary.builder, order.builder);
        assert_eq!(args.builder_code, None);
        args.builder_code = Some(crate::orders::BYTES32_ZERO.to_owned());
        let overridden = client.create_order(&args, Some(&options)).await.unwrap();
        assert_eq!(overridden.builder, crate::orders::BYTES32_ZERO);

        tick_size_mock.assert_async().await;
        assert_eq!(order.token_id, "123456");
        assert_eq!(
            order.builder,
            "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        );
        assert_eq!(order.metadata, crate::orders::BYTES32_ZERO);
    }

    #[tokio::test]
    async fn prepared_orders_only_fetch_metadata_at_preparation() {
        use rust_decimal_macros::dec;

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
        let path = client
            .prepare_order_path("123", None, None, None)
            .await
            .unwrap();
        assert_eq!(path.token_id(), "123");
        tick.assert_async().await;
        risk.assert_async().await;

        let post = server.mock("POST", "/order")
            .match_body(Matcher::PartialJson(json!({
                "order": {"tokenId":"123", "side":"BUY", "expiration":"1900000000"},
                "orderType":"GTD", "postOnly":true
            })))
            .with_body(r#"{"success":true,"orderID":"1","status":"live","makingAmount":"1","takingAmount":"1"}"#)
            .expect(2)
            .create_async().await;
        let options = PostOrderOptions {
            order_type: OrderType::GTD,
            post_only: true,
            defer_exec: false,
        };
        for price in [dec!(0.01), dec!(0.99)] {
            let response = client
                .create_and_post_prepared_order(
                    &path,
                    Side::BUY,
                    price,
                    dec!(10),
                    Some(1_900_000_000),
                    Some(&options),
                )
                .await
                .unwrap();
            assert!(response.success);
        }
        for price in [dec!(0.009), dec!(0.991), dec!(1)] {
            let err = client
                .create_and_post_prepared_order(&path, Side::BUY, price, dec!(10), None, None)
                .await
                .unwrap_err();
            assert!(matches!(err, PolyfillError::Validation { .. }));
        }
        tick.assert_async().await;
        risk.assert_async().await;
        post.assert_async().await;

        let clone = path.clone();
        path.invalidate();
        assert!(clone
            .create_limit_order(Side::BUY, dec!(0.50), dec!(10), None)
            .is_err());
        assert!(path
            .create_market_order(Side::BUY, dec!(10), dec!(0.50), OrderType::FOK)
            .is_err());

        server.reset();
        let new_tick = server
            .mock("GET", "/tick-size?token_id=123")
            .with_body(r#"{"minimum_tick_size":"0.001"}"#)
            .create_async()
            .await;
        let new_risk = server
            .mock("GET", "/neg-risk?token_id=123")
            .with_body(r#"{"neg_risk":true}"#)
            .create_async()
            .await;
        let updated = client
            .prepare_order_path(path.token_id(), None, None, None)
            .await
            .unwrap();
        updated
            .create_limit_order(Side::BUY, dec!(0.009), dec!(10), None)
            .unwrap();
        new_tick.assert_async().await;
        new_risk.assert_async().await;
    }

    #[tokio::test]
    async fn prepared_submission_rejects_a_different_account() {
        use rust_decimal_macros::dec;

        let server = Server::new_async().await;
        let client = create_test_client_with_l2_auth(&server.url());
        let other = crate::orders::OrderBuilder::new(
            format!("0x{}", "12".repeat(32)).parse().unwrap(),
            None,
            None,
        );
        let path = other
            .prepare_order_path(137, "123", dec!(0.01), false, None, None)
            .unwrap();
        let err = client
            .create_and_post_prepared_order(&path, Side::BUY, dec!(0.50), dec!(10), None, None)
            .await
            .unwrap_err();
        assert!(matches!(err, PolyfillError::Validation { .. }));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_clob_market_info_success() {
        let mut server = Server::new_async().await;
        let mock = server
            .mock("GET", "/clob-markets/condition-1")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{
                    "c":"0x1111111111111111111111111111111111111111111111111111111111111111",
                    "gst":"ready",
                    "t":[{"t":"123","o":"YES"},{"t":"456","o":"NO"}],
                    "mos":"5",
                    "mts":"0.01",
                    "rfqe":true,
                    "itode":false,
                    "ibce":false,
                    "nr":false,
                    "fd":{"r":"0.01","e":2,"to":false},
                    "oas":"3600"
                }"#,
            )
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let info = client.get_clob_market_info("condition-1").await.unwrap();

        mock.assert_async().await;
        assert_eq!(
            info.c.as_deref(),
            Some("0x1111111111111111111111111111111111111111111111111111111111111111")
        );
        assert_eq!(info.t.len(), 2);
        assert_eq!(info.exchange().unwrap(), crate::Exchange::V2);
        assert_eq!(info.mos, Decimal::from_str("5").unwrap());
        assert_eq!(info.mts, Decimal::from_str("0.01").unwrap());
        assert_eq!(info.tbf, Decimal::ZERO);
        assert_eq!(info.fd.unwrap().e, 2);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_builder_fee_rate_uses_v2_endpoint() {
        let mut server = Server::new_async().await;
        let builder_code = "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
        let mock = server
            .mock("GET", format!("/fees/builder-fees/{builder_code}").as_str())
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{
                    "builder_maker_fee_rate_bps": 5,
                    "builder_taker_fee_rate_bps": 12
                }"#,
            )
            .create_async()
            .await;

        let client = create_test_client_with_l2_auth(&server.url());
        let response = client.get_builder_fee_rate(builder_code).await.unwrap();

        mock.assert_async().await;
        assert_eq!(response.builder_maker_fee_rate_bps, 5);
        assert_eq!(response.builder_taker_fee_rate_bps, 12);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_post_order_uses_v2_wire_shape_and_typed_response() {
        let mut server = Server::new_async().await;
        let mock = server
            .mock("POST", "/order")
            .match_body(Matcher::JsonString(
                json!({
                    "order": {
                        "salt": 42,
                        "maker": "0x1111111111111111111111111111111111111111",
                        "signer": "0x2222222222222222222222222222222222222222",
                        "tokenId": "123",
                        "makerAmount": "100",
                        "takerAmount": "250",
                        "expiration": "1900000000",
                        "side": "BUY",
                        "signatureType": 0,
                        "timestamp": "1713916800000",
                        "metadata": "0x0000000000000000000000000000000000000000000000000000000000000000",
                        "builder": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                        "signature": "0xdeadbeef"
                    },
                    "owner": "test_key",
                    "orderType": "GTD",
                    "postOnly": true,
                    "deferExec": true
                })
                .to_string(),
            ))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{
                    "success":true,
                    "orderID":"order-1",
                    "status":"live",
                    "makingAmount":"100",
                    "takingAmount":"250",
                    "transactionsHashes":["0xabc"],
                    "tradeIds":["trade-1"],
                    "errorMsg":""
                }"#,
            )
            .create_async()
            .await;

        let client = create_test_client_with_l2_auth(&server.url());
        let response = client
            .post_order(
                sample_signed_order(),
                Some(&PostOrderOptions {
                    order_type: OrderType::GTD,
                    post_only: true,
                    defer_exec: true,
                }),
            )
            .await
            .unwrap();

        mock.assert_async().await;
        assert!(response.success);
        assert_eq!(response.order_id, "order-1");
        assert_eq!(response.status, "live");
        assert_eq!(response.transactions_hashes, vec!["0xabc".to_string()]);
        assert_eq!(response.trade_ids, vec!["trade-1".to_string()]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_post_order_rejects_post_only_for_fak() {
        let client = create_test_client_with_l2_auth("https://test.example.com");
        let err = client
            .post_order(
                sample_signed_order(),
                Some(&PostOrderOptions {
                    order_type: OrderType::FAK,
                    post_only: true,
                    defer_exec: false,
                }),
            )
            .await
            .unwrap_err();

        assert!(matches!(err, PolyfillError::Validation { .. }));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_post_order_rejects_expiration_for_non_gtd() {
        let client = create_test_client_with_l2_auth("https://test.example.com");
        let err = client
            .post_order(
                sample_signed_order(),
                Some(&PostOrderOptions {
                    order_type: OrderType::GTC,
                    post_only: false,
                    defer_exec: false,
                }),
            )
            .await
            .unwrap_err();

        assert!(matches!(err, PolyfillError::Validation { .. }));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_cancel_endpoints_parse_typed_responses() {
        let mut server = Server::new_async().await;
        let cancel_mock = server
            .mock("DELETE", "/order")
            .match_body(Matcher::JsonString(r#"{"orderID":"order-1"}"#.to_string()))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(r#"{"canceled":["order-1"],"notCanceled":{}}"#)
            .create_async()
            .await;
        let cancel_orders_mock = server
            .mock("DELETE", "/orders")
            .match_body(Matcher::JsonString(r#"["order-1","order-2"]"#.to_string()))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(r#"{"canceled":["order-1"],"notCanceled":{"order-2":"already filled"}}"#)
            .create_async()
            .await;
        let cancel_all_mock = server
            .mock("DELETE", "/cancel-all")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(r#"{"canceled":["order-9"],"notCanceled":{}}"#)
            .create_async()
            .await;

        let client = create_test_client_with_l2_auth(&server.url());
        let cancel = client.cancel("order-1").await.unwrap();
        let cancel_many = client
            .cancel_orders(&["order-1".to_string(), "order-2".to_string()])
            .await
            .unwrap();
        let cancel_all = client.cancel_all().await.unwrap();

        cancel_mock.assert_async().await;
        cancel_orders_mock.assert_async().await;
        cancel_all_mock.assert_async().await;
        assert_eq!(cancel.canceled, vec!["order-1".to_string()]);
        assert_eq!(
            cancel_many.not_canceled.get("order-2"),
            Some(&"already filled".to_string())
        );
        assert_eq!(cancel_all.canceled, vec!["order-9".to_string()]);
    }

    #[tokio::test]
    async fn open_order_asset_filter_requires_a_market() {
        let mut server = Server::new_async().await;
        let mock = server
            .mock("GET", "/data/orders")
            .match_query(Matcher::AllOf(vec![
                Matcher::UrlEncoded("asset_id".into(), "123".into()),
                Matcher::UrlEncoded("market".into(), "m".into()),
            ]))
            .with_body(r#"{"data":[],"next_cursor":"LTE="}"#)
            .create_async()
            .await;
        let client = create_test_client_with_l2_auth(&server.url());
        let mut params = crate::types::OpenOrderParams {
            id: None,
            asset_id: Some("123".into()),
            market: None,
        };
        for market in [None, Some(" ".into())] {
            params.market = market;
            assert!(matches!(
                client.get_orders(Some(&params), None).await,
                Err(PolyfillError::Validation { .. })
            ));
        }
        params.market = Some("m".into());
        assert!(client
            .get_orders(Some(&params), None)
            .await
            .unwrap()
            .is_empty());
        mock.assert_async().await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_orders_parses_typed_pages() {
        let mut server = Server::new_async().await;
        let first_page = server
            .mock("GET", "/data/orders")
            .match_query(Matcher::UrlEncoded("next_cursor".into(), "MA==".into()))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{
                    "data": [{
                        "associate_trades": ["trade-1"],
                        "id": "order-1",
                        "status": "LIVE",
                        "market": "market-1",
                        "original_size": "10",
                        "outcome": "Yes",
                        "maker_address": "0x1111111111111111111111111111111111111111",
                        "owner": "0x2222222222222222222222222222222222222222",
                        "price": "0.55",
                        "side": "BUY",
                        "size_matched": "1.5",
                        "asset_id": "asset-1",
                        "expiration": "0",
                        "type": "GTC",
                        "created_at": "1713916800"
                    }],
                    "next_cursor": "CURSOR1"
                }"#,
            )
            .create_async()
            .await;
        let second_page = server
            .mock("GET", "/data/orders")
            .match_query(Matcher::UrlEncoded("next_cursor".into(), "CURSOR1".into()))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{
                    "data": [{
                        "associate_trades": [],
                        "id": "order-2",
                        "status": "LIVE",
                        "market": "market-1",
                        "original_size": "20",
                        "outcome": "No",
                        "maker_address": "0x1111111111111111111111111111111111111111",
                        "owner": "0x2222222222222222222222222222222222222222",
                        "price": "0.45",
                        "side": "SELL",
                        "size_matched": "0",
                        "asset_id": "asset-2",
                        "expiration": "0",
                        "type": "GTC",
                        "created_at": "1713916810"
                    }],
                    "next_cursor": "LTE="
                }"#,
            )
            .create_async()
            .await;

        let client = create_test_client_with_l2_auth(&server.url());
        let orders = client.get_orders(None, None).await.unwrap();

        first_page.assert_async().await;
        second_page.assert_async().await;
        assert_eq!(orders.len(), 2);
        assert_eq!(orders[0].id, "order-1");
        assert_eq!(orders[1].id, "order-2");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_trades_flattens_paginated_data() {
        let mut server = Server::new_async().await;
        let first_page = server
            .mock("GET", "/data/trades")
            .match_query(Matcher::UrlEncoded("next_cursor".into(), "MA==".into()))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{
                    "data": [{"id": "trade-1", "price": "0.55"}],
                    "next_cursor": "CURSOR1"
                }"#,
            )
            .create_async()
            .await;
        let second_page = server
            .mock("GET", "/data/trades")
            .match_query(Matcher::UrlEncoded("next_cursor".into(), "CURSOR1".into()))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{
                    "data": [
                        {"id": "trade-2", "price": "0.45"},
                        {"id": "trade-3", "price": "0.60"}
                    ],
                    "next_cursor": "LTE="
                }"#,
            )
            .create_async()
            .await;

        let client = create_test_client_with_l2_auth(&server.url());
        let trades = client.get_trades(None, None).await.unwrap();

        first_page.assert_async().await;
        second_page.assert_async().await;
        assert_eq!(trades.len(), 3);
        assert_eq!(trades[0]["id"], "trade-1");
        assert_eq!(trades[1]["id"], "trade-2");
        assert_eq!(trades[2]["id"], "trade-3");
        assert!(trades.iter().all(|trade| trade.is_object()));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_get_fee_rate_bps_success() {
        let mut server = Server::new_async().await;
        let mock = server
            .mock("GET", "/fee-rate")
            .match_query(Matcher::UrlEncoded("token_id".into(), "123".into()))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(r#"{"base_fee":1000}"#)
            .create_async()
            .await;

        let client = create_test_client(&server.url());
        let rate = client.get_fee_rate_bps("123").await.unwrap();

        mock.assert_async().await;
        assert_eq!(rate, 1000);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn test_rfq_endpoints_happy_path() {
        let mut server = Server::new_async().await;

        // create_rfq_request
        let create_request = RfqCreateRequest {
            asset_in: "some_asset_in".to_string(),
            asset_out: "some_asset_out".to_string(),
            amount_in: "100".to_string(),
            amount_out: "200".to_string(),
            user_type: 0,
        };
        let create_request_mock = server
            .mock("POST", "/rfq/request")
            .match_body(Matcher::JsonString(
                json!({
                    "assetIn": "some_asset_in",
                    "assetOut": "some_asset_out",
                    "amountIn": "100",
                    "amountOut": "200",
                    "userType": 0
                })
                .to_string(),
            ))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(r#"{"requestId":"req123","expiry":1744936318}"#)
            .create_async()
            .await;

        // cancel_rfq_request
        let cancel_request_mock = server
            .mock("DELETE", "/rfq/request")
            .match_body(Matcher::JsonString(r#"{"requestId":"req123"}"#.to_string()))
            .with_status(200)
            .with_body("OK")
            .create_async()
            .await;

        // get_rfq_requests
        let rfq_requests_mock = server
            .mock("GET", "/rfq/data/requests")
            .match_query(Matcher::AllOf(vec![
                Matcher::UrlEncoded("offset".into(), "MA==".into()),
                Matcher::UrlEncoded("limit".into(), "10".into()),
                Matcher::UrlEncoded("state".into(), "active".into()),
                Matcher::UrlEncoded("requestIds[]".into(), "req123".into()),
                Matcher::UrlEncoded("markets[]".into(), "some_market".into()),
            ]))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{
                    "data": [{
                        "requestId": "req123",
                        "userAddress": "0xabc",
                        "proxyAddress": "0xdef",
                        "condition": "some_condition_id",
                        "token": "some_token_id",
                        "complement": "some_complement",
                        "side": "BUY",
                        "sizeIn": 100,
                        "sizeOut": 200,
                        "price": 0.5,
                        "state": "active",
                        "expiry": 1744936318
                    }],
                    "next_cursor": "MA==",
                    "limit": 10,
                    "count": 1
                }"#,
            )
            .create_async()
            .await;

        // create_rfq_quote
        let create_quote = RfqCreateQuote {
            request_id: "req123".to_string(),
            asset_in: "some_asset_in".to_string(),
            asset_out: "some_asset_out".to_string(),
            amount_in: "100".to_string(),
            amount_out: "200".to_string(),
            user_type: 0,
        };
        let create_quote_mock = server
            .mock("POST", "/rfq/quote")
            .match_body(Matcher::JsonString(
                json!({
                    "requestId": "req123",
                    "assetIn": "some_asset_in",
                    "assetOut": "some_asset_out",
                    "amountIn": "100",
                    "amountOut": "200",
                    "userType": 0
                })
                .to_string(),
            ))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(r#"{"quoteId":"q123"}"#)
            .create_async()
            .await;

        // cancel_rfq_quote
        let cancel_quote_mock = server
            .mock("DELETE", "/rfq/quote")
            .match_body(Matcher::JsonString(r#"{"quoteId":"q123"}"#.to_string()))
            .with_status(200)
            .with_body("OK")
            .create_async()
            .await;

        // get_rfq_requester_quotes
        let requester_quotes_mock = server
            .mock("GET", "/rfq/data/requester/quotes")
            .match_query(Matcher::AllOf(vec![
                Matcher::UrlEncoded("offset".into(), "MA==".into()),
                Matcher::UrlEncoded("limit".into(), "10".into()),
                Matcher::UrlEncoded("state".into(), "active".into()),
                Matcher::UrlEncoded("quoteIds[]".into(), "q123".into()),
                Matcher::UrlEncoded("requestIds[]".into(), "req123".into()),
            ]))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{
                    "data": [{
                        "quoteId": "q123",
                        "requestId": "req123",
                        "userAddress": "0xabc",
                        "proxyAddress": "0xdef",
                        "condition": "some_condition_id",
                        "token": "some_token_id",
                        "complement": "some_complement",
                        "side": "BUY",
                        "sizeIn": 100,
                        "sizeOut": 200,
                        "price": 0.5,
                        "matchType": "matched",
                        "state": "active"
                    }],
                    "next_cursor": "MA==",
                    "limit": 10,
                    "count": 1
                }"#,
            )
            .create_async()
            .await;

        // get_rfq_quoter_quotes
        let quoter_quotes_mock = server
            .mock("GET", "/rfq/data/quoter/quotes")
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{
                    "data": [],
                    "next_cursor": "MA==",
                    "limit": 10,
                    "count": 0
                }"#,
            )
            .create_async()
            .await;

        // get_rfq_best_quote
        let best_quote_mock = server
            .mock("GET", "/rfq/data/best-quote")
            .match_query(Matcher::UrlEncoded("requestId".into(), "req123".into()))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(
                r#"{
                    "quoteId": "q123",
                    "requestId": "req123",
                    "userAddress": "0xabc",
                    "proxyAddress": "0xdef",
                    "condition": "some_condition_id",
                    "token": "some_token_id",
                    "complement": "some_complement",
                    "side": "BUY",
                    "sizeIn": 100,
                    "sizeOut": 200,
                    "price": 0.5,
                    "matchType": "matched",
                    "state": "active"
                }"#,
            )
            .create_async()
            .await;

        // accept_rfq_quote
        let exec = RfqOrderExecutionRequest {
            request_id: "req123".to_string(),
            quote_id: "q123".to_string(),
            maker: "0xmaker".to_string(),
            signer: "0xsigner".to_string(),
            taker: "0xtaker".to_string(),
            expiration: 1_740_000_000,
            nonce: "123".to_string(),
            fee_rate_bps: "1000".to_string(),
            side: "BUY".to_string(),
            token_id: "123".to_string(),
            maker_amount: "100".to_string(),
            taker_amount: "200".to_string(),
            signature_type: 2,
            signature: "0xsig".to_string(),
            salt: 42,
            owner: "owner".to_string(),
        };

        let accept_mock = server
            .mock("POST", "/rfq/request/accept")
            .match_body(Matcher::JsonString(
                json!({
                    "requestId": "req123",
                    "quoteId": "q123",
                    "maker": "0xmaker",
                    "signer": "0xsigner",
                    "taker": "0xtaker",
                    "expiration": 1740000000,
                    "nonce": "123",
                    "feeRateBps": "1000",
                    "side": "BUY",
                    "tokenId": "123",
                    "makerAmount": "100",
                    "takerAmount": "200",
                    "signatureType": 2,
                    "signature": "0xsig",
                    "salt": 42,
                    "owner": "owner"
                })
                .to_string(),
            ))
            .with_status(200)
            .with_body("OK")
            .create_async()
            .await;

        // approve_rfq_order
        let approve_mock = server
            .mock("POST", "/rfq/quote/approve")
            .match_body(Matcher::JsonString(
                json!({
                    "requestId": "req123",
                    "quoteId": "q123",
                    "maker": "0xmaker",
                    "signer": "0xsigner",
                    "taker": "0xtaker",
                    "expiration": 1740000000,
                    "nonce": "123",
                    "feeRateBps": "1000",
                    "side": "BUY",
                    "tokenId": "123",
                    "makerAmount": "100",
                    "takerAmount": "200",
                    "signatureType": 2,
                    "signature": "0xsig",
                    "salt": 42,
                    "owner": "owner"
                })
                .to_string(),
            ))
            .with_status(200)
            .with_header("content-type", "application/json")
            .with_body(r#"{"tradeIds":["t1","t2"]}"#)
            .create_async()
            .await;

        let client = create_test_client_with_l2_auth(&server.url());

        let created = client.create_rfq_request(&create_request).await.unwrap();
        assert_eq!(created.request_id, "req123");
        assert_eq!(created.expiry, 1_744_936_318);
        create_request_mock.assert_async().await;

        client.cancel_rfq_request("req123").await.unwrap();
        cancel_request_mock.assert_async().await;

        let params = RfqRequestsParams {
            offset: Some("MA==".to_string()),
            limit: Some(10),
            state: Some("active".to_string()),
            request_ids: vec!["req123".to_string()],
            markets: vec!["some_market".to_string()],
            ..Default::default()
        };
        let requests = client.get_rfq_requests(Some(&params)).await.unwrap();
        assert_eq!(requests.data.len(), 1);
        assert_eq!(requests.data[0].request_id, "req123");
        rfq_requests_mock.assert_async().await;

        let quote = client.create_rfq_quote(&create_quote).await.unwrap();
        assert_eq!(quote.quote_id, "q123");
        create_quote_mock.assert_async().await;

        client.cancel_rfq_quote("q123").await.unwrap();
        cancel_quote_mock.assert_async().await;

        let quote_params = RfqQuotesParams {
            offset: Some("MA==".to_string()),
            limit: Some(10),
            state: Some("active".to_string()),
            quote_ids: vec!["q123".to_string()],
            request_ids: vec!["req123".to_string()],
            ..Default::default()
        };

        let requester_quotes = client
            .get_rfq_requester_quotes(Some(&quote_params))
            .await
            .unwrap();
        assert_eq!(requester_quotes.data.len(), 1);
        requester_quotes_mock.assert_async().await;

        let quoter_quotes = client.get_rfq_quoter_quotes(None).await.unwrap();
        assert_eq!(quoter_quotes.data.len(), 0);
        quoter_quotes_mock.assert_async().await;

        let best = client.get_rfq_best_quote("req123").await.unwrap();
        assert_eq!(best.quote_id, "q123");
        best_quote_mock.assert_async().await;

        client.accept_rfq_quote(&exec).await.unwrap();
        accept_mock.assert_async().await;

        let approved = client.approve_rfq_order(&exec).await.unwrap();
        assert_eq!(approved.trade_ids, vec!["t1".to_string(), "t2".to_string()]);
        approve_mock.assert_async().await;
    }
}
