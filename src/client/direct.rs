//! Sequential order submission and market reads on an explicitly opened HTTP/1.1 connection.
use super::*;
use hyper::client::conn::http1;
use hyper::Uri;
use hyper_rustls::{HttpsConnectorBuilder, MaybeHttpsStream};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioIo;
use reqwest::{Body, ResponseBuilderExt};
use tokio::net::TcpStream;
use tower::{service_fn, Service};
use tower_http::decompression::Decompression;

type Socket = MaybeHttpsStream<TokioIo<TcpStream>>;

struct Session {
    sender: http1::SendRequest<Body>,
    driver: http1::Connection<Socket, Body>,
}

/// One HTTP/1.1 connection for sequential submissions and public reads.
/// Use a separate connection for reads if they could delay a submission.
/// The caller drives both the socket and the response future in the same task.
///
/// A failed or cancelled exchange retires the socket. Reconcile an ambiguous
/// result before submitting again. No request is replayed or redirected.
pub struct OrderConnection<'a> {
    client: &'a ClobClient,
    host: HeaderValue,
    timeout: Duration,
    session: Option<Box<Session>>,
}

impl ClobClient {
    /// Open a dedicated connection before an order is needed. The timeout
    /// applies separately to opening and to each complete request.
    ///
    /// Uses system DNS and platform certificate verification independently
    /// of the pooled HTTP client's settings. Only numeric loopback addresses
    /// may use plaintext HTTP. Use the pooled client for concurrent orders.
    ///
    /// ```no_run
    /// # async fn example(client: &polyfill_rs::ClobClient, order: polyfill_rs::types::SignedOrderRequest) -> polyfill_rs::errors::Result<()> {
    /// let mut connection = client.open_order_connection(std::time::Duration::from_secs(3)).await?;
    /// connection.ping().await?;
    /// let reply = connection.post_order(order, None).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn open_order_connection(&self, timeout: Duration) -> Result<OrderConnection<'_>> {
        if timeout.is_zero() {
            return Err(PolyfillError::validation(
                "Order connection timeout must be positive",
            ));
        }
        let url = reqwest::Url::parse(&self.base_url)?;
        let local = match url.host() {
            Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
            Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
            _ => false,
        };
        if !(url.scheme() == "https" || (local && url.scheme() == "http"))
            || !url.username().is_empty()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return Err(PolyfillError::config(
                "Expected an HTTPS order endpoint without credentials, query or fragment",
            ));
        }
        let uri = url
            .as_str()
            .parse::<Uri>()
            .map_err(|_| PolyfillError::config("Invalid order endpoint"))?;
        let host = uri
            .authority()
            .and_then(|a| HeaderValue::from_str(a.as_str()).ok())
            .ok_or_else(|| PolyfillError::config("Missing order host"))?;
        let session = tokio::time::timeout(timeout, Session::open(uri))
            .await
            .map_err(|_| PolyfillError::timeout(timeout, "open order connection"))??;
        Ok(OrderConnection {
            client: self,
            host,
            timeout,
            session: Some(Box::new(session)),
        })
    }
}

impl Session {
    async fn open(uri: Uri) -> Result<Self> {
        let mut tcp = HttpConnector::new();
        tcp.enforce_http(false);
        tcp.set_nodelay(true);
        let provider = rustls::crypto::CryptoProvider::get_default()
            .cloned()
            .unwrap_or_else(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()));
        let mut connector = HttpsConnectorBuilder::new()
            .with_provider_and_platform_verifier(provider)
            .map_err(|e| PolyfillError::network("Order TLS configuration failed", e))?
            .https_or_http()
            .enable_http1()
            .wrap_connector(tcp);
        let stream = connector
            .call(uri)
            .await
            .map_err(|e| PolyfillError::Network {
                message: "Could not open order connection".into(),
                source: Some(e),
            })?;
        let (sender, driver) = http1::Builder::new()
            .writev(false)
            .handshake(stream)
            .await
            .map_err(connection_error)?;
        Ok(Self { sender, driver })
    }
}

fn connection_error(err: hyper::Error) -> PolyfillError {
    PolyfillError::network("Order connection interrupted", err)
}

impl OrderConnection<'_> {
    /// Whether the client already knows the socket cannot be used again.
    pub fn is_closed(&self) -> bool {
        self.session.is_none()
    }

    /// Submit a signed order with the same checks as [`ClobClient::post_order`].
    pub async fn post_order(
        &mut self,
        order: SignedOrderRequest,
        options: Option<&PostOrderOptions>,
    ) -> Result<PostOrderResponse> {
        self.client
            .post_order_via(order, options, |request| self.send(request))
            .await
    }

    /// Submit up to 15 orders. Inspect each result as in [`ClobClient::post_orders`].
    pub async fn post_orders(
        &mut self,
        orders: Vec<(SignedOrderRequest, PostOrderOptions)>,
    ) -> Result<Vec<PostOrderResponse>> {
        self.client
            .post_orders_via(orders, |request| self.send(request))
            .await
    }

    /// Fetch a book and check cached order metadata as in [`ClobClient::get_order_book`].
    pub async fn get_order_book(&mut self, token_id: &str) -> Result<OrderBookSummary> {
        let book = self.send(self.client.order_book_request(token_id)).await?;
        self.client.observe_order_book(token_id, &book);
        Ok(book)
    }

    /// Read one page of simplified markets on this connection.
    pub async fn get_simplified_markets(
        &mut self,
        next_cursor: Option<&str>,
    ) -> Result<crate::types::SimplifiedMarketsResponse> {
        self.send(self.client.simplified_markets_request(next_cursor))
            .await
    }

    /// Check this connection using the public server time endpoint.
    pub async fn ping(&mut self) -> Result<u64> {
        self.send(
            self.client
                .http_client
                .get(format!("{}/time", self.client.base_url)),
        )
        .await
    }

    async fn send<T: DeserializeOwned>(&mut self, request: RequestBuilder) -> Result<T> {
        let mut request = request.build()?;
        let url = request.url().clone();
        let mut wire = hyper::Request::new(request.body_mut().take().unwrap_or_default());
        *wire.method_mut() = request.method().clone();
        let read = request.method() == reqwest::Method::GET;
        *wire.uri_mut() = url[url::Position::BeforePath..url::Position::AfterQuery]
            .parse()
            .map_err(|_| PolyfillError::config("Invalid order path"))?;
        let headers = wire.headers_mut();
        *headers = std::mem::take(request.headers_mut());
        headers.insert(reqwest::header::HOST, self.host.clone());
        headers.insert(
            USER_AGENT,
            HeaderValue::from_static(concat!("polyfill-rs/", env!("CARGO_PKG_VERSION"))),
        );
        headers.insert(ACCEPT, HeaderValue::from_static("*/*"));
        headers.insert(
            reqwest::header::ACCEPT_ENCODING,
            HeaderValue::from_static(if read { "gzip" } else { "identity" }),
        );

        // Taking ownership before awaiting makes cancellation close the socket.
        // A late acknowledgement can never be mistaken for the next order's.
        let mut session = self
            .session
            .take()
            .ok_or_else(|| PolyfillError::validation("Open a new order connection"))?;
        let mut closed = false;
        let result = tokio::time::timeout(self.timeout, async {
            let Session { sender, driver } = &mut *session;
            let exchange = async {
                sender.ready().await.map_err(connection_error)?;
                let response = if read {
                    // Use the same streaming gzip decoder as the pooled client.
                    let service = service_fn(|request| sender.send_request(request));
                    Decompression::new(service)
                        .call(wire)
                        .await
                        .map_err(connection_error)?
                        .map(Body::wrap)
                } else {
                    sender
                        .send_request(wire)
                        .await
                        .map_err(connection_error)?
                        .map(Body::wrap)
                };
                let (parts, body) = response.into_parts();
                let mut response = hyper::Response::builder()
                    .url(url)
                    .status(parts.status)
                    .body(body)
                    .expect("valid response status");
                *response.headers_mut() = parts.headers;
                if read {
                    let response = ClobClient::ensure_success(response.into()).await?;
                    ClobClient::parse_json_response(response).await
                } else {
                    ClobClient::decode_order_response(response.into()).await
                }
            };
            tokio::pin!(exchange);
            tokio::select! {
                biased;
                result = &mut exchange => result,
                end = driver => {
                    closed = true;
                    // A server can send a complete response with Connection: close.
                    end.map_err(connection_error)?;
                    exchange.await
                }
            }
        })
        .await
        .map_err(|_| PolyfillError::timeout(self.timeout, "order connection"))?;
        if !closed && result.is_ok() && !session.sender.is_closed() {
            self.session = Some(session);
        }
        result
    }
}
