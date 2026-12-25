//! Construct market orders from a managed, sequenced WebSocket book.
use super::*;
use crate::book::OrderBookManager;
use crate::types::BookCursor;

#[derive(Clone, Debug, PartialEq)]
pub(super) struct MarketInputs {
    pub(super) market: String,
    pub(super) tick_size: Decimal,
    pub(super) neg_risk: bool,
    pub(super) min_order_size: Decimal,
}

impl From<&OrderBookSummary> for MarketInputs {
    fn from(book: &OrderBookSummary) -> Self {
        Self {
            market: book.market.clone(),
            tick_size: book.tick_size,
            neg_risk: book.neg_risk,
            min_order_size: book.min_order_size,
        }
    }
}

/// Token-specific trading rules for [`ClobClient::create_market_order_from_book`].
/// Prices, balances and fees are never stored in this path.
#[derive(Clone, Debug)]
pub struct PreparedMarketOrderPath {
    exchange: Exchange,
    token_id: String,
    origin: String,
    owner: std::sync::Weak<TokenCache>,
    inputs: Snapshot<MarketInputs>,
}

impl ClobClient {
    /// Read trading rules once from `GET /book`. Prepare after subscribing.
    /// Use `WebSocketStream::with_order_metadata` with the built-in feed.
    /// For a custom feed, call [`Self::invalidate_order_metadata`] on tick
    /// changes, gaps or disconnects. Prepare a new path after invalidation
    /// or conflicting metadata. Refresh explicitly when minimum sizes may
    /// have changed.
    pub async fn prepare_market_order_path(
        &self,
        token_id: &str,
    ) -> Result<PreparedMarketOrderPath> {
        let exchange = self.order_builder()?.exchange();
        let inputs = self
            .order_metadata
            .markets
            .get(&self.base_url, token_id, Duration::ZERO, async {
                let book = self.fetch_order_book(token_id).await?;
                if book.asset_id != token_id
                    || book.market.is_empty()
                    || book.min_order_size < Decimal::ZERO
                {
                    return Err(PolyfillError::validation(
                        "Invalid market metadata for the requested token",
                    ));
                }
                crate::orders::validate_price(book.tick_size, book.tick_size)?;
                // This fetch supplies the market cache itself. Comparing it with
                // its previous value here would invalidate our own refresh.
                self.order_metadata.check_limit_inputs(&book);
                Ok(MarketInputs::from(&book))
            })
            .await?;
        inputs.value()?;
        Ok(PreparedMarketOrderPath {
            exchange,
            token_id: token_id.to_owned(),
            origin: self.base_url.clone(),
            owner: Arc::downgrade(&self.order_metadata),
            inputs,
        })
    }

    fn market_inputs<'a>(
        &self,
        path: &'a PreparedMarketOrderPath,
        args: &MarketOrderArgs,
    ) -> Result<&'a MarketInputs> {
        if path.exchange != self.order_builder()?.exchange()
            || args.token_id != path.token_id
            || path.origin != self.base_url
            || !path.owner.ptr_eq(&Arc::downgrade(&self.order_metadata))
        {
            return Err(PolyfillError::validation(
                "Market path must match this client, exchange and token",
            ));
        }
        path.inputs.value()
    }

    /// Use a price you already know. No depth or liquidity check is made.
    /// The caller supplies the actual execution bound. Tick, minimum size,
    /// path validity and any stricter price limit are still checked. Providing
    /// a balance may require fee requests.
    pub async fn create_market_order_at_price<'a>(
        &self,
        path: &PreparedMarketOrderPath,
        args: impl Into<MarketOrderInput<'a>>,
        price: Decimal,
    ) -> Result<SignedOrderRequest> {
        let request = args.into();
        let inputs = self.market_inputs(path, request.args)?;
        let mut order = self.market_args(request)?;
        crate::orders::validate_price_limit(&order, price)?;
        order.price_limit = Some(price);
        self.sign_market_order(order, request.unit, None, inputs, price, || {
            path.inputs.value().map(|_| ())
        })
        .await
    }

    /// Submit a supplied-price market order once with its FOK or FAK policy.
    /// As with [`Self::create_market_order_at_price`], liquidity is not checked.
    pub async fn create_and_post_market_order_at_price<'a>(
        &self,
        path: &PreparedMarketOrderPath,
        args: impl Into<MarketOrderInput<'a>>,
        price: Decimal,
    ) -> Result<PostOrderResponse> {
        let request = args.into();
        let signed = self
            .create_market_order_at_price(path, request, price)
            .await?;
        self.post_order(
            signed,
            Some(&PostOrderOptions {
                order_type: request.args.order_type,
                ..Default::default()
            }),
        )
        .await
    }

    /// Sign against full managed depth with no REST book fallback.
    ///
    /// `max_age` bounds the age of the exchange timestamp. This requires a
    /// synchronized clock, a continuously polled feed and a sequenced book.
    /// Balance-adjusted buys use the same fee lookups and TTL as REST orders.
    /// A changed execution price while awaiting fees requires a new decision.
    pub async fn create_market_order_from_book<'a>(
        &self,
        path: &PreparedMarketOrderPath,
        books: &OrderBookManager,
        args: impl Into<MarketOrderInput<'a>>,
        max_age: Duration,
    ) -> Result<SignedOrderRequest> {
        let request = args.into();
        let args = request.args;
        let inputs = self.market_inputs(path, args)?;
        let order = self.market_args(request)?;
        let quote = || {
            books.with_book(&path.token_id, |book| {
                if book.token_id != path.token_id
                    || !matches!(book.ws_cursor, BookCursor::Sequenced { .. })
                    || book.last_delta_sequence != 0
                    || !book.is_valid()
                {
                    return Err(PolyfillError::validation(
                        "A continuous, uncrossed WebSocket book is required",
                    ));
                }
                let age = (chrono::Utc::now() - book.timestamp).to_std();
                if !age.is_ok_and(|age| age <= max_age) {
                    return Err(PolyfillError::validation(
                        "Local book timestamp is stale or in the future",
                    ));
                }
                crate::orders::OrderBuilder::price_from_best(
                    book.market_levels(args.side),
                    args.amount,
                    request.unit,
                    args.order_type,
                )
            })
        };
        let price = quote()?;
        self.sign_market_order(order, request.unit, None, inputs, price, || {
            // Never hold a book lock over a fee request or cryptographic signing.
            if (self.order_builder()?.is_external()
                || (args.side == Side::BUY && args.user_usdc_balance.is_some()))
                && quote()? != price
            {
                return Err(PolyfillError::validation(
                    "Execution price changed during order preparation",
                ));
            }
            path.inputs.value().map(|_| ())
        })
        .await
    }

    /// Build from managed depth and submit once using the same FOK or FAK policy.
    pub async fn create_and_post_market_order_from_book<'a>(
        &self,
        path: &PreparedMarketOrderPath,
        books: &OrderBookManager,
        args: impl Into<MarketOrderInput<'a>>,
        max_age: Duration,
    ) -> Result<PostOrderResponse> {
        let args = args.into();
        let order = self
            .create_market_order_from_book(path, books, args, max_age)
            .await?;
        self.post_order(
            order,
            Some(&PostOrderOptions {
                order_type: args.args.order_type,
                ..PostOrderOptions::default()
            }),
        )
        .await
    }
}
