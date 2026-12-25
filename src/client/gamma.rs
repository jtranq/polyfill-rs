//! Gamma discovery through [`ClobClient::gamma`]. Market and event listings
//! use opaque cursors. Tags, series and teams still use offsets.
pub use super::public::{GammaEvent, GammaMarket, SearchResults};
use super::*;
use crate::orders::PreparedOrderPath;
use crate::types::null_as_default;

#[derive(Clone, Copy)]
pub struct GammaClient<'a>(&'a ClobClient);

#[derive(Debug, Default, Serialize)]
pub struct MarketFilters<'a> {
    pub limit: Option<u32>,
    pub closed: Option<bool>,
    pub order: Option<&'a str>,
    pub ascending: Option<bool>,
    pub tag_id: Option<u64>,
    pub slug: Option<&'a str>,
    #[serde(rename = "condition_ids")]
    pub condition_id: Option<&'a str>,
    #[serde(rename = "clob_token_ids")]
    pub token_id: Option<&'a str>,
    #[serde(rename = "liquidity_num_min")]
    pub liquidity_min: Option<Decimal>,
    #[serde(rename = "volume_num_min")]
    pub volume_min: Option<Decimal>,
    pub end_date_min: Option<&'a str>,
    pub end_date_max: Option<&'a str>,
    pub uma_resolution_status: Option<&'a str>,
}

#[derive(Debug, Default, Serialize)]
pub struct EventFilters<'a> {
    pub limit: Option<u32>,
    pub closed: Option<bool>,
    pub live: Option<bool>,
    pub order: Option<&'a str>,
    pub ascending: Option<bool>,
    pub tag_id: Option<u64>,
    pub tag_slug: Option<&'a str>,
    pub series_id: Option<u64>,
    pub slug: Option<&'a str>,
    pub title_search: Option<&'a str>,
    pub liquidity_min: Option<Decimal>,
    pub volume_min: Option<Decimal>,
    pub end_date_min: Option<&'a str>,
    pub end_date_max: Option<&'a str>,
}

#[derive(Debug, Deserialize)]
pub struct MarketPage {
    #[serde(deserialize_with = "null_as_default")]
    pub markets: Vec<GammaMarket>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct EventPage {
    #[serde(deserialize_with = "null_as_default")]
    pub events: Vec<GammaEvent>,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct Tag {
    pub id: String,
    pub label: Option<String>,
    pub slug: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct Series {
    pub id: String,
    pub slug: Option<String>,
    pub title: Option<String>,
    pub recurrence: Option<String>,
    pub active: Option<bool>,
    pub closed: Option<bool>,
    #[serde(default, deserialize_with = "null_as_default")]
    pub events: Vec<GammaEvent>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Sport {
    pub id: u64,
    pub sport: Option<String>,
    pub name: Option<String>,
    pub primary_tag_id: Option<u64>,
    pub resolution: Option<String>,
    pub tags: Option<String>,
    pub series: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct Team {
    pub id: u64,
    pub name: Option<String>,
    pub league: Option<String>,
    pub abbreviation: Option<String>,
    pub record: Option<String>,
}

impl ClobClient {
    /// Reuse the HTTP connection pool without sending trading credentials.
    pub fn gamma(&self) -> GammaClient<'_> {
        GammaClient(self)
    }
}

impl GammaClient<'_> {
    fn get(&self, endpoint: &str) -> RequestBuilder {
        self.0
            .http_client
            .get(format!("{}{}", self.0.gamma_url, endpoint))
    }

    fn listing(
        &self,
        path: &str,
        limit: Option<u32>,
        after: Option<&str>,
    ) -> Result<RequestBuilder> {
        if limit.is_some_and(|limit| !(1..=100).contains(&limit))
            || after.is_some_and(|a| a.trim().is_empty())
        {
            return Err(PolyfillError::validation(
                "Gamma requires a limit of 1 to 100 and a nonempty cursor when supplied",
            ));
        }
        Ok(self.get(path).query(&[("after_cursor", after)]))
    }

    /// Pass the previous page's `next_cursor` unchanged with the same filters.
    pub async fn markets(
        &self,
        filters: &MarketFilters<'_>,
        after: Option<&str>,
    ) -> Result<MarketPage> {
        ClobClient::public_get(
            self.listing("/markets/keyset", filters.limit, after)?
                .query(filters),
        )
        .await
    }

    /// Pass the previous page's `next_cursor` unchanged with the same filters.
    pub async fn events(
        &self,
        filters: &EventFilters<'_>,
        after: Option<&str>,
    ) -> Result<EventPage> {
        ClobClient::public_get(
            self.listing("/events/keyset", filters.limit, after)?
                .query(filters),
        )
        .await
    }

    pub async fn search(&self, term: &str, page: u32, limit: u32) -> Result<SearchResults> {
        self.0.search_events(term, page, limit).await
    }

    async fn by_slug<T: DeserializeOwned>(&self, resource: &str, slug: &str) -> Result<T> {
        if slug.trim().is_empty() || matches!(slug, "." | "..") {
            return Err(PolyfillError::validation("Expected a Gamma slug"));
        }
        let mut url = url::Url::parse(&self.0.gamma_url)?;
        url.path_segments_mut()
            .map_err(|_| PolyfillError::validation("Invalid Gamma URL"))?
            .pop_if_empty()
            .extend([resource, "slug", slug]);
        ClobClient::public_get(self.0.http_client.get(url)).await
    }

    /// The numeric Gamma ID is distinct from the CLOB condition ID.
    pub async fn market(&self, id: u64) -> Result<GammaMarket> {
        ClobClient::public_get(self.get(&format!("/markets/{id}"))).await
    }

    pub async fn market_by_slug(&self, slug: &str) -> Result<GammaMarket> {
        self.by_slug("markets", slug).await
    }

    pub async fn event(&self, id: u64) -> Result<GammaEvent> {
        ClobClient::public_get(self.get(&format!("/events/{id}"))).await
    }

    pub async fn event_by_slug(&self, slug: &str) -> Result<GammaEvent> {
        self.by_slug("events", slug).await
    }

    pub async fn tag(&self, id: u64) -> Result<Tag> {
        ClobClient::public_get(self.get(&format!("/tags/{id}"))).await
    }

    pub async fn tag_by_slug(&self, slug: &str) -> Result<Tag> {
        self.by_slug("tags", slug).await
    }

    fn offset(&self, path: &str, limit: u32, offset: u32) -> Result<RequestBuilder> {
        if limit == 0 {
            return Err(PolyfillError::validation(
                "Provide a positive Gamma page size",
            ));
        }
        Ok(self
            .get(path)
            .query(&[("limit", limit), ("offset", offset)]))
    }

    pub async fn tags(&self, limit: u32, offset: u32) -> Result<Vec<Tag>> {
        ClobClient::public_get(self.offset("/tags", limit, offset)?).await
    }

    /// List series without downloading every event. Use `series_by_id` to include events.
    pub async fn series(&self, limit: u32, offset: u32) -> Result<Vec<Series>> {
        ClobClient::public_get(
            self.offset("/series", limit, offset)?
                .query(&[("exclude_events", true)]),
        )
        .await
    }

    pub async fn series_by_id(&self, id: u64) -> Result<Series> {
        ClobClient::public_get(self.get(&format!("/series/{id}"))).await
    }

    pub async fn sports(&self) -> Result<Vec<Sport>> {
        ClobClient::public_get(self.get("/sports")).await
    }

    pub async fn teams(&self, league: Option<&str>, limit: u32, offset: u32) -> Result<Vec<Team>> {
        ClobClient::public_get(
            self.offset("/teams", limit, offset)?
                .query(&[("league", league)]),
        )
        .await
    }
}

impl GammaMarket {
    /// Select the token or position for an exact, unambiguous outcome label.
    pub fn trading_id(&self, outcome: &str) -> Result<&str> {
        let ids = self.trading_ids()?;
        let mut matches = self
            .outcomes
            .iter()
            .zip(ids)
            .filter(|(name, _)| *name == outcome);
        match (matches.next(), matches.next()) {
            (Some((_, id)), None) if !outcome.trim().is_empty() => Ok(id),
            _ => Err(PolyfillError::validation(
                "Missing or ambiguous Gamma outcome",
            )),
        }
    }

    /// Return the client and prepared path together so submission uses the same exchange.
    /// Gamma indicates eligibility at discovery time. The CLOB supplies order metadata.
    pub async fn prepare_outcome(
        &self,
        client: &ClobClient,
        outcome: &str,
    ) -> Result<(ClobClient, PreparedOrderPath)> {
        if self.active != Some(true)
            || self.closed != Some(false)
            || self.archived == Some(true)
            || self.accepting_orders != Some(true)
            || self.enable_order_book != Some(true)
            || self.trading_eligible == Some(false)
        {
            return Err(PolyfillError::validation(
                "Gamma market is not open for orders",
            ));
        }
        let id = self.trading_id(outcome)?;
        let trader = client.for_exchange(self.exchange()?);
        let path = trader.prepare_order_path(id, None, None, None).await?;
        Ok((trader, path))
    }
}
