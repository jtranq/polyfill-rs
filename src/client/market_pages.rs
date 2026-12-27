use super::{ClobClient, PolyfillError, Result};
use crate::{decode::fast_parse, types::SimplifiedMarketsResponse};
use bytes::Bytes;
use hyper_util::client::legacy::connect::HttpInfo;
use parking_lot::Mutex;
use reqwest::header::{
    HeaderMap, HeaderValue, CACHE_CONTROL, ETAG, IF_MODIFIED_SINCE, LAST_MODIFIED, VARY,
};
use reqwest::{StatusCode, Url};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

// Keep just the last page. Pagination must not retain the whole market catalogue.
#[derive(Default)]
pub(super) struct PageCache(Mutex<Option<Arc<Page>>>);

// Clones can use different HTTP pools with different default headers.
impl Clone for PageCache {
    fn clone(&self) -> Self {
        Self::default()
    }
}

// reqwest adds default headers (including Origin) after building a request.
// Even a single client can have its public HTTP pool replaced between reads.
// Only reuse a recent body when the response has the same socket endpoints.
// Limit the window to one public listing refresh interval.
fn endpoints(response: &reqwest::Response) -> Option<(SocketAddr, SocketAddr)> {
    let info = response.extensions().get::<HttpInfo>()?;
    Some((info.local_addr(), info.remote_addr()))
}

struct Page {
    endpoints: (SocketAddr, SocketAddr),
    stored: Instant,
    url: Url,
    modified: HeaderValue,
    body: Bytes,
}

// Only reuse the public listing format. Other variants and resources with
// a stronger ETag validator keep the ordinary full response path.
fn public_page(headers: &HeaderMap) -> bool {
    let mut public = false;
    for value in headers.get_all(CACHE_CONTROL) {
        for part in value.to_str().unwrap_or("no-store").split(',') {
            let directive = part.split('=').next().unwrap_or_default().trim();
            if directive.eq_ignore_ascii_case("private")
                || directive.eq_ignore_ascii_case("no-store")
            {
                return false;
            }
            public |= directive.eq_ignore_ascii_case("public");
        }
    }
    public
        && !headers.contains_key(ETAG)
        && headers.get_all(VARY).iter().all(|value| {
            value.to_str().is_ok_and(|v| {
                v.split(',').all(|name| {
                    let name = name.trim();
                    name.eq_ignore_ascii_case("accept-encoding")
                        || name.eq_ignore_ascii_case("origin")
                })
            })
        })
}

impl PageCache {
    pub(super) async fn fetch(
        &self,
        client: &ClobClient,
        cursor: Option<&str>,
    ) -> Result<SimplifiedMarketsResponse> {
        let mut request = client.simplified_markets_request(cursor).build()?;
        let url = request.url().clone();
        let previous = self
            .0
            .lock()
            .as_ref()
            .filter(|page| page.url == url && page.stored.elapsed() < Duration::from_secs(30))
            .cloned();
        if let Some(page) = &previous {
            request
                .headers_mut()
                .insert(IF_MODIFIED_SINCE, page.modified.clone());
        }
        let failed = |e| PolyfillError::network(format!("Request failed: {e}"), e);
        let mut response = client.http_client.execute(request).await.map_err(failed)?;
        if let Some(page) = previous {
            if response.status() == StatusCode::NOT_MODIFIED
                && response.url() == &url
                && endpoints(&response) == Some(page.endpoints)
                && response.headers().get(LAST_MODIFIED) == Some(&page.modified)
                && public_page(response.headers())
            {
                return fast_parse::parse_json_fast_owned(&page.body);
            }
            // Never remove a newer page installed by another request.
            self.0.lock().take_if(|current| Arc::ptr_eq(current, &page));
            if response.status() == StatusCode::NOT_MODIFIED {
                // A different edge may have an older copy. Ask for its actual body.
                response = client
                    .simplified_markets_request(cursor)
                    .send()
                    .await
                    .map_err(failed)?;
            }
        }
        let response = ClobClient::ensure_success(response).await?;
        let Some((modified, endpoints)) = response
            .headers()
            .get(LAST_MODIFIED)
            .filter(|value| {
                response.status() == StatusCode::OK
                    && response.url() == &url
                    && public_page(response.headers())
                    && value
                        .to_str()
                        .is_ok_and(|s| chrono::DateTime::parse_from_rfc2822(s).is_ok())
            })
            .cloned()
            .zip(endpoints(&response))
        else {
            return ClobClient::parse_json_response(response).await;
        };
        let body = response
            .bytes()
            .await
            .map_err(|e| PolyfillError::network(format!("Failed to read response body: {e}"), e))?;
        let page = fast_parse::parse_json_fast_owned(&body)?;
        if body.len() <= 1024 * 1024 {
            *self.0.lock() = Some(Arc::new(Page {
                endpoints,
                stored: Instant::now(),
                url,
                modified,
                body,
            }));
        }
        Ok(page)
    }
}
