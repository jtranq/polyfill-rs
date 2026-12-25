//! Read-only API key management and explicit trading eligibility checks.
use super::*;

const READONLY_KEY: &str = "/auth/readonly-api-key";

#[derive(Debug, Deserialize, PartialEq, Eq)]
pub struct GeoblockResponse {
    pub blocked: bool,
    pub ip: String,
    pub country: String,
    pub region: String,
}

impl ClobClient {
    /// Check the location of this connection without sending CLOB credentials.
    /// This is separate from account restrictions and engine availability.
    pub async fn check_geoblock(&self) -> Result<GeoblockResponse> {
        self.geoblock_at("https://polymarket.com").await
    }

    async fn geoblock_at(&self, origin: &str) -> Result<GeoblockResponse> {
        let response = self
            .http_client
            .get(format!("{origin}/api/geoblock"))
            .send()
            .await?;
        Ok(Self::ensure_success(response).await?.json().await?)
    }

    pub(super) fn access_request(
        &self,
        method: Method,
        path: &str,
        body: Option<Vec<u8>>,
    ) -> Result<RequestBuilder> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let credentials = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;
        let headers = create_l2_headers_with_body_bytes(
            signer,
            credentials,
            method.as_str(),
            path,
            body.as_deref(),
        )?;
        Ok(match body {
            Some(bytes) => {
                self.create_request_with_json_bytes(method, path, headers.into_iter(), bytes)
            },
            None => self.create_request_with_headers(method, path, headers.into_iter()),
        })
    }

    /// Whether the authenticated account is restricted to closing positions.
    /// A missing response field is an error and must not be treated as clearance.
    pub async fn closed_only_mode(&self) -> Result<bool> {
        #[derive(Deserialize)]
        struct Status {
            closed_only: bool,
        }
        let response = self
            .access_request(Method::GET, "/auth/ban-status/closed-only", None)?
            .send()
            .await?;
        Ok(Self::ensure_success(response)
            .await?
            .json::<Status>()
            .await?
            .closed_only)
    }

    /// Create a read-only key. The client's trading credentials are unchanged.
    pub async fn create_readonly_api_key(&self) -> Result<String> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Created {
            api_key: String,
        }
        let response = self
            .access_request(Method::POST, READONLY_KEY, None)?
            .send()
            .await?;
        let key = Self::ensure_success(response)
            .await?
            .json::<Created>()
            .await?
            .api_key;
        if key.trim().is_empty() {
            return Err(PolyfillError::parse("Missing read-only API key", None));
        }
        Ok(key)
    }

    /// List read-only keys using the trading account's L2 credentials.
    pub async fn readonly_api_keys(&self) -> Result<Vec<String>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Keys {
            readonly_api_keys: Vec<String>,
        }
        let response = self
            .access_request(Method::GET, "/auth/readonly-api-keys", None)?
            .send()
            .await?;
        Ok(Self::ensure_success(response)
            .await?
            .json::<Keys>()
            .await?
            .readonly_api_keys)
    }

    /// Revoke one read-only key without deleting the trading key.
    pub async fn delete_readonly_api_key(&self, key: &str) -> Result<()> {
        if key.trim().is_empty() {
            return Err(PolyfillError::validation("A read-only key is required"));
        }
        let bytes = Self::serialize_json_body(&serde_json::json!({"key":key}))?;
        let response = self
            .access_request(Method::DELETE, READONLY_KEY, Some(bytes))?
            .send()
            .await?;
        Self::ensure_success(response).await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mockito::{Matcher, Server};

    fn account(url: &str) -> ClobClient {
        ClobClient::from_config(ClientConfig {
            base_url: url.into(),
            private_key: Some("11".repeat(32)),
            api_credentials: Some(ApiCreds {
                api_key: "trading-key".into(),
                secret: "dGVzdA==".into(),
                passphrase: "pass".into(),
            }),
            ..Default::default()
        })
        .unwrap()
    }

    #[tokio::test]
    async fn readonly_key_lifecycle_uses_the_trading_account() {
        let mut s = Server::new_async().await;
        let create = s
            .mock("POST", READONLY_KEY)
            .match_header("poly_api_key", "trading-key")
            .with_body(r#"{"apiKey":"read"}"#)
            .create_async()
            .await;
        let list = s
            .mock("GET", "/auth/readonly-api-keys")
            .match_header("poly_api_key", "trading-key")
            .with_body(r#"{"readonlyApiKeys":["read"]}"#)
            .create_async()
            .await;
        let delete = s
            .mock("DELETE", READONLY_KEY)
            .match_header("poly_signature", Matcher::Any)
            .match_header("poly_api_key", "trading-key")
            .match_body(r#"{"key":"read"}"#)
            .with_status(204)
            .create_async()
            .await;
        let c = account(&s.url());
        let key = c.create_readonly_api_key().await.unwrap();
        assert_eq!(key, "read");
        assert_eq!(c.readonly_api_keys().await.unwrap(), ["read"]);
        c.delete_readonly_api_key(&key).await.unwrap();
        assert!(c.delete_readonly_api_key("").await.is_err());
        for m in [create, list, delete] {
            m.assert_async().await;
        }
    }

    #[tokio::test]
    async fn location_and_account_status_are_independent() {
        let mut s = Server::new_async().await;
        let geo = s
            .mock("GET", "/api/geoblock")
            .match_header("poly_api_key", Matcher::Missing)
            .match_header("poly_signature", Matcher::Missing)
            .with_body(r#"{"ip":"192.0.2.1","blocked":false,"country":"XX","region":""}"#)
            .create_async()
            .await;
        let status = s
            .mock("GET", "/auth/ban-status/closed-only")
            .match_header("poly_api_key", "trading-key")
            .with_body(r#"{"closed_only":true}"#)
            .create_async()
            .await;
        let c = account(&s.url());
        assert!(!c.geoblock_at(&s.url()).await.unwrap().blocked);
        assert!(c.closed_only_mode().await.unwrap());
        geo.assert_async().await;
        status.assert_async().await;
    }

    #[tokio::test]
    async fn missing_status_and_failed_revocation_are_not_success() {
        let mut s = Server::new_async().await;
        let _status = s
            .mock("GET", "/auth/ban-status/closed-only")
            .with_body("{}")
            .create_async()
            .await;
        let _delete = s
            .mock("DELETE", READONLY_KEY)
            .with_status(403)
            .create_async()
            .await;
        let c = account(&s.url());
        assert!(c.closed_only_mode().await.is_err());
        assert!(c.delete_readonly_api_key("read").await.is_err());
        assert!(ClobClient::new(&s.url()).readonly_api_keys().await.is_err());
    }
}
