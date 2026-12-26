//! Authentication and cryptographic utilities for Polymarket API
//!
//! This module provides EIP-712 signing, HMAC authentication, and header generation
//! for secure communication with the Polymarket CLOB API.

use crate::errors::{PolyfillError, Result};
use crate::types::ApiCredentials;
use alloy_primitives::{hex::encode_prefixed, Address, B256, U256};
use alloy_signer::SignerSync;
use alloy_signer_local::PrivateKeySigner;
use alloy_sol_types::{eip712_domain, sol, Eip712Domain, SolStruct};
use base64::engine::Engine;
use hmac::{Hmac, Mac};
use reqwest::header::{HeaderName, HeaderValue};
use serde::Serialize;
use sha2::Sha256;
use std::borrow::Cow;
use std::collections::HashMap;
use std::ops::Deref;
use std::sync::{Arc, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

// Header constants
const POLY_ADDR_HEADER: &str = "poly_address";
const POLY_SIG_HEADER: &str = "poly_signature";
const POLY_TS_HEADER: &str = "poly_timestamp";
const POLY_NONCE_HEADER: &str = "poly_nonce";
const POLY_API_KEY_HEADER: &str = "poly_api_key";
const POLY_PASS_HEADER: &str = "poly_passphrase";

type Headers = HashMap<&'static str, String>;

pub trait HmacApiCredentials {
    fn api_key(&self) -> &str;
    fn passphrase(&self) -> &str;
    fn decoded_secret_bytes(&self) -> Result<Cow<'_, [u8]>>;
}

pub(crate) enum OrderEndpoint {
    Single,
    Batch,
}

// Created without a body or signature. These vary even when the URL,
// credentials and signer are the same.
#[derive(Debug)]
struct OrderTemplate {
    origin: String,
    address: Address,
    url: reqwest::Url,
    headers: reqwest::header::HeaderMap,
}

#[derive(Debug, Clone)]
pub struct PreparedApiCredentials {
    credentials: ApiCredentials,
    decoded_secret: Arc<[u8]>,
    order_mac: Hmac<Sha256>,
    key_header: HeaderValue,
    pass_header: HeaderValue,
    single: OnceLock<Arc<OrderTemplate>>,
    batch: OnceLock<Arc<OrderTemplate>>,
}

impl PreparedApiCredentials {
    pub fn try_new(credentials: ApiCredentials) -> Result<Self> {
        let decoded_secret: Arc<[u8]> = base64::engine::general_purpose::URL_SAFE
            .decode(&credentials.secret)
            .map(Into::into)
            .map_err(|e| PolyfillError::crypto(format!("Failed to decode base64 secret: {e}")))?;

        let sensitive = |value: &str| -> Result<HeaderValue> {
            let mut header = HeaderValue::from_str(value)
                .map_err(|_| PolyfillError::auth("Invalid API credential header"))?;
            header.set_sensitive(true);
            Ok(header)
        };

        Ok(Self {
            order_mac: Hmac::<Sha256>::new_from_slice(&decoded_secret)
                .map_err(|e| PolyfillError::crypto(format!("Invalid HMAC key: {e}")))?,
            key_header: sensitive(&credentials.api_key)?,
            pass_header: sensitive(&credentials.passphrase)?,
            single: OnceLock::new(),
            batch: OnceLock::new(),
            credentials,
            decoded_secret,
        })
    }

    // The signature covers the exact bytes handed to reqwest. Static headers
    // are shared by clones and replaced together when credentials rotate.
    pub(crate) fn order_request(
        &self,
        client: &reqwest::Client,
        origin: &str,
        address: Address,
        endpoint: OrderEndpoint,
        body: Vec<u8>,
    ) -> Result<reqwest::RequestBuilder> {
        let (cache, path) = match endpoint {
            OrderEndpoint::Single => (&self.single, "/order"),
            OrderEndpoint::Batch => (&self.batch, "/orders"),
        };
        // base_url and http_client are public and can change on a clone.
        // Only reuse the static request for the same destination and signer.
        let request = if let Some(template) = cache
            .get()
            .filter(|t| t.origin == origin && t.address == address)
        {
            let mut request = reqwest::Request::new(reqwest::Method::POST, template.url.clone());
            *request.headers_mut() = template.headers.clone();
            request
        } else {
            let request = client
                .post(format!("{origin}{path}"))
                .header(POLY_ADDR_HEADER, encode_prefixed(address.as_slice()))
                .header(POLY_API_KEY_HEADER, self.key_header.clone())
                .header(POLY_PASS_HEADER, self.pass_header.clone())
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .build()?;
            if cache.get().is_none() {
                let _ = cache.set(Arc::new(OrderTemplate {
                    origin: origin.to_owned(),
                    address,
                    url: request.url().clone(),
                    headers: request.headers().clone(),
                }));
            }
            request
        };
        let timestamp = get_current_unix_time_secs().to_string();
        let signature = hmac_signature(
            self.order_mac.clone(),
            &timestamp,
            "POST",
            path,
            Some(&body),
        );
        Ok(reqwest::RequestBuilder::from_parts(client.clone(), request)
            .header(HeaderName::from_static(POLY_SIG_HEADER), signature)
            .header(HeaderName::from_static(POLY_TS_HEADER), timestamp)
            .body(body))
    }

    pub fn credentials(&self) -> &ApiCredentials {
        &self.credentials
    }
}

impl Deref for PreparedApiCredentials {
    type Target = ApiCredentials;

    fn deref(&self) -> &Self::Target {
        &self.credentials
    }
}

impl HmacApiCredentials for ApiCredentials {
    fn api_key(&self) -> &str {
        &self.api_key
    }

    fn passphrase(&self) -> &str {
        &self.passphrase
    }

    fn decoded_secret_bytes(&self) -> Result<Cow<'_, [u8]>> {
        Ok(Cow::Owned(decode_secret_bytes(&self.secret)?))
    }
}

impl HmacApiCredentials for PreparedApiCredentials {
    fn api_key(&self) -> &str {
        &self.credentials.api_key
    }

    fn passphrase(&self) -> &str {
        &self.credentials.passphrase
    }

    fn decoded_secret_bytes(&self) -> Result<Cow<'_, [u8]>> {
        Ok(Cow::Borrowed(self.decoded_secret.as_ref()))
    }
}

pub(crate) type ExternalSigner = Arc<dyn alloy_signer::Signer + Send + Sync>;

#[derive(Clone)]
pub(crate) enum ClientSigner {
    Local(PrivateKeySigner),
    External(ExternalSigner),
}

// HMAC requests need the account address, never the wallet's private key.
pub trait L2Address {
    fn l2_address(&self) -> Address;
}

impl L2Address for PrivateKeySigner {
    fn l2_address(&self) -> Address {
        self.address()
    }
}

impl L2Address for ClientSigner {
    fn l2_address(&self) -> Address {
        self.address()
    }
}

impl ClientSigner {
    pub(crate) fn address(&self) -> Address {
        match self {
            Self::Local(s) => s.address(),
            Self::External(s) => s.address(),
        }
    }

    pub(crate) async fn l1_headers(&self, chain: u64, nonce: Option<U256>) -> Result<Headers> {
        let timestamp = get_current_unix_time_secs().to_string();
        let nonce = nonce.unwrap_or_default();
        let address = self.address();
        let (message, domain) = auth_payload(address, timestamp.clone(), nonce, chain);
        let signature = match self {
            Self::Local(signer) => local_auth_signature(signer, &message, &domain)?,
            Self::External(signer) => {
                external_signature(signer, &message, &domain, address).await?
            },
        };
        Ok(HashMap::from([
            (POLY_ADDR_HEADER, encode_prefixed(address.as_slice())),
            (POLY_SIG_HEADER, encode_prefixed(signature.as_bytes())),
            (POLY_TS_HEADER, timestamp),
            (POLY_NONCE_HEADER, nonce.to_string()),
        ]))
    }
}

async fn external_signature(
    signer: &ExternalSigner,
    message: &(impl SolStruct + Sync),
    domain: &Eip712Domain,
    expected: Address,
) -> Result<alloy_primitives::Signature> {
    let digest = message.eip712_signing_hash(domain);
    let signature = signer
        .sign_hash(&digest)
        .await
        .map_err(|e| PolyfillError::crypto(format!("External signer failed: {e}")))?;
    if signature.recover_address_from_prehash(&digest).ok() != Some(expected) {
        return Err(PolyfillError::crypto(
            "External signature does not match the configured account",
        ));
    }
    Ok(signature)
}

// EIP-712 struct for CLOB authentication
sol! {
    struct ClobAuth {
        address address;
        string timestamp;
        uint256 nonce;
        string message;
    }
}

// EIP-712 struct for order signing
sol! {
    struct Order {
        uint256 salt;
        address maker;
        address signer;
        uint256 tokenId;
        uint256 makerAmount;
        uint256 takerAmount;
        uint8 side;
        uint8 signatureType;
        uint256 timestamp;
        bytes32 metadata;
        bytes32 builder;
    }

    struct TypedDataSign {
        Order contents;
        string name;
        string version;
        uint256 chainId;
        address verifyingContract;
        bytes32 salt;
    }
}

const DEPOSIT_WALLET_NAME: &str = "DepositWallet";
const DEPOSIT_WALLET_VERSION: &str = "1";
const ERC7739_TYPED_DATA_SIGN_SALT: B256 = B256::ZERO;
const ORDER_TYPE_STRING: &str = "Order(uint256 salt,address maker,address signer,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,uint256 timestamp,bytes32 metadata,bytes32 builder)";

/// Exchange V2 and V3 sign the same order fields. Only the REST body carries `expiration`.
#[derive(Clone)]
pub struct SignedOrderMessage {
    pub salt: U256,
    pub maker: Address,
    pub signer: Address,
    pub token_id: U256,
    pub maker_amount: U256,
    pub taker_amount: U256,
    pub side: u8,
    pub signature_type: u8,
    pub timestamp: U256,
    pub metadata: B256,
    pub builder: B256,
}

/// Prepared EIP-712 domain for signing orders against one exchange contract.
#[derive(Clone)]
pub struct PreparedOrderDomain {
    domain: Eip712Domain,
    separator: OnceLock<B256>,
}

impl PreparedOrderDomain {
    pub fn new(chain_id: u64, verifying_contract: Address) -> Self {
        Self::with_version(chain_id, verifying_contract, "2")
    }

    pub(crate) fn with_version(
        chain_id: u64,
        verifying_contract: Address,
        version: &'static str,
    ) -> Self {
        let domain = eip712_domain!(
            name: "Polymarket CTF Exchange",
            version: version,
            chain_id: chain_id,
            verifying_contract: verifying_contract,
        );

        Self {
            separator: OnceLock::new(),
            domain,
        }
    }

    fn separator(&self) -> B256 {
        *self.separator.get_or_init(|| self.domain.separator())
    }

    pub(crate) fn contract(&self) -> Address {
        self.domain
            .verifying_contract
            .expect("order domains always set the exchange")
    }

    // Only the domain and the Solidity type are fixed. Encode every order with
    // Alloy, including the fresh salt, timestamp and all optional fields.
    fn order_digest(&self, order: &Order) -> B256 {
        static TYPE_HASH: OnceLock<B256> = OnceLock::new();
        let mut contents = alloy_primitives::Keccak256::new();
        contents.update(TYPE_HASH.get_or_init(|| order.eip712_type_hash()));
        contents.update(order.eip712_encode_data());

        let mut digest = alloy_primitives::Keccak256::new();
        digest.update([0x19, 0x01]);
        digest.update(self.separator());
        digest.update(contents.finalize());
        digest.finalize()
    }
}

/// Get current Unix timestamp in seconds
pub fn get_current_unix_time_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Time went backwards")
        .as_secs()
}

fn auth_payload(
    address: Address,
    timestamp: String,
    nonce: U256,
    chain: u64,
) -> (ClobAuth, Eip712Domain) {
    let message = "This message attests that I control the given wallet".to_string();

    let auth_struct = ClobAuth {
        address,
        timestamp,
        nonce,
        message,
    };

    let domain = eip712_domain!(
        name: "ClobAuthDomain",
        version: "1",
        chain_id: chain,
    );

    (auth_struct, domain)
}

fn local_auth_signature(
    signer: &PrivateKeySigner,
    message: &ClobAuth,
    domain: &Eip712Domain,
) -> Result<alloy_primitives::Signature> {
    signer
        .sign_typed_data_sync(message, domain)
        .map_err(|e| PolyfillError::crypto(format!("EIP-712 signature failed: {e}")))
}

/// Sign a CLOB authentication message on the signer's chain, defaulting to Polygon.
pub fn sign_clob_auth_message(
    signer: &PrivateKeySigner,
    timestamp: String,
    nonce: U256,
) -> Result<String> {
    let chain = signer.chain_id().unwrap_or(crate::DEFAULT_CHAIN_ID);
    let (message, domain) = auth_payload(signer.address(), timestamp, nonce, chain);
    let signature = local_auth_signature(signer, &message, &domain)?;
    Ok(encode_prefixed(signature.as_bytes()))
}

/// Sign order message using EIP-712
pub fn sign_order_message(
    signer: &impl SignerSync,
    order: SignedOrderMessage,
    chain_id: u64,
    verifying_contract: Address,
) -> Result<String> {
    let domain = PreparedOrderDomain::new(chain_id, verifying_contract);
    sign_order_message_with_domain(signer, order, &domain)
}

/// Sign order message using a prepared EIP-712 domain.
pub fn sign_order_message_with_domain(
    signer: &impl SignerSync,
    order: SignedOrderMessage,
    domain: &PreparedOrderDomain,
) -> Result<String> {
    let order = order_sol(order);

    let signature = signer
        .sign_typed_data_sync(&order, &domain.domain)
        .map_err(|e| PolyfillError::crypto(format!("Order signature failed: {}", e)))?;

    Ok(encode_prefixed(signature.as_bytes()))
}

// Keep the public SignerSync API on sign_typed_data_sync for custom signers.
pub(crate) fn sign_local_order(
    signer: &impl SignerSync,
    order: SignedOrderMessage,
    domain: &PreparedOrderDomain,
) -> Result<String> {
    let digest = domain.order_digest(&order_sol(order));
    let signature = signer
        .sign_hash_sync(&digest)
        .map_err(|e| PolyfillError::crypto(format!("Order signature failed: {e}")))?;
    Ok(encode_prefixed(signature.as_bytes()))
}

/// Sign a POLY_1271 deposit-wallet order using the ERC-7739 wrapper expected by
/// Polymarket's deposit wallet verifier.
///
/// The order itself must have `maker == signer == deposit_wallet` and
/// `signatureType == 3`. The EOA key signs a Solady `TypedDataSign(...)`
/// envelope under the CTF exchange order domain; the wire signature appends the
/// app-domain separator, order contents hash, order type string, and a uint16
/// big-endian type-string length.
pub fn sign_poly1271_order_message_with_domain(
    signer: &impl SignerSync,
    order: SignedOrderMessage,
    domain: &PreparedOrderDomain,
    deposit_wallet: Address,
    chain_id: u64,
) -> Result<String> {
    let envelope = deposit_envelope(order, deposit_wallet, chain_id)?;
    let inner = signer
        .sign_typed_data_sync(&envelope, &domain.domain)
        .map_err(|e| PolyfillError::crypto(format!("POLY_1271 order signature failed: {e}")))?;

    wrap_deposit_signature(inner, &envelope, domain)
}

pub(crate) async fn sign_external_order(
    signer: &ExternalSigner,
    expected: Address,
    order: SignedOrderMessage,
    domain: &PreparedOrderDomain,
    chain_id: u64,
) -> Result<String> {
    if order.signature_type == crate::orders::SigType::Poly1271 as u8 {
        let wallet = order.maker;
        let envelope = deposit_envelope(order, wallet, chain_id)?;
        let inner = external_signature(signer, &envelope, &domain.domain, expected).await?;
        wrap_deposit_signature(inner, &envelope, domain)
    } else {
        let signature =
            external_signature(signer, &order_sol(order), &domain.domain, expected).await?;
        Ok(encode_prefixed(signature.as_bytes()))
    }
}

fn deposit_envelope(
    order: SignedOrderMessage,
    deposit_wallet: Address,
    chain_id: u64,
) -> Result<TypedDataSign> {
    if order.maker != deposit_wallet || order.signer != deposit_wallet {
        return Err(PolyfillError::validation(
            "POLY_1271 orders require maker and signer to equal the deposit wallet",
        ));
    }

    let order = order_sol(order);
    let envelope = TypedDataSign {
        contents: order,
        name: DEPOSIT_WALLET_NAME.to_string(),
        version: DEPOSIT_WALLET_VERSION.to_string(),
        chainId: U256::from(chain_id),
        verifyingContract: deposit_wallet,
        salt: ERC7739_TYPED_DATA_SIGN_SALT,
    };

    Ok(envelope)
}

fn wrap_deposit_signature(
    inner: alloy_primitives::Signature,
    envelope: &TypedDataSign,
    domain: &PreparedOrderDomain,
) -> Result<String> {
    let app_domain_separator = domain.separator();
    let contents_hash = envelope.contents.eip712_hash_struct();
    let type_bytes = ORDER_TYPE_STRING.as_bytes();
    let type_len: u16 = type_bytes
        .len()
        .try_into()
        .map_err(|_| PolyfillError::validation("POLY_1271 order type string too long"))?;
    let mut wrapped = Vec::with_capacity(65 + 32 + 32 + type_bytes.len() + 2);
    wrapped.extend_from_slice(&inner.as_bytes());
    wrapped.extend_from_slice(app_domain_separator.as_slice());
    wrapped.extend_from_slice(contents_hash.as_slice());
    wrapped.extend_from_slice(type_bytes);
    wrapped.extend_from_slice(&type_len.to_be_bytes());

    Ok(encode_prefixed(wrapped))
}

fn order_sol(order: SignedOrderMessage) -> Order {
    Order {
        salt: order.salt,
        maker: order.maker,
        signer: order.signer,
        tokenId: order.token_id,
        makerAmount: order.maker_amount,
        takerAmount: order.taker_amount,
        side: order.side,
        signatureType: order.signature_type,
        timestamp: order.timestamp,
        metadata: order.metadata,
        builder: order.builder,
    }
}

/// Build HMAC signature for L2 authentication
///
/// Performs cryptographic message authentication using SHA-256 with
/// specialized key derivation and encoding schemes for API compliance.
pub fn build_hmac_signature<T>(
    secret: &str,
    timestamp: u64,
    method: &str,
    request_path: &str,
    body: Option<&T>,
) -> Result<String>
where
    T: ?Sized + Serialize,
{
    let decoded_secret = decode_secret_bytes(secret)?;
    let body_bytes =
        match body {
            Some(b) => Some(serde_json::to_vec(b).map_err(|e| {
                PolyfillError::parse(format!("Failed to serialize body: {}", e), None)
            })?),
            None => None,
        };

    build_hmac_signature_bytes(
        &decoded_secret,
        timestamp,
        method,
        request_path,
        body_bytes.as_deref(),
    )
}

pub fn build_hmac_signature_bytes(
    decoded_secret: &[u8],
    timestamp: u64,
    method: &str,
    request_path: &str,
    body_bytes: Option<&[u8]>,
) -> Result<String> {
    let mac = Hmac::<Sha256>::new_from_slice(decoded_secret)
        .map_err(|e| PolyfillError::crypto(format!("Invalid HMAC key: {}", e)))?;
    Ok(hmac_signature(
        mac,
        &timestamp.to_string(),
        method,
        request_path,
        body_bytes,
    ))
}

fn hmac_signature(
    mut mac: Hmac<Sha256>,
    timestamp: &str,
    method: &str,
    request_path: &str,
    body_bytes: Option<&[u8]>,
) -> String {
    mac.update(timestamp.as_bytes());
    let method_upper;
    let method_bytes = if method.bytes().all(|b| !b.is_ascii_lowercase()) {
        method.as_bytes()
    } else {
        method_upper = method.to_ascii_uppercase();
        method_upper.as_bytes()
    };
    mac.update(method_bytes);
    mac.update(request_path.as_bytes());
    if let Some(body_bytes) = body_bytes {
        mac.update(body_bytes);
    }

    let result = mac.finalize();

    base64::engine::general_purpose::URL_SAFE.encode(result.into_bytes())
}

fn decode_secret_bytes(secret: &str) -> Result<Vec<u8>> {
    base64::engine::general_purpose::URL_SAFE
        .decode(secret)
        .map_err(|e| PolyfillError::crypto(format!("Failed to decode base64 secret: {}", e)))
}

/// Create L1 headers for authentication (using private key signature)
///
/// Generates initial authentication envelope using elliptic curve cryptography
/// for establishing trusted communication channels with the distributed ledger API.
pub fn create_l1_headers(signer: &PrivateKeySigner, nonce: Option<U256>) -> Result<Headers> {
    // Capture temporal context for replay prevention at protocol boundary
    let timestamp = get_current_unix_time_secs().to_string();
    let nonce = nonce.unwrap_or(U256::ZERO);

    // Generate EIP-712 compliant signature for cryptographic proof of authority
    let signature = sign_clob_auth_message(signer, timestamp.clone(), nonce)?;
    let address = encode_prefixed(signer.address().as_slice());

    // Assemble primary authentication header set with identity binding
    Ok(HashMap::from([
        (POLY_ADDR_HEADER, address),
        (POLY_SIG_HEADER, signature),
        (POLY_TS_HEADER, timestamp),
        (POLY_NONCE_HEADER, nonce.to_string()),
    ]))
}

/// Create L2 headers for API calls (using API key and HMAC)
///
/// Assembles authentication header set with computed signature digest
/// to satisfy bilateral verification requirements at the protocol layer.
pub fn create_l2_headers<T>(
    signer: &impl L2Address,
    api_creds: &(impl HmacApiCredentials + ?Sized),
    method: &str,
    req_path: &str,
    body: Option<&T>,
) -> Result<Headers>
where
    T: ?Sized + Serialize,
{
    // Extract identity from signing authority for header binding
    let address = encode_prefixed(signer.l2_address().as_slice());
    let timestamp = get_current_unix_time_secs();

    // Generate cryptographic authenticator using temporal and message context
    let decoded_secret = api_creds.decoded_secret_bytes()?;
    let body_bytes =
        match body {
            Some(b) => Some(serde_json::to_vec(b).map_err(|e| {
                PolyfillError::parse(format!("Failed to serialize body: {}", e), None)
            })?),
            None => None,
        };
    let hmac_signature = build_hmac_signature_bytes(
        &decoded_secret,
        timestamp,
        method,
        req_path,
        body_bytes.as_deref(),
    )?;

    // Construct header map with authentication primitives in canonical order
    Ok(HashMap::from([
        (POLY_ADDR_HEADER, address),
        (POLY_SIG_HEADER, hmac_signature),
        (POLY_TS_HEADER, timestamp.to_string()),
        (POLY_API_KEY_HEADER, api_creds.api_key().to_string()),
        (POLY_PASS_HEADER, api_creds.passphrase().to_string()),
    ]))
}

pub fn create_l2_headers_with_body_bytes(
    signer: &impl L2Address,
    api_creds: &(impl HmacApiCredentials + ?Sized),
    method: &str,
    req_path: &str,
    body_bytes: Option<&[u8]>,
) -> Result<Headers> {
    let address = encode_prefixed(signer.l2_address().as_slice());
    let timestamp = get_current_unix_time_secs();
    let decoded_secret = api_creds.decoded_secret_bytes()?;
    let hmac_signature =
        build_hmac_signature_bytes(&decoded_secret, timestamp, method, req_path, body_bytes)?;

    Ok(HashMap::from([
        (POLY_ADDR_HEADER, address),
        (POLY_SIG_HEADER, hmac_signature),
        (POLY_TS_HEADER, timestamp.to_string()),
        (POLY_API_KEY_HEADER, api_creds.api_key().to_string()),
        (POLY_PASS_HEADER, api_creds.passphrase().to_string()),
    ]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn cached_order_digests_match_alloy_for_each_exchange_and_chain() {
        use crate::orders::Exchange;
        let v3 = alloy_primitives::address!("0xe3333700cA9d93003F00f0F71f8515005F6c00Aa");
        for (exchange, chain, risk, contract) in [
            (
                Exchange::V2,
                137,
                Some(false),
                alloy_primitives::address!("0xE111180000d2663C0091e4f400237545B87B996B"),
            ),
            (
                Exchange::V2,
                137,
                Some(true),
                alloy_primitives::address!("0xe2222d279d744050d28e00520010520000310F59"),
            ),
            (Exchange::V3, 137, None, v3),
            (Exchange::V3, 80002, None, v3),
        ] {
            let domain = exchange.domain(chain, risk).unwrap();
            let reference = eip712_domain!(
                name: "Polymarket CTF Exchange",
                version: if exchange == Exchange::V2 { "2" } else { "3" },
                chain_id: chain,
                verifying_contract: contract,
            );
            for n in 0..16u8 {
                let message = order_sol(SignedOrderMessage {
                    salt: U256::from(n),
                    maker: Address::repeat_byte(n),
                    signer: Address::repeat_byte(17 + n),
                    token_id: U256::MAX - U256::from(n),
                    maker_amount: U256::from(123_456 + u64::from(n)),
                    taker_amount: U256::from(654_321 - u64::from(n)),
                    side: n % 2,
                    signature_type: n % 3,
                    timestamp: U256::from(1_700_000_000_000u64 + u64::from(n)),
                    metadata: B256::repeat_byte(80 + n),
                    builder: B256::repeat_byte(120 + n),
                });
                assert_eq!(
                    domain.order_digest(&message),
                    message.eip712_signing_hash(&reference)
                );
            }
        }
    }

    #[test]
    fn test_unix_timestamp() {
        let timestamp = get_current_unix_time_secs();
        assert!(timestamp > 1_600_000_000); // Should be after 2020
    }

    #[test]
    fn order_request_signs_the_exact_bytes_sent() {
        let creds = PreparedApiCredentials::try_new(ApiCredentials {
            api_key: "id".into(),
            secret: "dGVzdA==".into(),
            passphrase: "pass".into(),
        })
        .unwrap();
        let http = reqwest::Client::new();
        let origin = "http://localhost";
        for (endpoint, path, host, address, salt) in [
            (OrderEndpoint::Single, "/order", origin, Address::ZERO, 12),
            (OrderEndpoint::Batch, "/orders", origin, Address::ZERO, 13),
            (OrderEndpoint::Single, "/order", origin, Address::ZERO, 14),
            (OrderEndpoint::Batch, "/orders", origin, Address::ZERO, 15),
            (
                OrderEndpoint::Single,
                "/order",
                "https://example.org/prefix",
                Address::ZERO,
                16,
            ),
            (
                OrderEndpoint::Single,
                "/order",
                origin,
                Address::repeat_byte(1),
                17,
            ),
        ] {
            let body = format!(r#"{{"owner":"id", "salt":{salt}}}"#).into_bytes();
            let req = creds
                .order_request(&http, host, address, endpoint, body.clone())
                .unwrap()
                .build()
                .unwrap();
            assert_eq!(req.url().as_str(), format!("{host}{path}"));
            let h = req.headers();
            let ts = h[POLY_TS_HEADER].to_str().unwrap().parse().unwrap();
            assert_eq!(req.body().unwrap().as_bytes().unwrap(), body);
            assert_eq!(
                h[POLY_SIG_HEADER],
                build_hmac_signature_bytes(b"test", ts, "POST", path, Some(&body)).unwrap()
            );
            assert_eq!(h[POLY_ADDR_HEADER], encode_prefixed(address.as_slice()));
            assert_eq!(h[POLY_API_KEY_HEADER], "id");
            assert_eq!(h[POLY_PASS_HEADER], "pass");
            assert!(h[POLY_PASS_HEADER].is_sensitive());
        }
    }

    #[test]
    fn test_hmac_signature() {
        let result = build_hmac_signature::<String>(
            "dGVzdF9zZWNyZXRfa2V5XzEyMzQ1",
            1234567890,
            "GET",
            "/test",
            None,
        );
        assert!(result.is_ok());
    }

    #[test]
    fn test_hmac_signature_with_body() {
        let body = r#"{"test": "data"}"#;
        let result = build_hmac_signature(
            "dGVzdF9zZWNyZXRfa2V5XzEyMzQ1",
            1234567890,
            "POST",
            "/orders",
            Some(body),
        );
        assert!(result.is_ok());
        let signature = result.unwrap();
        assert!(!signature.is_empty());
    }

    #[test]
    fn test_hmac_signature_consistency() {
        let secret = "dGVzdF9zZWNyZXRfa2V5XzEyMzQ1";
        let timestamp = 1234567890;
        let method = "GET";
        let path = "/test";

        let sig1 = build_hmac_signature::<String>(secret, timestamp, method, path, None).unwrap();
        let sig2 = build_hmac_signature::<String>(secret, timestamp, method, path, None).unwrap();

        // Same inputs should produce same signature
        assert_eq!(sig1, sig2);
    }

    #[test]
    fn test_hmac_signature_bytes_matches_serialized_body() {
        let secret = "dGVzdF9zZWNyZXRfa2V5XzEyMzQ1";
        let timestamp = 1234567890;
        let body = serde_json::json!({"orderID": "abc123"});
        let body_bytes = serde_json::to_vec(&body).unwrap();
        let decoded_secret = decode_secret_bytes(secret).unwrap();

        let object_signature =
            build_hmac_signature(secret, timestamp, "delete", "/order", Some(&body)).unwrap();
        let bytes_signature = build_hmac_signature_bytes(
            &decoded_secret,
            timestamp,
            "DELETE",
            "/order",
            Some(&body_bytes),
        )
        .unwrap();

        assert_eq!(object_signature, bytes_signature);
    }

    #[test]
    fn test_hmac_signature_different_inputs() {
        let secret = "dGVzdF9zZWNyZXRfa2V5XzEyMzQ1";
        let timestamp = 1234567890;

        let sig1 = build_hmac_signature::<String>(secret, timestamp, "GET", "/test", None).unwrap();
        let sig2 =
            build_hmac_signature::<String>(secret, timestamp, "POST", "/test", None).unwrap();
        let sig3 =
            build_hmac_signature::<String>(secret, timestamp, "GET", "/other", None).unwrap();

        // Different inputs should produce different signatures
        assert_ne!(sig1, sig2);
        assert_ne!(sig1, sig3);
        assert_ne!(sig2, sig3);
    }

    #[test]
    fn l1_signatures_honor_the_signer_chain_and_default_to_polygon() {
        use alloy_signer::Signer;

        // Polymarket Rust SDK v0.10.0, auth::tests::l1_headers_should_succeed.
        let signer: PrivateKeySigner =
            "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80"
                .parse()
                .unwrap();
        let sign = |key: &PrivateKeySigner| {
            sign_clob_auth_message(key, "10000000".into(), U256::from(23)).unwrap()
        };
        let polygon = sign(&signer);
        assert_eq!(polygon, sign(&signer.clone().with_chain_id(Some(137))));
        let amoy = sign(&signer.with_chain_id(Some(80002)));
        assert_eq!(
            amoy,
            concat!(
                "0xf62319a987514da40e57e2f4d7529f7bac38f0355bd88bb5adbb3768d80de6c1",
                "682518e0af677d5260366425f4361e7b70c25ae232aff0ab2331e2b164a1aedc1b"
            )
        );
        assert_ne!(polygon, amoy);
    }

    #[tokio::test]
    async fn l1_api_key_requests_use_the_client_chain() {
        use crate::{ClientConfig, ClobClient};

        let key = "22".repeat(32);
        let signer: PrivateKeySigner = key.parse().unwrap();
        let address = signer.address();
        for chain in [137, 80002] {
            let mut server = mockito::Server::new_async().await;
            let verify = move |request: &mockito::Request| {
                let timestamp = request.header(POLY_TS_HEADER)[0]
                    .to_str()
                    .unwrap()
                    .to_owned();
                let signature: alloy_primitives::Signature = request.header(POLY_SIG_HEADER)[0]
                    .to_str()
                    .unwrap()
                    .parse()
                    .unwrap();
                let (message, domain) = auth_payload(address, timestamp, U256::from(23), chain);
                let digest = message.eip712_signing_hash(&domain);
                signature.recover_address_from_prehash(&digest).ok() == Some(address)
            };
            let create = server
                .mock("POST", "/auth/api-key")
                .match_header(POLY_NONCE_HEADER, "23")
                .match_request(verify)
                .with_status(400)
                .with_body(r#"{"error":"key exists"}"#)
                .expect(2)
                .create_async()
                .await;
            let derive = server
                .mock("GET", "/auth/derive-api-key")
                .match_header(POLY_NONCE_HEADER, "23")
                .match_request(verify)
                .with_body(r#"{"apiKey":"derived","secret":"dGVzdA==","passphrase":"test"}"#)
                .expect(2)
                .create_async()
                .await;
            let config = ClientConfig {
                base_url: server.url(),
                chain,
                ..Default::default()
            };
            let local = ClobClient::from_config(ClientConfig {
                private_key: Some(key.clone()),
                ..config.clone()
            })
            .unwrap();
            let external = ClobClient::from_signer(config, signer.clone()).unwrap();
            for client in [local, external] {
                let credentials = client
                    .create_or_derive_api_key(Some(U256::from(23)))
                    .await
                    .unwrap();
                assert_eq!(credentials.api_key, "derived");
            }
            create.assert_async().await;
            derive.assert_async().await;
        }
    }

    #[test]
    fn test_create_l1_headers() {
        use alloy_primitives::U256;
        use alloy_signer_local::PrivateKeySigner;

        let private_key = "0x1234567890123456789012345678901234567890123456789012345678901234";
        let signer: PrivateKeySigner = private_key.parse().expect("Valid private key");

        let result = create_l1_headers(&signer, Some(U256::from(12345)));
        assert!(result.is_ok());

        let headers = result.unwrap();
        assert!(headers.contains_key("poly_address"));
        assert!(headers.contains_key("poly_signature"));
        assert!(headers.contains_key("poly_timestamp"));
        assert!(headers.contains_key("poly_nonce"));
    }

    #[test]
    fn test_create_l1_headers_different_nonces() {
        use alloy_primitives::U256;
        use alloy_signer_local::PrivateKeySigner;

        let private_key = "0x1234567890123456789012345678901234567890123456789012345678901234";
        let signer: PrivateKeySigner = private_key.parse().expect("Valid private key");

        let headers_1 = create_l1_headers(&signer, Some(U256::from(12345))).unwrap();
        let headers_2 = create_l1_headers(&signer, Some(U256::from(54321))).unwrap();

        // Different nonces should produce different signatures
        assert_ne!(
            headers_1.get("poly_signature"),
            headers_2.get("poly_signature")
        );

        // But same address
        assert_eq!(headers_1.get("poly_address"), headers_2.get("poly_address"));
    }

    #[test]
    fn test_create_l2_headers() {
        use alloy_signer_local::PrivateKeySigner;

        let private_key = "0x1234567890123456789012345678901234567890123456789012345678901234";
        let signer: PrivateKeySigner = private_key.parse().expect("Valid private key");

        let api_creds = ApiCredentials {
            api_key: "test_key".to_string(),
            secret: "dGVzdF9zZWNyZXRfa2V5XzEyMzQ1".to_string(),
            passphrase: "test_passphrase".to_string(),
        };

        let result = create_l2_headers::<String>(&signer, &api_creds, "GET", "/test", None);
        assert!(result.is_ok());

        let headers = result.unwrap();
        assert!(headers.contains_key("poly_api_key"));
        assert!(headers.contains_key("poly_signature"));
        assert!(headers.contains_key("poly_timestamp"));
        assert!(headers.contains_key("poly_passphrase"));

        assert_eq!(headers.get("poly_api_key").unwrap(), "test_key");
        assert_eq!(headers.get("poly_passphrase").unwrap(), "test_passphrase");
    }

    #[test]
    fn test_eip712_signature_format() {
        use alloy_primitives::U256;
        use alloy_signer_local::PrivateKeySigner;

        let private_key = "0x1234567890123456789012345678901234567890123456789012345678901234";
        let signer: PrivateKeySigner = private_key.parse().expect("Valid private key");

        // Test that we can create and sign EIP-712 messages
        let result = create_l1_headers(&signer, Some(U256::from(12345)));
        assert!(result.is_ok());

        let headers = result.unwrap();
        let signature = headers.get("poly_signature").unwrap();

        // EIP-712 signatures should be hex strings of specific length
        assert!(signature.starts_with("0x"));
        assert_eq!(signature.len(), 132); // 0x + 130 hex chars = 132 total
    }

    #[test]
    fn test_poly1271_wrapped_order_signature_golden() {
        let signer: PrivateKeySigner =
            "0x2222222222222222222222222222222222222222222222222222222222222222"
                .parse()
                .expect("valid private key");
        let deposit_wallet =
            Address::from_str("0x000000000000000000000000000000000000d077").unwrap();
        let exchange = Address::from_str("0xE111180000d2663C0091e4f400237545B87B996B").unwrap();
        let order = SignedOrderMessage {
            salt: U256::from(12345),
            maker: deposit_wallet,
            signer: deposit_wallet,
            token_id: U256::from_str_radix(
                "100000000000000000000000000000000000000000000000000000000000000000000000000000",
                10,
            )
            .unwrap(),
            maker_amount: U256::from(1_000_000),
            taker_amount: U256::from(5_000_000),
            side: 0,
            signature_type: 3,
            timestamp: U256::from(1_716_000_000_000_u64),
            metadata: B256::ZERO,
            builder: B256::ZERO,
        };

        let got = sign_poly1271_order_message_with_domain(
            &signer,
            order,
            &PreparedOrderDomain::new(137, exchange),
            deposit_wallet,
            137,
        )
        .unwrap();

        const WANT: &str = "0xc1c199d3822d7f465b1f213793ebb7bbc3a77810ceefa89b58ecfeb284e708953c5ec946a41c6fa2a6fac373c78b167dd6834fae6f3e37581111ffb06200f1d21b3264e159346253e26a64e00b69032db0e7d32f94628de3e6eecb50304d7af3d26814859c22020105275eba8b46528be2edd6078dea415bec6d90f2076b0c8ac64f726465722875696e743235362073616c742c61646472657373206d616b65722c61646472657373207369676e65722c75696e7432353620746f6b656e49642c75696e74323536206d616b6572416d6f756e742c75696e743235362074616b6572416d6f756e742c75696e743820736964652c75696e7438207369676e6174757265547970652c75696e743235362074696d657374616d702c62797465733332206d657461646174612c62797465733332206275696c6465722900ba";
        assert_eq!(got, WANT);
        assert!(got.len() > 600 && got.len() < 700);
    }

    #[test]
    fn test_timestamp_generation() {
        let ts1 = get_current_unix_time_secs();
        std::thread::sleep(std::time::Duration::from_millis(1));
        let ts2 = get_current_unix_time_secs();

        // Timestamps should be increasing
        assert!(ts2 >= ts1);

        // Should be reasonable current time (after 2020, before 2030)
        assert!(ts1 > 1_600_000_000);
        assert!(ts1 < 1_900_000_000);
    }
}
