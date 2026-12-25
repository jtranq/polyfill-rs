use super::*;
use alloy_primitives::{Address, Signature, B256};
use alloy_signer::{Signer, SignerSync};
use alloy_signer_local::PrivateKeySigner;
use rust_decimal_macros::dec;
use std::sync::Arc;
use tokio::sync::Notify;

struct Remote {
    key: PrivateKeySigner,
    address: Address,
    started: Arc<Notify>,
    ready: Arc<Notify>,
}

#[async_trait::async_trait]
impl Signer for Remote {
    async fn sign_hash(&self, hash: &B256) -> alloy_signer::Result<Signature> {
        self.started.notify_one();
        self.ready.notified().await;
        self.key.sign_hash_sync(hash)
    }
    fn address(&self) -> Address {
        self.address
    }
    fn chain_id(&self) -> Option<u64> {
        Some(137)
    }
    fn set_chain_id(&mut self, _: Option<u64>) {
        unreachable!()
    }
}

#[tokio::test]
async fn external_l1_prepared_orders_and_l2_do_not_require_a_local_key() {
    let mut server = Server::new_async().await;
    let key: PrivateKeySigner = "12".repeat(32).parse().unwrap();
    let address = alloy_primitives::hex::encode_prefixed(key.address());
    let mut client = ClobClient::from_signer(
        ClientConfig {
            base_url: server.url(),
            ..Default::default()
        },
        key,
    )
    .unwrap();
    let auth = server
        .mock("GET", "/auth/derive-api-key")
        .match_header("poly_address", address.as_str())
        .match_header("poly_signature", Matcher::Any)
        .with_body(r#"{"apiKey":"id","secret":"dGVzdA==","passphrase":"test"}"#)
        .create_async()
        .await;
    let creds = client.derive_api_key(None).await.unwrap();
    client.set_api_creds(creds).unwrap();
    let client = client.for_exchange(crate::Exchange::V3);
    let tick = server
        .mock("GET", "/tick-size?token_id=123")
        .with_body(r#"{"minimum_tick_size":"0.01"}"#)
        .create_async()
        .await;
    let submit=server.mock("POST","/order").match_header("poly_address",address.as_str()).match_header("poly_api_key","id")
        .match_header("poly_signature",Matcher::Any).with_body(r#"{"orderID":"one","success":true,"status":"live","makingAmount":"0","takingAmount":"0"}"#).create_async().await;
    let path = client
        .prepare_order_path("123", None, None, None)
        .await
        .unwrap();
    assert!(path
        .create_limit_order(Side::BUY, dec!(0.5), dec!(5), None)
        .is_err());
    let response = client
        .create_and_post_prepared_order(&path, Side::BUY, dec!(0.5), dec!(5), None, None)
        .await
        .unwrap();
    assert!(response.success);
    let market = path
        .create_market_order_async(Side::BUY, dec!(10), dec!(0.5), OrderType::FOK)
        .await
        .unwrap();
    assert_eq!(market.taker_amount, "20000000");
    for mock in [auth, tick, submit] {
        mock.assert_async().await;
    }
}

#[tokio::test]
async fn invalidation_during_signing_and_wrong_signatures_do_not_reach_the_exchange() {
    for wrong_key in [false, true] {
        let mut server = Server::new_async().await;
        let key: PrivateKeySigner = "12".repeat(32).parse().unwrap();
        let started = Arc::new(Notify::new());
        let ready = Arc::new(Notify::new());
        let remote = Remote {
            address: if wrong_key {
                Address::ZERO
            } else {
                key.address()
            },
            key,
            started: started.clone(),
            ready: ready.clone(),
        };
        let client = ClobClient::from_signer(
            ClientConfig {
                base_url: server.url(),
                api_credentials: Some(ApiCredentials {
                    api_key: "id".into(),
                    secret: "dGVzdA==".into(),
                    passphrase: "p".into(),
                }),
                ..Default::default()
            },
            remote,
        )
        .unwrap()
        .for_exchange(crate::Exchange::V3);
        let _tick = server
            .mock("GET", "/tick-size?token_id=123")
            .with_body(r#"{"minimum_tick_size":"0.01"}"#)
            .create_async()
            .await;
        let post = server.mock("POST", "/order").expect(0).create_async().await;
        let path = client
            .prepare_order_path("123", None, None, None)
            .await
            .unwrap();
        let signing =
            client.create_and_post_prepared_order(&path, Side::BUY, dec!(0.5), dec!(5), None, None);
        let change = async {
            started.notified().await;
            if !wrong_key {
                client.invalidate_order_metadata("123");
            }
            ready.notify_one();
        };
        let (result, ()) = tokio::join!(signing, change);
        if wrong_key {
            assert!(result
                .unwrap_err()
                .to_string()
                .contains("configured account"));
        } else {
            assert!(matches!(result, Err(PolyfillError::Validation { .. })));
        }
        post.assert_async().await;
    }
}

#[tokio::test]
async fn external_deposit_wallet_and_eoa_match_the_local_signatures() {
    for signature_type in [0, 3] {
        let key: PrivateKeySigner = "12".repeat(32).parse().unwrap();
        let wallet = Address::repeat_byte(0x11);
        let funder = (signature_type == 3).then_some(wallet);
        let client = ClobClient::from_signer(
            ClientConfig {
                signature_type: Some(signature_type),
                funder: funder.map(|w| w.to_string()),
                ..Default::default()
            },
            key.clone(),
        )
        .unwrap();
        for exchange in [crate::Exchange::V2, crate::Exchange::V3] {
            let client = client.for_exchange(exchange);
            let builder = client.order_builder().unwrap();
            let options = crate::types::CreateOrderOptions {
                tick_size: Some(dec!(0.01)),
                neg_risk: Some(false),
            };
            let args = crate::OrderArgs::new("123", dec!(0.5), dec!(5), Side::BUY);
            let signed = builder
                .limit_draft(137, &args, &options, None)
                .unwrap()
                .sign()
                .await
                .unwrap();
            let order = crate::auth::SignedOrderMessage {
                salt: alloy_primitives::U256::from(signed.salt),
                maker: signed.maker.parse().unwrap(),
                signer: signed.signer.parse().unwrap(),
                token_id: signed.token_id.parse().unwrap(),
                maker_amount: signed.maker_amount.parse().unwrap(),
                taker_amount: signed.taker_amount.parse().unwrap(),
                side: 0,
                signature_type,
                timestamp: signed.timestamp.parse().unwrap(),
                metadata: B256::ZERO,
                builder: B256::ZERO,
            };
            let domain = exchange.domain(137, Some(false)).unwrap();
            let expected = if signature_type == 3 {
                crate::auth::sign_poly1271_order_message_with_domain(
                    &key, order, &domain, wallet, 137,
                )
            } else {
                crate::auth::sign_order_message_with_domain(&key, order, &domain)
            }
            .unwrap();
            assert_eq!(signed.signature, expected);
        }
    }
}
