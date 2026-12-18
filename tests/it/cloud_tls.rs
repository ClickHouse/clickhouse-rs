/// The TLS connection to ClickHouse Cloud uses TLS 1.3 and the hybrid post-quantum key exchange
/// group X25519MLKEM768.
#[tokio::test]
async fn test_tls_key_exchange() {
    check_cloud_test_env!();

    // `Client::default()` uses the aws-lc-rs provider when `rustls-tls-aws-lc` is enabled, else ring.
    #[cfg(feature = "rustls-tls-aws-lc")]
    assert_hybrid_tls13(rustls::crypto::aws_lc_rs::default_provider()).await;

    #[cfg(not(feature = "rustls-tls-aws-lc"))]
    eprintln!(
        "Skipping test: X25519MLKEM768 needs the aws-lc-rs provider of rustls, \
         this build uses the ring provider"
    );
}

/// An integration test cannot call the private connector of `Client::default()`, so this builds
/// the connector with the same `hyper-rustls` builder calls (see `src/http_client.rs`).
#[cfg(feature = "rustls-tls-aws-lc")]
async fn assert_hybrid_tls13(provider: rustls::crypto::CryptoProvider) {
    use hyper_rustls::{HttpsConnectorBuilder, MaybeHttpsStream};
    use hyper_util::client::legacy::connect::HttpConnector;
    use rustls::{NamedGroup, ProtocolVersion};
    use tower_service::Service;

    let host = crate::require_env_var("CLICKHOUSE_CLOUD_HOST");
    let uri: hyper::Uri = crate::get_cloud_url().parse().unwrap();

    let mut http = HttpConnector::new();
    http.enforce_http(false);
    #[cfg(feature = "rustls-tls-native-roots")]
    let builder = HttpsConnectorBuilder::new()
        .with_provider_and_native_roots(provider)
        .unwrap();
    #[cfg(not(feature = "rustls-tls-native-roots"))]
    let builder = HttpsConnectorBuilder::new()
        .with_provider_and_webpki_roots(provider)
        .unwrap();
    let mut connector = builder.https_or_http().enable_http1().wrap_connector(http);

    std::future::poll_fn(|cx| connector.poll_ready(cx))
        .await
        .unwrap();
    let stream = connector.call(uri).await.unwrap_or_else(|err| {
        // Errors such as a certificate error contain the host name, without a trailing dot.
        panic!(
            "TLS connection failed: {}",
            err.to_string()
                .replace(host.trim_end_matches('.'), "<host>")
        )
    });

    let MaybeHttpsStream::Https(tls) = stream else {
        panic!("not a TLS connection");
    };
    let (_, connection) = tls.inner().get_ref();
    assert_eq!(
        connection.protocol_version(),
        Some(ProtocolVersion::TLSv1_3)
    );
    assert_eq!(
        connection
            .negotiated_key_exchange_group()
            .map(|group| group.name()),
        Some(NamedGroup::X25519MLKEM768)
    );
}
