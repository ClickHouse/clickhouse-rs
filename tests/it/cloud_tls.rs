/// A client that allows only the hybrid post-quantum key exchange group X25519MLKEM768 can
/// execute a query on ClickHouse Cloud. X25519MLKEM768 is a TLS 1.3 group, so the connection uses
/// TLS 1.3.
#[tokio::test]
async fn test_hybrid_key_exchange() {
    check_cloud_test_env!();

    // `Client::default()` uses the aws-lc-rs provider when `rustls-tls-aws-lc` is enabled, else ring.
    #[cfg(feature = "rustls-tls-aws-lc")]
    query_with_hybrid_key_exchange_only().await;

    #[cfg(not(feature = "rustls-tls-aws-lc"))]
    eprintln!(
        "Skipping test: X25519MLKEM768 needs the aws-lc-rs provider of rustls, \
         this build uses the ring provider"
    );
}

#[cfg(feature = "rustls-tls-aws-lc")]
async fn query_with_hybrid_key_exchange_only() {
    use clickhouse::Client;
    use hyper_rustls::HttpsConnectorBuilder;
    use hyper_util::{
        client::legacy::{Client as HyperClient, connect::HttpConnector},
        rt::TokioExecutor,
    };
    use rustls::crypto::aws_lc_rs::{default_provider, kx_group::X25519MLKEM768};

    let mut provider = default_provider();
    provider.kx_groups = vec![X25519MLKEM768];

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
    let connector = builder.https_only().enable_http1().wrap_connector(http);

    let host = crate::require_env_var("CLICKHOUSE_CLOUD_HOST");
    let client =
        Client::with_http_client(HyperClient::builder(TokioExecutor::new()).build(connector))
            .with_url(crate::get_cloud_url())
            .with_user("default")
            .with_password(crate::require_env_var("CLICKHOUSE_CLOUD_PASSWORD"));

    let result = client
        .query("SELECT 1")
        .fetch_one::<u8>()
        .await
        .unwrap_or_else(|err| {
            // The TLS error, for example "peer is incompatible: NoKxGroupsInCommon", is a source.
            let mut message = err.to_string();
            let mut source = std::error::Error::source(&err);
            while let Some(cause) = source {
                let text = cause.to_string();
                if !message.ends_with(&text) {
                    message = format!("{message}: {text}");
                }
                source = cause.source();
            }
            // Errors such as a certificate error contain the host name in lower case, without a
            // trailing dot.
            let host = host.trim_end_matches('.');
            panic!(
                "query failed: {}",
                message
                    .replace(host, "<host>")
                    .replace(&host.to_ascii_lowercase(), "<host>")
            )
        });
    assert_eq!(result, 1);
}
